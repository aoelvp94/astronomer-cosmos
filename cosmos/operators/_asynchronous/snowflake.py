from __future__ import annotations

import base64
import re
import time
import zlib
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import jinja2

from cosmos.operators.base import _sanitize_xcom_key, resolve_templated_bool

try:
    from airflow.providers.snowflake.operators.snowflake import SnowflakeSqlApiOperator
except ImportError:
    raise ImportError(
        "Could not import SnowflakeSqlApiOperator. Ensure you've installed the Snowflake provider "
        "separately or with `pip install 'astronomer-cosmos[snowflake]'` "
        "(requires apache-airflow-providers-snowflake)."
    )

try:  # Airflow 3
    from airflow.sdk.definitions.asset import Asset
except (ModuleNotFoundError, ImportError):  # Airflow 2
    from airflow.datasets import Dataset as Asset  # type: ignore[no-redef]

try:
    from airflow.sdk.definitions.context import Context
except ImportError:
    from airflow.utils.context import Context  # type: ignore[attr-defined]

from cosmos import settings
from cosmos.config import ProfileConfig
from cosmos.constants import AIRFLOW_VERSION
from cosmos.dataset import get_dataset_alias_name
from cosmos.exceptions import CosmosValueError
from cosmos.operators.local import AbstractDbtLocalBase, render_templated_conn_id
from cosmos.settings import remote_target_path, remote_target_path_conn_id

DEFAULT_PRODUCER_ASYNC_TASK_ID = "dbt_setup_async"

# Split SQL into statements for MULTI_STATEMENT_COUNT. Ignores empty trailing segments.
_SQL_STATEMENT_SPLIT = re.compile(r";\s*")


def _mock_snowflake_adapter() -> None:
    """Mock the dbt-snowflake adapter so setup async can compile SQL without executing it."""
    import agate
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager

    try:
        from dbt.adapters.contracts.connection import AdapterResponse
    except (ModuleNotFoundError, ImportError):  # pragma: no cover
        from dbt.adapters.base.connections import AdapterResponse

    try:
        from dbt_common.clients.agate_helper import empty_table
    except (ModuleNotFoundError, ImportError):  # pragma: no cover
        from dbt.clients.agate_helper import empty_table

    # dbt-snowflake's list_relations_without_caching selects named columns from the
    # SHOW OBJECTS / SHOW USER FUNCTIONS results, so an empty table without columns
    # raises "ValueError: tuple.index(x): x not in tuple". Return empty tables that
    # still carry the columns those listings read.
    show_objects_columns = [
        "created_on",
        "name",
        "database_name",
        "schema_name",
        "kind",
        "comment",
        "cluster_by",
        "rows",
        "bytes",
        "owner",
        "retention_time",
        "owner_role_type",
        "is_hybrid",
        "is_dynamic",
        "is_iceberg",
        "is_interactive",
    ]
    show_functions_columns = [
        "created_on",
        "name",
        "is_builtin",
        "is_aggregate",
        "is_ansi",
        "min_num_arguments",
        "max_num_arguments",
        "arguments",
        "description",
        "catalog_name",
        "is_table_function",
        "valid_for_clustering",
        "is_secure",
        "schema_name",
    ]

    def execute(  # type: ignore[no-untyped-def]
        self, sql, auto_begin=False, fetch=None, limit: int | None = None
    ) -> tuple[AdapterResponse, agate.Table]:
        # dbt-snowflake has no SnowflakeAdapterResponse; AdapterResponse is the shared type.
        statement = " ".join(str(sql).lower().split())
        if statement.startswith("show objects in"):
            table = agate.Table([], column_names=show_objects_columns)
        elif statement.startswith("show user functions in"):
            table = agate.Table([], column_names=show_functions_columns)
        else:
            table = empty_table()
        return AdapterResponse("mock_snowflake_adapter_response"), table

    SnowflakeConnectionManager.execute = execute


def count_sql_statements(sql: str) -> int:
    """
    Count SQL statements separated by semicolons.

    Used when documenting or setting ``MULTI_STATEMENT_COUNT``. Empty trailing
    segments after a final ``;`` are ignored. Returns at least 1 for non-empty SQL.
    """
    parts = [part.strip() for part in _SQL_STATEMENT_SPLIT.split(sql) if part.strip()]
    return max(len(parts), 1) if sql.strip() else 0


def _configure_snowflake_async_op_args(async_op_obj: Any, **kwargs: Any) -> Any:
    sql = kwargs.get("sql")
    if not sql:
        raise CosmosValueError("Keyword argument 'sql' is required for Snowflake Async operator")
    async_op_obj.sql = sql
    # ``statement_count=0`` tells the Snowflake SQL API that a variable number of
    # statements may be present (multi-statement in one request). See Snowflake
    # MULTI_STATEMENT_COUNT docs. Explicit overrides from the caller win.
    if getattr(async_op_obj, "statement_count", None) in (None, 0) and "statement_count" not in kwargs:
        async_op_obj.statement_count = 0
    elif "statement_count" in kwargs:
        async_op_obj.statement_count = kwargs["statement_count"]
    return async_op_obj


class DbtRunAirflowAsyncSnowflakeOperator(SnowflakeSqlApiOperator, AbstractDbtLocalBase):  # type: ignore[misc]

    template_fields: Sequence[str] = (
        "snowflake_conn_id",
        "sql",
        "compiled_sql",
        "full_refresh",
        "emit_datasets",
        "account",
        "database",
        "schema",
        "warehouse",
        "role",
    )
    template_fields_renderers = {
        "compiled_sql": "sql",
        "sql": "sql",
    }
    producer_task_id: str = DEFAULT_PRODUCER_ASYNC_TASK_ID

    def __init__(
        self,
        project_dir: str,
        profile_config: ProfileConfig,
        extra_context: dict[str, Any] | None = None,
        dbt_kwargs: dict[str, Any] | None = None,
        **kwargs: Any,
    ):
        self.project_dir = project_dir
        self.profile_config = profile_config
        if self.profile_config.profile_mapping is None:
            raise CosmosValueError(
                "The `profile_config.profile_mapping` attribute must be defined to use `ExecutionMode.AIRFLOW_ASYNC`"
            )
        self.snowflake_conn_id = self.profile_config.profile_mapping.conn_id
        self.extra_context = extra_context or {}
        self.dbt_kwargs = dbt_kwargs or {}
        task_id = self.dbt_kwargs.pop("task_id")
        self.full_refresh = self.dbt_kwargs.pop("full_refresh", False)

        # This path forwards dbt_kwargs raw and never routes through
        # DbtLocalBaseOperator.__init__, so apply the same output-only guard here.
        self._reject_output_only_template_fields(self.dbt_kwargs)

        AbstractDbtLocalBase.__init__(
            self, task_id=task_id, project_dir=project_dir, profile_config=profile_config, **self.dbt_kwargs
        )
        if kwargs.get("emit_datasets", True) and settings.enable_dataset_alias:
            try:
                from airflow.sdk.definitions.asset import AssetAlias as DatasetAlias
            except ImportError:
                from airflow.datasets import DatasetAlias  # type: ignore[no-redef]

            dag_id = kwargs.get("dag")
            task_group_id = kwargs.get("task_group")
            kwargs["outlets"] = [DatasetAlias(name=get_dataset_alias_name(dag_id, task_group_id, self.task_id))]

        profile = self.profile_config.profile_mapping.profile

        # Prefer explicit operator_args, then profile fields from ProfileMapping.
        database = kwargs.pop("database", None) or profile.get("database") or None
        schema = kwargs.pop("schema", None) or profile.get("schema") or None
        warehouse = kwargs.pop("warehouse", None) or profile.get("warehouse") or None
        role = kwargs.pop("role", None) or profile.get("role") or None
        self.account = str(kwargs.pop("account", None) or profile.get("account") or "")

        # Default statement_count=0 enables multi-statement requests (variable count).
        # Callers can pass an exact count via operator_args when they prefer.
        statement_count = kwargs.pop("statement_count", 0)

        if kwargs.pop("deferrable", True) is False:
            self.log.warning(
                "DbtRunAirflowAsyncSnowflakeOperator requires deferrable=True. "
                "The provided value of False has been ignored."
            )

        # Airflow 3 compatibility: temporarily inherit only from the provider operator during
        # ``super().__init__``, then restore the full inheritance chain (same pattern as BigQuery).
        DbtRunAirflowAsyncSnowflakeOperator.__bases__ = (SnowflakeSqlApiOperator,)
        super().__init__(
            sql="",  # Populated in execute() from XCom / remote target / compile
            snowflake_conn_id=self.snowflake_conn_id,
            database=database,
            schema=schema,
            warehouse=warehouse,
            role=role,
            statement_count=statement_count,
            deferrable=True,
            **kwargs,
        )
        self.async_context = extra_context or {}
        self.async_context["profile_type"] = self.profile_config.get_profile_type()
        self.async_context["async_operator"] = SnowflakeSqlApiOperator
        self.compiled_sql = ""
        # Keep copies for Asset URI emission / RTIF (profile may also live on hook_params).
        self.database = database or ""
        self.schema = schema or ""
        self.warehouse = warehouse or ""
        self.role = role or ""

        DbtRunAirflowAsyncSnowflakeOperator.__bases__ = (
            SnowflakeSqlApiOperator,
            AbstractDbtLocalBase,
        )

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        super()._do_render_template_fields(parent, template_fields, context, jinja_env, seen_oids)
        if parent is self:
            self.profile_config = render_templated_conn_id(self, self.profile_config, context)
            assert self.profile_config.profile_mapping is not None
            self.snowflake_conn_id = self.profile_config.profile_mapping.conn_id

    @property
    def base_cmd(self) -> list[str]:
        return ["run"]

    def get_sql_from_xcom(self, context: Context) -> str:
        start_time = time.time()
        file_path = self.async_context["dbt_node_config"]["file_path"]
        project_dir_parent = str(Path(self.project_dir).parent)
        sql_model_path = str(file_path).replace(project_dir_parent, "").lstrip("/")
        compressed_b64_sql = context["ti"].xcom_pull(
            task_ids=self.producer_task_id, key=_sanitize_xcom_key(sql_model_path)
        )
        compressed_b64_sql = base64.b64decode(compressed_b64_sql)
        sql_query = zlib.decompress(compressed_b64_sql).decode("utf-8")

        elapsed_time = time.time() - start_time
        self.log.info("SQL file download completed in %.2f seconds.", elapsed_time)
        return sql_query

    def get_remote_sql(self) -> str:
        start_time = time.time()

        try:
            from airflow.sdk import ObjectStoragePath
        except ImportError:
            from airflow.io.path import ObjectStoragePath

        file_path = self.async_context["dbt_node_config"]["file_path"]
        dbt_dag_task_group_identifier = self.async_context["dbt_dag_task_group_identifier"]
        run_id = self.async_context["run_id"]

        remote_target_path_str = str(remote_target_path).rstrip("/")

        if TYPE_CHECKING:  # pragma: no cover
            assert self.project_dir is not None

        project_dir_parent = str(Path(self.project_dir).parent)
        relative_file_path = str(file_path).replace(project_dir_parent, "").lstrip("/")
        remote_model_path = (
            f"{remote_target_path_str}/{dbt_dag_task_group_identifier}/{run_id}/run/{relative_file_path}"
        )

        object_storage_path = ObjectStoragePath(remote_model_path, conn_id=remote_target_path_conn_id)
        with object_storage_path.open() as fp:  # type: ignore[no-untyped-call]
            sql = fp.read()
            elapsed_time = time.time() - start_time
            self.log.info("SQL file download completed in %.2f seconds.", elapsed_time)
            return sql  # type: ignore[no-any-return]

    def execute(self, context: Context, **kwargs: Any) -> None:
        if self.async_context.get("run_id") is None:
            self.async_context["run_id"] = context["run_id"]
        if settings.enable_setup_async_task:

            if settings.upload_sql_to_xcom:
                sql_query = self.get_sql_from_xcom(context)
            else:
                sql_query = self.get_remote_sql()

            self.sql = sql_query
            super().execute(context=context)
        else:
            self.build_and_run_cmd(context=context, run_as_async=True, async_context=self.async_context)
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)

    def _store_template_fields(self, context: Context) -> None:
        if not settings.enable_setup_async_task:
            self.log.info("SQL cannot be made available, skipping registration of compiled_sql template field")
            self._hydrate_from_profile()
            return
        if settings.upload_sql_to_xcom:
            sql = self.get_sql_from_xcom(context)
        else:
            sql = self.get_remote_sql().strip()
        self.log.debug("Executed SQL is: %s", sql)
        self.compiled_sql = sql
        self._hydrate_from_profile()
        self._override_rtif(context=context)

    def _hydrate_from_profile(self) -> None:
        if self.profile_config.profile_mapping is not None:
            profile = self.profile_config.profile_mapping.profile
        else:
            raise CosmosValueError(
                "The `profile_config.profile_mapping` attribute must be defined to use `ExecutionMode.AIRFLOW_ASYNC`"
            )
        if not self.account:
            self.account = str(profile.get("account") or "")
        if not self.database:
            self.database = str(profile.get("database") or "")
        if not self.schema:
            self.schema = str(profile.get("schema") or "")
        if not self.warehouse:
            self.warehouse = str(profile.get("warehouse") or "")
        if not self.role:
            self.role = str(profile.get("role") or "")

    def execute_complete(self, context: Context, event: dict[str, Any] | None = None) -> Any:
        """
        Act as a callback for when the trigger fires.

        This returns immediately. It relies on trigger to throw an exception,
        otherwise it assumes execution was successful.
        """
        if self.async_context.get("run_id") is None:
            self.async_context["run_id"] = context["run_id"]

        result = super().execute_complete(context=context, event=event)
        self.log.info("SQL executed: %s", str(self.sql))
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)
        return result

    def _register_event(self, context: Context) -> None:
        dbt_node_config = self.async_context.get("dbt_node_config", {})
        unique_id = dbt_node_config.get("unique_id", f"unknown_model_{self.task_id}")
        table_name = unique_id.split(".")[-1]

        account = getattr(self, "account", "") or ""
        database = self.database or ""
        schema = self.schema or ""

        # Snowflake provider Asset sanitizer requires
        # ``snowflake://{account}/{database}/{schema}/{table}`` (Airflow 3+).
        if not account or not database or not schema:
            self.log.warning(
                "Skipping dataset/asset emission for %s: Snowflake Asset URIs need account, database, and schema "
                "(got account=%r database=%r schema=%r).",
                unique_id,
                account,
                database,
                schema,
            )
            return

        if AIRFLOW_VERSION.major >= 3:
            asset_uri = f"snowflake://{account}/{database}/{schema}/{table_name}"
        else:
            # Airflow 2 Dataset has no Snowflake URI normalizer; keep a readable dotted form.
            asset_uri = f"snowflake://{account}/{database}.{schema}.{table_name}"

        output = [Asset(uri=asset_uri)]
        self.register_dataset([], output, context)
