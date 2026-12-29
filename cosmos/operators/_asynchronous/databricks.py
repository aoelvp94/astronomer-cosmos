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
    from airflow.providers.databricks.operators.databricks import DatabricksSQLStatementsOperator
except ImportError:
    raise ImportError(
        "Could not import DatabricksSQLStatementsOperator. Ensure you've installed the Databricks provider "
        "separately or with `pip install 'astronomer-cosmos[databricks]'` "
        "(requires apache-airflow-providers-databricks>=7.3.0)."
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

# http_path for a SQL warehouse looks like ``/sql/1.0/warehouses/<warehouse_id>``.
_WAREHOUSE_ID_FROM_HTTP_PATH = re.compile(r"/warehouses/([^/?#]+)")


def _mock_databricks_adapter() -> None:
    """Mock the dbt-databricks adapter so setup async can compile SQL without executing it."""
    import agate
    from dbt.adapters.databricks.connections import DatabricksAdapterResponse, DatabricksConnectionManager

    try:
        from dbt_common.clients.agate_helper import empty_table
    except (ModuleNotFoundError, ImportError):  # pragma: no cover
        from dbt.clients.agate_helper import empty_table

    def execute(  # type: ignore[no-untyped-def]
        self, sql, auto_begin=False, fetch=None, limit: int | None = None
    ) -> tuple[DatabricksAdapterResponse, agate.Table]:
        return DatabricksAdapterResponse("mock_databricks_adapter_response"), empty_table()

    DatabricksConnectionManager.execute = execute


def _configure_databricks_async_op_args(async_op_obj: Any, **kwargs: Any) -> Any:
    sql = kwargs.get("sql")
    if not sql:
        raise CosmosValueError("Keyword argument 'sql' is required for Databricks Async operator")
    async_op_obj.statement = sql
    return async_op_obj


def extract_warehouse_id_from_http_path(http_path: str | None) -> str | None:
    """Return the SQL warehouse id embedded in a dbt/Databricks ``http_path``, if any."""
    if not http_path:
        return None
    match = _WAREHOUSE_ID_FROM_HTTP_PATH.search(http_path)
    return match.group(1) if match else None


def resolve_databricks_warehouse_id(
    profile: dict[str, Any],
    warehouse_id: str | None = None,
) -> str:
    """
    Resolve the Databricks SQL warehouse id used by ``DatabricksSQLStatementsOperator``.

    Preference order:
    1. Explicit ``warehouse_id`` (e.g. from ``operator_args``)
    2. ``warehouse_id`` on the dbt profile / ``profile_args``
    3. Parsed from profile ``http_path`` (``/sql/1.0/warehouses/<id>``)
    """
    if warehouse_id:
        return warehouse_id
    from_profile = profile.get("warehouse_id")
    if from_profile:
        return str(from_profile)
    from_http_path = extract_warehouse_id_from_http_path(profile.get("http_path"))
    if from_http_path:
        return from_http_path
    raise CosmosValueError(
        "ExecutionMode.AIRFLOW_ASYNC for Databricks requires a SQL warehouse id. Pass "
        "`operator_args={'warehouse_id': '...'}`, set `profile_args={'warehouse_id': '...'}`, "
        "or use an Airflow Databricks connection whose `extra.http_path` looks like "
        "`/sql/1.0/warehouses/<warehouse_id>`."
    )


class DbtRunAirflowAsyncDatabricksOperator(DatabricksSQLStatementsOperator, AbstractDbtLocalBase):  # type: ignore[misc]

    template_fields: Sequence[str] = (
        "databricks_conn_id",
        "query_tags",
        "statement",
        "parameters",
        "compiled_sql",
        "full_refresh",
        "emit_datasets",
        "catalog",
        "schema",
        "warehouse_id",
    )
    template_fields_renderers = {
        "compiled_sql": "sql",
        "statement": "sql",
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
        self.databricks_conn_id = self.profile_config.profile_mapping.conn_id  # type: ignore[union-attr]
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

        if self.profile_config.profile_mapping is not None:
            profile = self.profile_config.profile_mapping.profile
        else:
            raise CosmosValueError(
                "The `profile_config.profile_mapping` attribute must be defined to use `ExecutionMode.AIRFLOW_ASYNC`"
            )

        warehouse_id = resolve_databricks_warehouse_id(
            profile,
            warehouse_id=kwargs.pop("warehouse_id", None),
        )
        catalog = kwargs.pop("catalog", None) or profile.get("catalog") or profile.get("database") or None
        schema = kwargs.pop("schema", None) or profile.get("schema") or None

        if kwargs.pop("deferrable", True) is False:
            self.log.warning(
                "DbtRunAirflowAsyncDatabricksOperator requires deferrable=True. "
                "The provided value of False has been ignored."
            )

        # Airflow 3 compatibility: temporarily inherit only from the provider operator during
        # ``super().__init__``, then restore the full inheritance chain (same pattern as BigQuery).
        DbtRunAirflowAsyncDatabricksOperator.__bases__ = (DatabricksSQLStatementsOperator,)
        super().__init__(
            statement="",  # Populated in execute() from XCom / remote target / compile
            warehouse_id=warehouse_id,
            catalog=catalog,
            schema=schema,
            databricks_conn_id=self.databricks_conn_id,
            deferrable=True,
            **kwargs,
        )
        self.async_context = extra_context or {}
        self.async_context["profile_type"] = self.profile_config.get_profile_type()
        self.async_context["async_operator"] = DatabricksSQLStatementsOperator
        self.compiled_sql = ""
        # Host is required by the Databricks provider Asset URI sanitizer
        # (``databricks://{host}/{catalog}/{schema}/{table}``).
        self.host = str(profile.get("host") or "")

        DbtRunAirflowAsyncDatabricksOperator.__bases__ = (
            DatabricksSQLStatementsOperator,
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
            self.databricks_conn_id = self.profile_config.profile_mapping.conn_id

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

            self.statement = sql_query
            super().execute(context=context)
        else:
            self.build_and_run_cmd(context=context, run_as_async=True, async_context=self.async_context)
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)

    def _store_template_fields(self, context: Context) -> None:
        if not settings.enable_setup_async_task:
            self.log.info("SQL cannot be made available, skipping registration of compiled_sql template field")
            # Still extract catalog/schema for dataset emission when setup async is disabled.
            self._hydrate_catalog_schema_from_profile()
            return
        if settings.upload_sql_to_xcom:
            sql = self.get_sql_from_xcom(context)
        else:
            sql = self.get_remote_sql().strip()
        self.log.debug("Executed SQL is: %s", sql)
        self.compiled_sql = sql
        self._hydrate_catalog_schema_from_profile()
        self._override_rtif(context=context)

    def _hydrate_catalog_schema_from_profile(self) -> None:
        if self.profile_config.profile_mapping is not None:
            profile = self.profile_config.profile_mapping.profile
        else:
            raise CosmosValueError(
                "The `profile_config.profile_mapping` attribute must be defined to use `ExecutionMode.AIRFLOW_ASYNC`"
            )
        if not getattr(self, "host", None):
            self.host = str(profile.get("host") or "")
        if not self.catalog:
            self.catalog = profile.get("catalog") or profile.get("database") or None
        if not self.schema:
            self.schema = profile.get("schema") or None

    def execute_complete(self, context: Context, event: dict[str, Any]) -> Any:
        """
        Act as a callback for when the trigger fires.

        This returns immediately. It relies on trigger to throw an exception,
        otherwise it assumes execution was successful.
        """
        if self.async_context.get("run_id") is None:
            self.async_context["run_id"] = context["run_id"]

        result = super().execute_complete(context=context, event=event)
        self.log.info("SQL executed: %s", str(self.statement))
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)
        return result

    def _register_event(self, context: Context) -> None:
        dbt_node_config = self.async_context.get("dbt_node_config", {})
        unique_id = dbt_node_config.get("unique_id", f"unknown_model_{self.task_id}")
        table_name = unique_id.split(".")[-1]

        host = getattr(self, "host", "") or ""
        catalog = self.catalog or ""
        schema = self.schema or ""

        # The Databricks provider Asset sanitizer requires
        # ``databricks://{host}/{catalog}/{schema}/{table}`` (Airflow 3+).
        if not host or not catalog or not schema:
            self.log.warning(
                "Skipping dataset/asset emission for %s: Databricks Asset URIs need host, catalog, and schema "
                "(got host=%r catalog=%r schema=%r).",
                unique_id,
                host,
                catalog,
                schema,
            )
            return

        if AIRFLOW_VERSION.major >= 3:
            asset_uri = f"databricks://{host}/{catalog}/{schema}/{table_name}"
        else:
            # Airflow 2 Dataset has no Databricks URI normalizer; keep a readable dotted form.
            asset_uri = f"databricks://{host}/{catalog}.{schema}.{table_name}"

        output = [Asset(uri=asset_uri)]
        self.register_dataset([], output, context)
