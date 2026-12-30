from __future__ import annotations

import base64
import json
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
    """Mock the dbt-databricks adapter so setup async can compile SQL without executing writes.

    Read-only metadata queries (SELECT, SHOW, DESCRIBE/DESC, EXPLAIN, USE, VALUES) and
    session-scoped temporary views (CREATE [OR REPLACE] TEMP[ORARY] VIEW) are forwarded to
    Databricks so dbt can discover existing relations and compile incremental models accurately
    (for example, MERGE instead of a full table rebuild). Persistent DDL/DML writes are
    intercepted and return an empty mock response.
    """
    import re

    import agate
    from dbt.adapters.databricks.connections import DatabricksAdapterResponse, DatabricksConnectionManager

    try:
        from dbt_common.clients.agate_helper import empty_table
    except (ModuleNotFoundError, ImportError):  # pragma: no cover
        from dbt.clients.agate_helper import empty_table

    _original_execute = getattr(
        DatabricksConnectionManager,
        "_cosmos_original_execute",
        DatabricksConnectionManager.execute,
    )
    DatabricksConnectionManager._cosmos_original_execute = _original_execute  # type: ignore[attr-defined]

    _leading_comments_re = re.compile(r"^(?:\s|--[^\n]*(?:\n|$)|/\*[\s\S]*?\*/)+", re.MULTILINE)
    _read_only_prefix_re = re.compile(r"^(?:SELECT|SHOW|DESCRIBE|DESC|EXPLAIN|USE|VALUES)\b", re.IGNORECASE)
    _temp_view_re = re.compile(r"^CREATE\s+(?:OR\s+REPLACE\s+)?TEMP(?:ORARY)?\s+VIEW\b", re.IGNORECASE)

    def _is_safe_setup_sql(sql: str) -> bool:
        cleaned = _leading_comments_re.sub("", sql or "").strip()
        if not cleaned:
            return False
        return bool(_read_only_prefix_re.match(cleaned) or _temp_view_re.match(cleaned))

    def execute(  # type: ignore[no-untyped-def]
        self, sql, auto_begin=False, fetch=None, limit: int | None = None
    ) -> tuple[DatabricksAdapterResponse, agate.Table]:
        if _is_safe_setup_sql(sql):
            return _original_execute(self, sql, auto_begin=auto_begin, fetch=fetch, limit=limit)
        return DatabricksAdapterResponse("mock_databricks_adapter_response"), empty_table()

    DatabricksConnectionManager.execute = execute


_LEADING_SQL_COMMENTS_RE = re.compile(r"^(?:\s|--[^\n]*(?:\n|$)|/\*[\s\S]*?\*/)+", re.MULTILINE)
_TEMP_RELATION_IDENT = (
    r"(?:(?:\`[^\`]+\`|[A-Za-z_][A-Za-z0-9_]*)\.)*"
    r"(?:\`[^\`]*__dbt_tmp[^\`]*\`|[A-Za-z_][A-Za-z0-9_]*__dbt_tmp[A-Za-z0-9_]*)"
)
_USING_TEMP_RE = re.compile(rf"(\bUSING)\s+{_TEMP_RELATION_IDENT}", re.IGNORECASE)
_FROM_TEMP_RE = re.compile(rf"(\bFROM)\s+{_TEMP_RELATION_IDENT}", re.IGNORECASE)
_TABLE_TEMP_RE = re.compile(rf"\bTABLE\s+{_TEMP_RELATION_IDENT}", re.IGNORECASE)
_ANY_TEMP_REF_RE = re.compile(r"__dbt_tmp\b", re.IGNORECASE)


def _strip_leading_sql_comments(sql: str) -> str:
    return _LEADING_SQL_COMMENTS_RE.sub("", sql or "").strip()


def _inline_temp_relations_in_run_sql(
    run_sql: str,
    compiled_sql: str | None,
    *,
    model_label: str = "",
) -> str:
    """Replace dbt-databricks session-scoped ``__dbt_tmp`` references with the compiled SELECT subquery.

    Databricks Statement Execution API runs each SQL statement in its own stateless session, so a
    temporary view created during setup does not exist when the async model task executes. Inlining
    the compiled query turns ``merge``, ``insert_overwrite``, ``append``, ``replace_where``,
    ``microbatch``, and DBR 17.1+ ``delete+insert`` (``replace on``) into a self-contained single
    SQL statement. If a ``__dbt_tmp`` reference cannot be safely inlined, fail loudly rather than
    silently running broken SQL or rebuilding the target table.
    """
    if not _ANY_TEMP_REF_RE.search(run_sql):
        return run_sql

    label = model_label or "<unknown model>"
    if not compiled_sql or not compiled_sql.strip():
        raise CosmosValueError(
            f"Cannot inline temporary relation in Databricks async SQL for {label}: "
            "compiled model SQL is missing or empty."
        )

    compiled_clean = compiled_sql.strip().rstrip(";").strip()
    if not compiled_clean:
        raise CosmosValueError(
            f"Cannot inline temporary relation in Databricks async SQL for {label}: "
            "compiled model SQL is empty."
        )

    rewritten = _USING_TEMP_RE.sub(lambda m: f"{m.group(1)} (\n{compiled_clean}\n)", run_sql)
    rewritten = _FROM_TEMP_RE.sub(lambda m: f"{m.group(1)} (\n{compiled_clean}\n)", rewritten)

    stripped_head = _strip_leading_sql_comments(rewritten)
    if re.match(r"^INSERT\s+INTO\b", stripped_head, re.IGNORECASE):
        rewritten = _TABLE_TEMP_RE.sub(lambda _m: f"SELECT * FROM (\n{compiled_clean}\n)", rewritten)

    if _ANY_TEMP_REF_RE.search(rewritten):
        raise CosmosValueError(
            f"Unsupported temporary relation reference in Databricks async SQL for {label}. "
            "Databricks Statement Execution API runs a single stateless statement per task and cannot "
            "safely execute statements that depend on unresolved __dbt_tmp relations."
        )
    return rewritten


def _load_manifest_models_by_rel_path(target_dir: Path) -> dict[str, dict[str, Any]]:
    manifest_path = target_dir / "manifest.json"
    if not manifest_path.is_file():
        return {}
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    by_rel: dict[str, dict[str, Any]] = {}
    for node in (manifest.get("nodes") or {}).values():
        if node.get("resource_type") != "model":
            continue
        pkg = node.get("package_name") or ""
        orig = (node.get("original_file_path") or "").lstrip("/")
        if pkg and orig:
            by_rel[f"{pkg}/{orig}"] = node
    return by_rel


def _prepare_async_run_sql(tmp_project_dir: str | Path) -> None:
    """Validate and rewrite compiled Databricks ``target/run`` SQL files for stateless async execution."""
    target_dir = Path(tmp_project_dir) / "target"
    run_dir = target_dir / "run"
    compiled_dir = target_dir / "compiled"
    if not run_dir.is_dir():
        return

    manifest_models = _load_manifest_models_by_rel_path(target_dir)

    for run_file in sorted(run_dir.rglob("*.sql")):
        if not run_file.is_file():
            continue
        rel_path = run_file.relative_to(run_dir).as_posix()
        run_sql = run_file.read_text(encoding="utf-8")
        compiled_file = compiled_dir / rel_path
        compiled_sql = compiled_file.read_text(encoding="utf-8") if compiled_file.is_file() else None

        node = manifest_models.get(rel_path)
        if node:
            config = node.get("config") or {}
            if config.get("materialized") == "incremental":
                strategy = (config.get("incremental_strategy") or "merge").lower()
                stripped = _strip_leading_sql_comments(run_sql)
                if (
                    strategy == "delete+insert"
                    and re.match(r"^INSERT\s+INTO\b", stripped, re.IGNORECASE)
                    and "replace on" not in stripped.lower()
                ):
                    raise CosmosValueError(
                        f"Unsupported incremental_strategy='delete+insert' (legacy multi-statement DELETE + INSERT) "
                        f"for Databricks AIRFLOW_ASYNC model {rel_path}. Only single-statement strategies "
                        "(such as merge, append, insert_overwrite, replace_where, microbatch, or DBR 17.1+ "
                        "delete+insert using REPLACE ON) can run safely via Databricks Statement Execution API."
                    )
                if config.get("use_materialization_v2") and _ANY_TEMP_REF_RE.search(run_sql):
                    raise CosmosValueError(
                        f"Unsupported use_materialization_v2=True for Databricks AIRFLOW_ASYNC incremental model "
                        f"{rel_path}: v2 materialization requires a persistent intermediate table across statements."
                    )

        rewritten = _inline_temp_relations_in_run_sql(run_sql, compiled_sql, model_label=rel_path)
        if rewritten != run_sql:
            run_file.write_text(rewritten, encoding="utf-8")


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
