from __future__ import annotations

import base64
import sys
import types
import zlib
from collections.abc import Sequence
from typing import Any
from unittest.mock import MagicMock, Mock, PropertyMock, patch

import pytest
from packaging.version import Version

# ---------------------------------------------------------------------------
# CI lockfiles install dbt-databricks but not apache-airflow-providers-databricks.
# Inject a minimal FakeDatabricksSQLStatementsOperator so the Cosmos module can
# import and so unit tests can exercise the operator without a live provider.
# ---------------------------------------------------------------------------
try:
    from airflow.providers.databricks.operators.databricks import (  # noqa: F401
        DatabricksSQLStatementsOperator as _RealDatabricksSQLStatementsOperator,
    )

    _PROVIDER_INSTALLED = True
except ImportError:
    _PROVIDER_INSTALLED = False

    try:
        from airflow.sdk.bases.operator import BaseOperator
    except ImportError:
        from airflow.models import BaseOperator

    class FakeDatabricksSQLStatementsOperator(BaseOperator):  # type: ignore[misc]
        template_fields: Sequence[str] = ("databricks_conn_id", "query_tags", "statement", "parameters")

        def __init__(
            self,
            statement: str = "",
            warehouse_id: str = "",
            *,
            catalog: str | None = None,
            schema: str | None = None,
            parameters: list[dict[str, Any]] | None = None,
            databricks_conn_id: str = "databricks_default",
            polling_period_seconds: int = 30,
            databricks_retry_limit: int = 3,
            databricks_retry_delay: int = 1,
            databricks_retry_args: dict[Any, Any] | None = None,
            do_xcom_push: bool = True,
            wait_for_termination: bool = True,
            timeout: float = 3600,
            deferrable: bool = False,
            query_tags: dict[str, str | None] | None = None,
            include_airflow_query_tags: bool = True,
            **kwargs: Any,
        ) -> None:
            super().__init__(**kwargs)
            self.statement = statement
            self.warehouse_id = warehouse_id
            self.catalog = catalog
            self.schema = schema
            self.parameters = parameters
            self.databricks_conn_id = databricks_conn_id
            self.polling_period_seconds = polling_period_seconds
            self.databricks_retry_limit = databricks_retry_limit
            self.databricks_retry_delay = databricks_retry_delay
            self.databricks_retry_args = databricks_retry_args
            self.do_xcom_push = do_xcom_push
            self.wait_for_termination = wait_for_termination
            self.timeout = timeout
            self.deferrable = deferrable
            self.query_tags = query_tags or {}
            self.include_airflow_query_tags = include_airflow_query_tags
            self.statement_id: str | None = None

        def execute(self, context: Any) -> None:
            return None

        def execute_complete(self, context: Any, event: dict[str, Any]) -> None:
            return None

    providers_mod = types.ModuleType("airflow.providers")
    databricks_mod = types.ModuleType("airflow.providers.databricks")
    operators_mod = types.ModuleType("airflow.providers.databricks.operators")
    databricks_ops_mod = types.ModuleType("airflow.providers.databricks.operators.databricks")
    databricks_ops_mod.DatabricksSQLStatementsOperator = FakeDatabricksSQLStatementsOperator  # type: ignore[attr-defined]

    sys.modules.setdefault("airflow.providers", providers_mod)
    sys.modules["airflow.providers.databricks"] = databricks_mod
    sys.modules["airflow.providers.databricks.operators"] = operators_mod
    sys.modules["airflow.providers.databricks.operators.databricks"] = databricks_ops_mod

    # Force a clean import of the Cosmos module against the stub.
    sys.modules.pop("cosmos.operators._asynchronous.databricks", None)

from airflow.providers.databricks.operators.databricks import DatabricksSQLStatementsOperator

from cosmos.config import ProfileConfig
from cosmos.constants import AIRFLOW_VERSION
from cosmos.exceptions import CosmosValueError
from cosmos.operators._asynchronous.databricks import (
    DbtRunAirflowAsyncDatabricksOperator,
    _configure_databricks_async_op_args,
    extract_warehouse_id_from_http_path,
    resolve_databricks_warehouse_id,
)


@pytest.fixture
def profile_config_mock():
    """Fixture to create a mock ProfileConfig for Databricks."""
    mock_config = MagicMock(spec=ProfileConfig)
    mock_config.get_profile_type.return_value = "databricks"
    mock_config.profile_mapping.conn_id = "databricks_default"
    mock_config.profile_mapping.profile = {
        "catalog": "test_catalog",
        "schema": "test_schema",
        "http_path": "/sql/1.0/warehouses/abc123warehouse",
        "host": "dbc-example.cloud.databricks.com",
    }
    return mock_config


@pytest.mark.parametrize(
    "http_path, expected",
    [
        ("/sql/1.0/warehouses/abc123", "abc123"),
        ("/sql/1.0/warehouses/abc123/", "abc123"),
        ("/sql/protocolv1/o/123/456", None),
        (None, None),
        ("", None),
    ],
)
def test_extract_warehouse_id_from_http_path(http_path, expected):
    assert extract_warehouse_id_from_http_path(http_path) == expected


def test_resolve_databricks_warehouse_id_prefers_explicit():
    assert resolve_databricks_warehouse_id({"http_path": "/sql/1.0/warehouses/from-path"}, warehouse_id="explicit") == (
        "explicit"
    )


def test_resolve_databricks_warehouse_id_from_profile_field():
    assert resolve_databricks_warehouse_id({"warehouse_id": "from-profile", "http_path": "/sql/1.0/warehouses/x"}) == (
        "from-profile"
    )


def test_resolve_databricks_warehouse_id_from_http_path():
    assert resolve_databricks_warehouse_id({"http_path": "/sql/1.0/warehouses/from-path"}) == "from-path"


def test_resolve_databricks_warehouse_id_missing_raises():
    with pytest.raises(CosmosValueError, match="SQL warehouse id"):
        resolve_databricks_warehouse_id({"http_path": "/sql/protocolv1/o/123/456"})


def test_dbt_run_airflow_async_databricks_operator_init(profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    assert isinstance(operator, DbtRunAirflowAsyncDatabricksOperator)
    assert isinstance(operator, DatabricksSQLStatementsOperator)
    assert operator.project_dir == "/path/to/project"
    assert operator.profile_config == profile_config_mock
    assert operator.databricks_conn_id == "databricks_default"
    assert operator.warehouse_id == "abc123warehouse"
    assert operator.catalog == "test_catalog"
    assert operator.schema == "test_schema"
    assert operator.full_refresh is False
    assert operator.deferrable is True


def test_dbt_run_airflow_async_databricks_operator_init_with_deferrable_false_warns(profile_config_mock):
    mock_log = MagicMock()
    with patch.object(DbtRunAirflowAsyncDatabricksOperator, "log", new_callable=PropertyMock, return_value=mock_log):
        operator = DbtRunAirflowAsyncDatabricksOperator(
            task_id="test_task",
            project_dir="/path/to/project",
            profile_config=profile_config_mock,
            dbt_kwargs={"task_id": "test_task"},
            deferrable=False,
        )
    assert operator.deferrable is True
    warning_messages = " ".join(str(call.args[0]) for call in mock_log.warning.call_args_list)
    assert "deferrable=True" in warning_messages


def test_dbt_run_airflow_async_databricks_operator_warehouse_id_override(profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
        warehouse_id="override-wh",
    )
    assert operator.warehouse_id == "override-wh"


@pytest.mark.parametrize("field", ["compiled_sql", "freshness"])
def test_dbt_run_airflow_async_databricks_operator_rejects_output_only_template_fields(profile_config_mock, field):
    with pytest.raises(CosmosValueError, match=field):
        DbtRunAirflowAsyncDatabricksOperator(
            task_id="test_task",
            project_dir="/path/to/project",
            profile_config=profile_config_mock,
            dbt_kwargs={"task_id": "test_task", field: "value-the-user-tried-to-set"},
        )


def test_dbt_run_airflow_async_databricks_operator_base_cmd(profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert operator.base_cmd == ["run"]


def test_get_sql_from_xcom(profile_config_mock):
    fake_sql = "SELECT 42;"
    compressed_sql = zlib.compress(fake_sql.encode("utf-8"))
    compressed_b64_sql = base64.b64encode(compressed_sql).decode("utf-8")

    mock_context = {"ti": MagicMock()}
    mock_context["ti"].xcom_pull.return_value = compressed_b64_sql

    obj = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    obj.project_dir = "/tmp/project/subdir"
    obj.async_context = {
        "dbt_node_config": {"file_path": "/tmp/project/models_test.sql"},
        "dbt_dag_task_group_identifier": "tg1",
        "run_id": "rid123",
    }

    result = obj.get_sql_from_xcom(mock_context)

    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key="models_test.sql",
    )
    assert result == fake_sql


@patch.object(DbtRunAirflowAsyncDatabricksOperator, "build_and_run_cmd")
@patch("cosmos.operators._asynchronous.databricks.settings.enable_setup_async_task", False)
def test_dbt_run_airflow_async_databricks_operator_execute_without_setup(mock_build_and_run_cmd, profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = False

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    assert mock_build_and_run_cmd.call_count == 1
    _args, kwargs = mock_build_and_run_cmd.call_args
    assert kwargs["context"] == mock_context
    assert kwargs["run_as_async"] is True
    assert kwargs["async_context"]["profile_type"] == "databricks"
    assert kwargs["async_context"]["async_operator"] == DatabricksSQLStatementsOperator


@patch("cosmos.operators._asynchronous.databricks.DatabricksSQLStatementsOperator.execute")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "get_sql_from_xcom")
@patch("cosmos.operators._asynchronous.databricks.settings.enable_setup_async_task", True)
@patch("cosmos.operators._asynchronous.databricks.settings.upload_sql_to_xcom", True)
def test_dbt_run_airflow_async_databricks_operator_execute_with_xcom(
    mock_get_sql, mock_super_execute, profile_config_mock
):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = False
    mock_get_sql.return_value = "SELECT * FROM test_table"

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    mock_get_sql.assert_called()
    mock_super_execute.assert_called_once()
    assert operator.statement == "SELECT * FROM test_table"


@patch("cosmos.operators._asynchronous.databricks.DatabricksSQLStatementsOperator.execute")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "get_remote_sql")
@patch("cosmos.operators._asynchronous.databricks.settings.enable_setup_async_task", True)
@patch("cosmos.operators._asynchronous.databricks.settings.upload_sql_to_xcom", False)
def test_dbt_run_airflow_async_databricks_operator_execute_with_remote(
    mock_get_remote_sql, mock_super_execute, profile_config_mock
):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = False
    mock_get_remote_sql.return_value = "SELECT * FROM remote_table"

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    mock_get_remote_sql.assert_called()
    mock_super_execute.assert_called_once()
    assert operator.statement == "SELECT * FROM remote_table"


@pytest.fixture
def async_operator_mock():
    return Mock()


def test_configure_databricks_async_op_args_valid(async_operator_mock):
    sql_query = "SELECT * FROM test_table"
    result = _configure_databricks_async_op_args(async_operator_mock, sql=sql_query)
    assert result == async_operator_mock
    assert result.statement == sql_query


def test_configure_databricks_async_op_args_missing_sql(async_operator_mock):
    with pytest.raises(CosmosValueError, match="Keyword argument 'sql' is required for Databricks Async operator"):
        _configure_databricks_async_op_args(async_operator_mock)


@patch("cosmos.settings.upload_sql_to_xcom", False)
@patch("cosmos.operators._asynchronous.databricks.DbtRunAirflowAsyncDatabricksOperator.get_remote_sql")
@patch("cosmos.operators._asynchronous.databricks.DbtRunAirflowAsyncDatabricksOperator._override_rtif")
def test_store_compiled_sql(mock_override_rtif, mock_get_remote_sql, profile_config_mock):
    mock_get_remote_sql.return_value = "SELECT * FROM test_table;"

    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    mock_context = {"ti": MagicMock()}

    operator._store_template_fields(mock_context)

    assert operator.compiled_sql == "SELECT * FROM test_table;"
    assert operator.catalog == "test_catalog"
    assert operator.schema == "test_schema"
    mock_override_rtif.assert_called()


@patch("cosmos.operators._asynchronous.databricks.DbtRunAirflowAsyncDatabricksOperator._store_template_fields")
def test_execute_complete(mock_store_sql, profile_config_mock):
    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"
    mock_event = {"statement_id": "stmt-1", "state": "{}", "error": None}

    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = False

    with patch.object(DatabricksSQLStatementsOperator, "execute_complete", return_value=None) as mock_super_execute:
        result = operator.execute_complete(mock_context, mock_event)

    assert result is None
    mock_super_execute.assert_called_once_with(context=mock_context, event=mock_event)
    mock_store_sql.assert_called_once_with(context=mock_context)


def test_dbt_run_airflow_async_databricks_operator_with_full_refresh(profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task", "full_refresh": True},
    )
    assert operator.full_refresh is True


@patch.object(DbtRunAirflowAsyncDatabricksOperator, "build_and_run_cmd")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_register_event")
@patch("cosmos.operators._asynchronous.databricks.settings.enable_setup_async_task", False)
def test_execute_calls_register_event_when_emit_datasets_true(
    mock_register_event, mock_store_template_fields, mock_build_and_run_cmd, profile_config_mock
):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = True

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    mock_register_event.assert_called_once_with(mock_context)


@patch.object(DbtRunAirflowAsyncDatabricksOperator, "build_and_run_cmd")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_register_event")
@patch("cosmos.operators._asynchronous.databricks.settings.enable_setup_async_task", False)
def test_execute_does_not_call_register_event_when_emit_datasets_false(
    mock_register_event, mock_store_template_fields, mock_build_and_run_cmd, profile_config_mock
):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = False

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    mock_register_event.assert_not_called()


@patch.object(DbtRunAirflowAsyncDatabricksOperator, "register_dataset")
def test_register_event_with_catalog(mock_register_dataset, profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.host = "dbc-example.cloud.databricks.com"
    operator.catalog = "my_catalog"
    operator.schema = "my_schema"
    operator.async_context = {"dbt_node_config": {"unique_id": "model.my_project.my_complex_table_name"}}

    operator._register_event(MagicMock())

    mock_register_dataset.assert_called_once()
    args, _kwargs = mock_register_dataset.call_args
    assert args[0] == []
    assert len(args[1]) == 1
    if AIRFLOW_VERSION >= Version("3.0.0"):
        assert (
            args[1][0].uri == "databricks://dbc-example.cloud.databricks.com/my_catalog/my_schema/my_complex_table_name"
        )
    else:
        assert "my_catalog" in args[1][0].uri
        assert "my_complex_table_name" in args[1][0].uri


@patch.object(DbtRunAirflowAsyncDatabricksOperator, "register_dataset")
def test_register_event_without_catalog_skips(mock_register_dataset, profile_config_mock):
    """Databricks Asset URIs require host/catalog/schema; skip emission when catalog is missing."""
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.host = "dbc-example.cloud.databricks.com"
    operator.catalog = ""
    operator.schema = "my_schema"
    operator.async_context = {"dbt_node_config": {"unique_id": "model.my_project.my_model"}}

    operator._register_event(MagicMock())

    mock_register_dataset.assert_not_called()


@patch("cosmos.operators._asynchronous.databricks.settings.enable_dataset_alias", True)
def test_init_sets_outlets_when_dataset_alias_enabled(profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert operator.outlets
    assert len(operator.outlets) == 1
    outlet = operator.outlets[0]
    assert outlet.__class__.__name__ in {"DatasetAlias", "AssetAlias"}
    assert "test_task" in outlet.name


@patch("cosmos.operators._asynchronous.databricks.settings.enable_dataset_alias", False)
def test_init_skips_outlets_when_dataset_alias_disabled(profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert not operator.outlets


def _object_storage_path_target() -> str:
    try:
        import airflow.sdk  # noqa: F401

        return "airflow.sdk.ObjectStoragePath"
    except ImportError:
        return "airflow.io.path.ObjectStoragePath"


def test_get_remote_sql_reads_from_object_storage(profile_config_mock):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/tmp/myproject/subdir",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.async_context = {
        "dbt_node_config": {"file_path": "/tmp/myproject/target/run/models/foo.sql"},
        "dbt_dag_task_group_identifier": "tg1",
        "run_id": "rid123",
    }

    fake_file = MagicMock()
    fake_file.read.return_value = "SELECT 1;"
    fake_path = MagicMock()
    fake_path.open.return_value.__enter__.return_value = fake_file

    with (
        patch("cosmos.operators._asynchronous.databricks.remote_target_path", "s3://bucket/cosmos-async/"),
        patch("cosmos.operators._asynchronous.databricks.remote_target_path_conn_id", "aws_default"),
        patch(_object_storage_path_target(), return_value=fake_path),
    ):
        result = operator.get_remote_sql()

    assert result == "SELECT 1;"
    fake_file.read.assert_called_once()
    fake_path.open.assert_called_once()


ASYNC_EMIT_DATASETS_VALUES = [
    (True, True),
    ("True", True),
    (" true ", True),
    (False, False),
    ("False", False),
    ("false", False),
    ("0", False),
    (" false ", False),
]


@pytest.mark.parametrize("emit_datasets, expected_emission", ASYNC_EMIT_DATASETS_VALUES)
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "build_and_run_cmd")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_register_event")
@patch("cosmos.operators._asynchronous.databricks.settings.enable_setup_async_task", False)
def test_execute_resolves_rendered_emit_datasets(
    mock_register_event,
    mock_store_template_fields,
    mock_build_and_run_cmd,
    profile_config_mock,
    emit_datasets,
    expected_emission,
):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = emit_datasets

    operator.execute(MagicMock())

    assert mock_register_event.called is expected_emission


@pytest.mark.parametrize("emit_datasets, expected_emission", ASYNC_EMIT_DATASETS_VALUES)
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncDatabricksOperator, "_register_event")
def test_execute_complete_resolves_rendered_emit_datasets(
    mock_register_event, mock_store_template_fields, profile_config_mock, emit_datasets, expected_emission
):
    operator = DbtRunAirflowAsyncDatabricksOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = emit_datasets

    with patch.object(DatabricksSQLStatementsOperator, "execute_complete"):
        operator.execute_complete(MagicMock(), {"statement_id": "s1", "state": "{}", "error": None})

    assert mock_register_event.called is expected_emission


def test_provider_stub_flag_is_boolean():
    """Sanity check so the stub path is exercised in CI without the real provider."""
    assert isinstance(_PROVIDER_INSTALLED, bool)


# ---------------------------------------------------------------------------
# Setup adapter mocking & incremental temp-relation inlining tests
# ---------------------------------------------------------------------------


def test_mock_databricks_adapter_forwards_reads_and_blocks_writes():
    import types

    calls = []

    class FakeConnectionManager:
        def execute(self, sql, auto_begin=False, fetch=None, limit=None):
            calls.append(sql)
            return ("real_response", "real_table")

    class FakeAdapterResponse:
        def __init__(self, msg):
            self.msg = msg

    fake_conn_mod = types.ModuleType("dbt.adapters.databricks.connections")
    fake_conn_mod.DatabricksConnectionManager = FakeConnectionManager
    fake_conn_mod.DatabricksAdapterResponse = FakeAdapterResponse

    fake_agate = types.ModuleType("agate")
    fake_agate_helper = types.ModuleType("dbt_common.clients.agate_helper")
    fake_agate_helper.empty_table = lambda: "empty_table"

    with patch.dict(
        sys.modules,
        {
            "agate": fake_agate,
            "dbt": types.ModuleType("dbt"),
            "dbt.adapters": types.ModuleType("dbt.adapters"),
            "dbt.adapters.databricks": types.ModuleType("dbt.adapters.databricks"),
            "dbt.adapters.databricks.connections": fake_conn_mod,
            "dbt_common": types.ModuleType("dbt_common"),
            "dbt_common.clients": types.ModuleType("dbt_common.clients"),
            "dbt_common.clients.agate_helper": fake_agate_helper,
        },
    ):
        from cosmos.operators._asynchronous.databricks import _mock_databricks_adapter

        # Calling twice must stay idempotent and preserve the real execute reference.
        _mock_databricks_adapter()
        _mock_databricks_adapter()

        mgr = FakeConnectionManager()

        read_queries = [
            "/* dbt comment */ SELECT table_name FROM system.information_schema.tables",
            "-- leading comment\nSHOW TABLES IN workspace.cosmos_async_test",
            "DESCRIBE TABLE EXTENDED workspace.cosmos_async_test.orders_incremental AS JSON",
            "DESC workspace.cosmos_async_test.orders_incremental",
            "EXPLAIN SELECT 1",
            "USE CATALOG workspace",
            "CREATE OR REPLACE TEMPORARY VIEW `orders_incremental__dbt_tmp` AS SELECT 1",
            "create temp view `m__dbt_tmp` as select 1",
        ]
        for q in read_queries:
            resp, tbl = mgr.execute(q, fetch=True)
            assert resp == "real_response"
            assert tbl == "real_table"

        assert len(calls) == len(read_queries)

        write_queries = [
            "/* dbt */ create or replace table `workspace`.`s`.`t` using delta as select 1",
            "create or replace view `workspace`.`s`.`v` as select 1",
            "merge into `workspace`.`s`.`t` as d using `t__dbt_tmp` as s on d.id = s.id when matched then update set *",
            "insert into `workspace`.`s`.`t` select 1",
            "delete from `workspace`.`s`.`t` where id = 1",
            "drop table if exists `workspace`.`s`.`t`",
            "alter table `workspace`.`s`.`t` cluster by none",
            "create schema if not exists `workspace`.`s`",
            "with cte as (select 1) insert into t select * from cte",
            "",
        ]
        for q in write_queries:
            resp, tbl = mgr.execute(q, fetch=False)
            assert isinstance(resp, FakeAdapterResponse)
            assert tbl == "empty_table"

        # None of the write queries reached the original execute
        assert len(calls) == len(read_queries)


def test_inline_temp_relations_merge_strategy():
    from cosmos.operators._asynchronous.databricks import _inline_temp_relations_in_run_sql

    run_sql = """-- back compat for old kwarg name
    merge into `workspace`.`cosmos_async_test`.`orders_incremental` as DBT_INTERNAL_DEST
    using `orders_incremental__dbt_tmp` as DBT_INTERNAL_SOURCE
    on DBT_INTERNAL_SOURCE.`order_id` <=> DBT_INTERNAL_DEST.`order_id`
    when matched then update set *
    when not matched then insert *"""

    compiled_sql = """
    with src as (select order_id, status from `workspace`.`cosmos_async_test`.`stg_orders`)
    select * from src where status rlike '\\w+';
    """

    rewritten = _inline_temp_relations_in_run_sql(run_sql, compiled_sql, model_label="jaffle_dbx/models/orders_incremental.sql")
    assert "__dbt_tmp" not in rewritten
    assert "using (" in rewritten.lower()
    assert "as DBT_INTERNAL_SOURCE" in rewritten
    assert "rlike '\\w+'" in rewritten
    assert not rewritten.rstrip().endswith(";")


@pytest.mark.parametrize(
    "run_sql,expected_fragment",
    [
        (
            "insert overwrite table `w`.`s`.`t` by name select * from `t__dbt_tmp`",
            "from (\nselect 1 as id\n)",
        ),
        (
            "INSERT INTO `w`.`s`.`t` BY NAME REPLACE WHERE dt >= '2026-01-01' TABLE `t__dbt_tmp`",
            "SELECT * FROM (\nselect 1 as id\n)",
        ),
        (
            "insert into table `w`.`s`.`t` as target replace on (target.`id` <=> temp.`id`) (select `id` from `t__dbt_tmp`) as temp",
            "from (\nselect 1 as id\n)) as temp",
        ),
    ],
)
def test_inline_temp_relations_other_single_statement_strategies(run_sql, expected_fragment):
    from cosmos.operators._asynchronous.databricks import _inline_temp_relations_in_run_sql

    rewritten = _inline_temp_relations_in_run_sql(run_sql, "select 1 as id;", model_label="m.sql")
    assert "__dbt_tmp" not in rewritten
    assert expected_fragment in rewritten


def test_inline_temp_relations_leaves_non_incremental_sql_unchanged():
    from cosmos.operators._asynchronous.databricks import _inline_temp_relations_in_run_sql

    run_sql = "create or replace table `w`.`s`.`customers` using delta as select 1"
    assert _inline_temp_relations_in_run_sql(run_sql, "select 1") == run_sql


def test_inline_temp_relations_fails_loudly_when_compiled_sql_missing():
    from cosmos.operators._asynchronous.databricks import _inline_temp_relations_in_run_sql

    run_sql = "merge into `w`.`s`.`t` as d using `t__dbt_tmp` as s on d.id = s.id when matched then update set *"
    with pytest.raises(CosmosValueError, match="compiled model SQL is missing"):
        _inline_temp_relations_in_run_sql(run_sql, None, model_label="jaffle/models/t.sql")


def test_inline_temp_relations_fails_loudly_on_unhandled_temp_reference():
    from cosmos.operators._asynchronous.databricks import _inline_temp_relations_in_run_sql

    run_sql = "drop view if exists `t__dbt_tmp`"
    with pytest.raises(CosmosValueError, match="Unsupported temporary relation reference"):
        _inline_temp_relations_in_run_sql(run_sql, "select 1", model_label="jaffle/models/t.sql")


def test_prepare_async_run_sql_rewrites_merge_in_place(tmp_path):
    import json

    from cosmos.operators._asynchronous.databricks import _prepare_async_run_sql

    run_file = tmp_path / "target" / "run" / "proj" / "models" / "orders.sql"
    compiled_file = tmp_path / "target" / "compiled" / "proj" / "models" / "orders.sql"
    run_file.parent.mkdir(parents=True)
    compiled_file.parent.mkdir(parents=True)

    run_file.write_text(
        "merge into `w`.`s`.`orders` as DBT_INTERNAL_DEST using `orders__dbt_tmp` as DBT_INTERNAL_SOURCE on DBT_INTERNAL_SOURCE.`id` <=> DBT_INTERNAL_DEST.`id` when matched then update set *",
        encoding="utf-8",
    )
    compiled_file.write_text("select id from `w`.`s`.`stg_orders`", encoding="utf-8")
    (tmp_path / "target" / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.proj.orders": {
                        "resource_type": "model",
                        "package_name": "proj",
                        "original_file_path": "models/orders.sql",
                        "config": {"materialized": "incremental", "incremental_strategy": "merge"},
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    _prepare_async_run_sql(tmp_path)
    updated = run_file.read_text(encoding="utf-8")
    assert "__dbt_tmp" not in updated
    assert "select id from `w`.`s`.`stg_orders`" in updated


def test_prepare_async_run_sql_fails_loudly_on_legacy_delete_insert(tmp_path):
    import json

    from cosmos.operators._asynchronous.databricks import _prepare_async_run_sql

    run_file = tmp_path / "target" / "run" / "proj" / "models" / "orders.sql"
    compiled_file = tmp_path / "target" / "compiled" / "proj" / "models" / "orders.sql"
    run_file.parent.mkdir(parents=True)
    compiled_file.parent.mkdir(parents=True)

    run_file.write_text("insert into `w`.`s`.`orders` by name select id from `orders__dbt_tmp`", encoding="utf-8")
    compiled_file.write_text("select id from `w`.`s`.`stg_orders`", encoding="utf-8")
    (tmp_path / "target" / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.proj.orders": {
                        "resource_type": "model",
                        "package_name": "proj",
                        "original_file_path": "models/orders.sql",
                        "config": {"materialized": "incremental", "incremental_strategy": "delete+insert"},
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(CosmosValueError, match=r"delete\+insert"):
        _prepare_async_run_sql(tmp_path)


def test_prepare_async_run_sql_fails_loudly_on_materialization_v2(tmp_path):
    import json

    from cosmos.operators._asynchronous.databricks import _prepare_async_run_sql

    run_file = tmp_path / "target" / "run" / "proj" / "models" / "orders.sql"
    compiled_file = tmp_path / "target" / "compiled" / "proj" / "models" / "orders.sql"
    run_file.parent.mkdir(parents=True)
    compiled_file.parent.mkdir(parents=True)

    run_file.write_text("merge into `w`.`s`.`orders` as d using `w`.`s`.`orders__dbt_tmp` as s on d.id = s.id when matched then update set *", encoding="utf-8")
    compiled_file.write_text("select id from `w`.`s`.`stg_orders`", encoding="utf-8")
    (tmp_path / "target" / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.proj.orders": {
                        "resource_type": "model",
                        "package_name": "proj",
                        "original_file_path": "models/orders.sql",
                        "config": {
                            "materialized": "incremental",
                            "incremental_strategy": "merge",
                            "use_materialization_v2": True,
                        },
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(CosmosValueError, match="use_materialization_v2"):
        _prepare_async_run_sql(tmp_path)


def test_handle_async_execution_calls_prepare_async_run_sql(tmp_path):
    from cosmos.operators.local import DbtRunLocalOperator

    op = DbtRunLocalOperator(
        task_id="setup",
        project_dir=str(tmp_path),
        profile_config=MagicMock(),
    )
    with (
        patch("cosmos.operators.local.settings.enable_setup_async_task", True),
        patch("cosmos.operators.local.settings.upload_sql_to_xcom", True),
        patch.object(op, "_upload_sql_files_xcom") as mock_upload,
        patch("cosmos.operators._asynchronous.databricks._prepare_async_run_sql") as mock_prepare,
    ):
        op._handle_async_execution(str(tmp_path), MagicMock(), {"profile_type": "databricks"})

    mock_prepare.assert_called_once_with(str(tmp_path))
    mock_upload.assert_called_once()
