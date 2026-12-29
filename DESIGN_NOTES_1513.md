# Design notes: Databricks `ExecutionMode.AIRFLOW_ASYNC` (#1513)

> **NOT FOR UPSTREAM MERGE AS-IS.** This file is a working note for Aldo's fork
> (`aoelvp94/astronomer-cosmos`). Do not include it in a PR against
> `astronomer/astronomer-cosmos` unless maintainers ask for it. Prefer linking
> to this branch / summarizing in an issue comment instead.

## Why #2390 closed

[PR #2390](https://github.com/astronomer/astronomer-cosmos/pull/2390) (`feat: Implement ExecutionMode.AIRFLOW_ASYNC support for Databricks`) was **not rejected on product grounds**. It went stale and the stale bot closed it after inactivity.

Before that, review feedback blocked a clean merge:

1. **Wrong Airflow operator (maintainer blocker).** @pankajkoti noted that `DatabricksSqlOperator` is **not deferrable**, so it cannot deliver the async/worker-slot benefit Cosmos needs. Maintainers had already contributed [`DatabricksSQLStatementsOperator`](https://github.com/apache/airflow/pull/48507) (provider ≥ 7.3.0) specifically for Statement Execution API submit + async poll — that is the intended base class.
2. **Hard import of the Databricks provider** without an optional extra / lazy path (Copilot): environments without `apache-airflow-providers-databricks` would fail on import.
3. **Asset URI shape for Airflow 3** should use path-style URIs (same lesson as BigQuery async).
4. **Dataset emission when setup async is off** could leave empty catalog/schema.
5. **`DATABRICKS_ASYNC_PROPOSAL.md`** in-tree was stale / contradictory with the implementation.

CI was also red; Tatiana asked for fixes, then the PR went quiet and was auto-closed.

## Chosen approach (this branch)

Mirror the BigQuery async architecture in `cosmos/operators/_asynchronous/bigquery.py`:

| Piece | BigQuery | Databricks (this prototype) |
| --- | --- | --- |
| Provider operator | `BigQueryInsertJobOperator` (`deferrable=True`) | `DatabricksSQLStatementsOperator` (`deferrable=True`) |
| SQL source | Setup async → XCom or remote object path | Same |
| Adapter mock for compile | `_mock_bigquery_adapter` | `_mock_databricks_adapter` |
| Configure non-setup path | `_configure_bigquery_async_op_args` → `configuration.query` | `_configure_databricks_async_op_args` → `statement` |
| Connection | `profile_mapping.conn_id` → `gcp_conn_id` | `profile_mapping.conn_id` → `databricks_conn_id` |
| Warehouse / project context | BQ `project` / `dataset` from profile | `warehouse_id` (+ optional `catalog` / `schema`) |
| Supported list | `_SUPPORTED_DATABASES` | Adds `DATABRICKS_PROFILE_TYPE` |
| Asset URI (AF3) | `bigquery://project/dataset/table` | `databricks://{host}/{catalog}/{schema}/{table}` (provider sanitizer) |

`warehouse_id` resolution order:

1. `operator_args["warehouse_id"]`
2. profile / `profile_args["warehouse_id"]`
3. parse from profile `http_path` matching `/sql/1.0/warehouses/<id>`

This matches GetYourGuide's investigation on [#1513](https://github.com/astronomer/astronomer-cosmos/issues/1513): use `/api/2.0/sql/statements/` via the provider operator that already wraps submit + deferrable poll — **not** a hand-rolled HTTP client and **not** `DatabricksSqlOperator`.

## Limitations (document clearly)

1. **SQL warehouse only.** Statement Execution API does not run on interactive clusters. Cluster-style `http_path` values fail warehouse-id resolution unless `warehouse_id` is passed explicitly (and even then the API still needs a warehouse).
2. **Single statement per model task.** The API accepts one statement per request and does **not** keep session/temp-view context across requests (GetYourGuide finding on #1513). Multi-statement incremental strategies that create a TEMP VIEW then INSERT are unsupported — same practical class of limitation as BigQuery async incremental.
3. **Models only.** Seeds / tests / snapshots / sources still run like `LOCAL` (same as BigQuery async).
4. **No live warehouse validation in this branch.** Unit tests mock the provider operator. End-to-end proof needs a real workspace.
5. **Provider dependency.** Requires `apache-airflow-providers-databricks>=7.3.0` (extra: `astronomer-cosmos[databricks]`). Cosmos CI lockfiles today pin Google but not the Databricks provider; unit tests stub the provider module when it is missing.
6. **Airflow 3.** From Cosmos 1.16, `AIRFLOW_ASYNC` is Airflow 3-only.

## What a live Databricks validation needs

| Item | Example / notes |
| --- | --- |
| Workspace host | `dbc-xxxx.cloud.databricks.com` (Airflow connection `host`) |
| Auth | PAT in connection password / `extra.token`, or OAuth mapping |
| SQL warehouse | Running warehouse; `http_path=/sql/1.0/warehouses/<warehouse_id>` **or** explicit `warehouse_id` |
| Unity Catalog | `catalog` + `schema` the service principal / token can write |
| Airflow | ≥ 3.0, triggerer enabled, `apache-airflow-providers-databricks>=7.3.0` |
| Cosmos extras | `astronomer-cosmos[dbt-databricks,databricks]` |
| `ExecutionConfig` | `execution_mode=AIRFLOW_ASYNC`, `async_py_requirements=["dbt-databricks==…"]` |
| Smoke models | Prefer `table` / `view` materializations that compile to **one** statement; avoid multi-statement incremental |
| Checks | Setup async produces SQL; model task defers; statement succeeds in warehouse; dataset/asset URI emitted |

## Open questions for maintainers

1. Is `DatabricksSQLStatementsOperator` still the blessed base class for #1513, or has thinking moved (e.g. multi-statement / Commands API 1.2 for temp-view context)?
2. Should Cosmos split multi-statement compiled SQL and fail fast with a clear error, or only document the limitation?
3. Confirmed Asset URI shape with the Databricks provider sanitizer: `databricks://{host}/{catalog}/{schema}/{table}`. OK to skip emission when catalog/host/schema are missing?
4. Should `apache-airflow-providers-databricks` be added to the Hatch/CI lockfiles like Google, or stay optional-only?
5. Minimum materialization matrix for "supported": table + view only, or also simple incremental strategies that compile to a single `MERGE`?

## Draft English comment for #1513

*(Do **not** post from this agent — for Aldo to paste if desired.)*

---

Hi maintainers — following up on #1513 and the closed attempt in #2390.

**Why #2390 did not land:** it went stale after CI/review, but the substantive blocker from @pankajkoti was using `DatabricksSqlOperator`, which is not deferrable. The intended path is `DatabricksSQLStatementsOperator` (Statement Execution API), which the Databricks provider added for exactly this async submit + poll flow.

**Prototype on a fork:** I pushed a branch on `aoelvp94/astronomer-cosmos` that mirrors the BigQuery async architecture:

- `DbtRunAirflowAsyncDatabricksOperator` subclasses `DatabricksSQLStatementsOperator` with `deferrable=True`
- Reuses setup-async compiled SQL from XCom / remote target path
- Maps `ProfileMapping` → `databricks_conn_id`, resolves `warehouse_id` from `operator_args` / profile / `http_path`
- Mocks `_mock_databricks_adapter` for compile-without-execute
- Unit tests with provider stubs (no live workspace in this environment yet)
- Docs + a fork-local design note (not intended for the upstream tree)

**Known limits (aligned with GetYourGuide’s note here):** SQL warehouse only; one statement per request / no cross-request temp-view context, so many multi-statement incremental patterns won’t work.

Happy to open an upstream PR once you’ve confirmed the operator choice and the limitation set.

- Branch: [`cursor/databricks-airflow-async-a4ca`](https://github.com/aoelvp94/astronomer-cosmos/tree/cursor/databricks-airflow-async-a4ca)
- Compare vs fork main: https://github.com/aoelvp94/astronomer-cosmos/compare/main...cursor/databricks-airflow-async-a4ca

---
