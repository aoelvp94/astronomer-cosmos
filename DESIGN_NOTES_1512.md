# Design notes: Snowflake `ExecutionMode.AIRFLOW_ASYNC` (issue 1512)

> **NOT FOR UPSTREAM MERGE AS-IS.** This file is a working note for Aldo's fork
> (`aoelvp94/astronomer-cosmos`). Do not include it in a PR against
> `astronomer/astronomer-cosmos` unless maintainers ask for it. Prefer linking
> to this branch / summarizing in an issue comment instead.

## Why PR 1650 closed

[PR 1650](https://github.com/astronomer/astronomer-cosmos/pull/1650)
(`Extend EXECUTION_MODE.AIRFLOW_ASYNC for dbt-snowflake adapter`) was a draft
from @jroachgolf84 / @jroach-astronomer. It was **not rejected on product
grounds**. The author closed it ("going to open a new one") after it went
stale; a follow-up never landed.

What the draft already got right (and maintainers endorsed on issue 1512 /
PR 1650):

1. **Operator choice:** `SnowflakeSqlApiOperator` with `deferrable=True` (not
   the non-deferrable `SnowflakeOperator` / plain `SQLExecuteQueryOperator`
   path). @pankajkoti confirmed that choice in review.
2. **Adapter mock:** monkey-patch `SnowflakeConnectionManager.execute` to return
   `AdapterResponse` + `empty_table()` so setup async can compile SQL without
   running it in the warehouse (same pattern as BigQuery; there is no
   `SnowflakeAdapterResponse`).
3. **`_configure_snowflake_async_op_args`:** set `sql` on the async operator
   object for the non-setup-async path.

Gaps / review notes that blocked a clean finish:

- Compile-time mock was incomplete for some macros (`list_relations_without_caching`
  / `MappedSequence` error when triggering the DAG).
- Helper duplication (`get_remote_sql` / dataset wiring) vs the matured BigQuery
  async path (XCom upload, Airflow 3 AssetAlias, RTIF, `full_refresh` guard).
- No Asset URI emission aligned with the Snowflake provider sanitizer
  (`snowflake://{account}/{database}/{schema}/{table}`).
- Thin unit tests; no clear multi-statement / auth limitation docs.
- Draft never reached a green, reviewable state before stale close.

## Chosen approach (this branch)

Mirror the BigQuery async architecture in `cosmos/operators/_asynchronous/bigquery.py`
(and the sibling Databricks prototype on this fork), independent of that branch:

| Piece | BigQuery | Snowflake (this prototype) |
| --- | --- | --- |
| Provider operator | `BigQueryInsertJobOperator` (`deferrable=True`) | `SnowflakeSqlApiOperator` (`deferrable=True`) |
| SQL source | Setup async → XCom or remote object path | Same |
| Adapter mock for compile | `_mock_bigquery_adapter` | `_mock_snowflake_adapter` |
| Configure non-setup path | `_configure_bigquery_async_op_args` → `configuration.query` | `_configure_snowflake_async_op_args` → `sql` (+ `statement_count`) |
| Connection | `profile_mapping.conn_id` → `gcp_conn_id` | `profile_mapping.conn_id` → `snowflake_conn_id` |
| Warehouse / project context | BQ `project` / `dataset` from profile | `account` / `database` / `schema` / `warehouse` / `role` from profile or `operator_args` |
| Supported list | `_SUPPORTED_DATABASES` | Adds `SNOWFLAKE_PROFILE_TYPE` |
| Asset URI (AF3) | `bigquery://project/dataset/table` | `snowflake://{account}/{database}/{schema}/{table}` (provider sanitizer) |

Profile → Airflow Snowflake connection: existing Cosmos mappings
(`SnowflakeUserPasswordProfileMapping`, private-key variants) remain the source
of truth for dbt setup/compile. The async run task reuses `conn_id` and passes
`database` / `schema` / `warehouse` / `role` into `SnowflakeSqlApiOperator`.

## Multi-statement vs Databricks

Snowflake SQL API `MULTI_STATEMENT_COUNT`:

- `0` — variable number of statements in one request (Cosmos default)
- `1` — single statement
- `>1` — exact count

That **removes the hard single-statement limitation** we hit on Databricks
(Statement Execution API: one statement per request, no cross-request temp-view
context). Compiled incremental SQL that is multiple statements in **one** file
can run as one deferrable SQL API request with session context held for that
request. Override with `operator_args={"statement_count": N}` when useful.

Remaining SQL API limits still apply (`PUT` / `GET` / some `CALL` forms).

## Limitations (document clearly)

1. **Models only.** Seeds / tests / snapshots / sources still run like `LOCAL`
   (same as BigQuery async).
2. **SQL API auth.** Key-pair JWT or OAuth — **not** username/password alone.
   Password ProfileMapping is fine for setup/compile via dbt; the deferrable
   run needs a connection the SQL API accepts.
3. **Provider dependency.** `apache-airflow-providers-snowflake` (extra:
   `astronomer-cosmos[snowflake]`). Unit tests stub the provider when missing.
4. **Airflow 3.** From Cosmos 1.16, `AIRFLOW_ASYNC` is Airflow 3-only.
5. **No live warehouse validation in this environment.** Unit tests mock the
   provider. End-to-end proof needs a real Snowflake account (see below /
   `dev/live_snowflake/`).

## What a live Snowflake validation needs

| Item | Example / notes |
| --- | --- |
| Account identifier | `xy12345` or `org-account` (`SNOWFLAKE_ACCOUNT`) |
| User | Service user with rights on the target schema (`SNOWFLAKE_USER`) |
| Auth for SQL API | Key-pair (preferred) or OAuth on the Airflow Snowflake connection |
| Auth for dbt setup | Password **or** key-pair via ProfileMapping (`SNOWFLAKE_PASSWORD` for the env-only runner) |
| Role | Role that can create objects (`SNOWFLAKE_ROLE`) |
| Warehouse | Running warehouse (`SNOWFLAKE_WAREHOUSE`) |
| Database / schema | Writable (`SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`) |
| Airflow | ≥ 3.0, triggerer enabled, Snowflake provider installed |
| Cosmos extras | `astronomer-cosmos[dbt-snowflake,snowflake]` |
| `ExecutionConfig` | `execution_mode=AIRFLOW_ASYNC`, `async_py_requirements=["dbt-snowflake==…"]` |
| Smoke models | View / table / simple incremental; multi-statement OK with `statement_count=0` |
| Checks | Setup async produces SQL; model task defers; SQL API succeeds; Asset URI emitted |

## Open questions for maintainers

1. Is `SnowflakeSqlApiOperator` still the blessed base class for issue 1512?
2. Keep default `statement_count=0`, or auto-count statements and set an exact `N`?
3. Confirmed Asset URI: `snowflake://{account}/{database}/{schema}/{table}`. OK to skip emission when account/database/schema are missing?
4. Should `apache-airflow-providers-snowflake` join Hatch/CI lockfiles like Google, or stay optional-only?
5. Minimum materialization matrix for "supported": table + view + multi-statement incremental?

## Draft English comment for issue 1512

*(Do **not** post from this agent — for Aldo to paste if desired.)*

---

Hi maintainers — following up on issue 1512 and the closed draft in PR 1650.

**Why PR 1650 did not land:** it was a draft that went stale after early review; the author closed it intending a follow-up. The approach itself was on the right track: @pankajkoti confirmed using deferrable `SnowflakeSqlApiOperator`, and mocking `SnowflakeConnectionManager.execute` with `AdapterResponse` (no Snowflake-specific response type) matches the BigQuery compile-without-execute pattern.

**Prototype on a fork:** I pushed a branch on `aoelvp94/astronomer-cosmos` that mirrors the current BigQuery async architecture (Airflow 3-aware init, XCom/remote SQL, RTIF, AssetAlias):

- `DbtRunAirflowAsyncSnowflakeOperator` subclasses `SnowflakeSqlApiOperator` with `deferrable=True`
- Reuses setup-async compiled SQL from XCom / remote target path
- Maps `ProfileMapping` → `snowflake_conn_id`, and passes `database` / `schema` / `warehouse` / `role` from the profile
- Defaults `statement_count=0` so the SQL API accepts multi-statement compiled SQL in one request (important difference vs single-statement warehouse APIs)
- Emits Airflow 3 Asset URIs as `snowflake://{account}/{database}/{schema}/{table}`
- Unit tests with provider stubs (no live account in this environment yet)
- Docs + a fork-local design note (not intended for the upstream tree)
- Small `dev/live_snowflake/` runner for a later live `dag.test()` against env vars only

**Known limits:** SQL API auth is key-pair/OAuth (password ProfileMapping still works for setup/compile); models-only async; SQL API command restrictions (`PUT`/`GET`/some `CALL`).

Happy to open an upstream PR once you’ve confirmed the operator choice and the limitation set.

- Branch: [`cursor/snowflake-airflow-async-d27f`](https://github.com/aoelvp94/astronomer-cosmos/tree/cursor/snowflake-airflow-async-d27f)
- Compare vs fork main: https://github.com/aoelvp94/astronomer-cosmos/compare/main...cursor/snowflake-airflow-async-d27f

---
