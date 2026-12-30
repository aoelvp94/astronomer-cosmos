# Live Snowflake AIRFLOW_ASYNC smoke project (fork-only)

Tiny dbt project + runner to exercise `ExecutionMode.AIRFLOW_ASYNC` against a
real Snowflake account later. **Never commit credentials.**

## Env vars (only these)

| Variable | Purpose |
| --- | --- |
| `SNOWFLAKE_ACCOUNT` | Account identifier |
| `SNOWFLAKE_USER` | User |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | Path to an unencrypted PKCS8 private key (key-pair auth) |
| `SNOWFLAKE_ROLE` | Role |
| `SNOWFLAKE_WAREHOUSE` | Warehouse |
| `SNOWFLAKE_DATABASE` | Database |
| `SNOWFLAKE_SCHEMA` | Schema |

## Run

```bash
export SNOWFLAKE_ACCOUNT=...
export SNOWFLAKE_USER=...
export SNOWFLAKE_PRIVATE_KEY_FILE=/path/to/rsa_key.p8
export SNOWFLAKE_ROLE=...
export SNOWFLAKE_WAREHOUSE=...
export SNOWFLAKE_DATABASE=...
export SNOWFLAKE_SCHEMA=...

# From repo root, with Airflow 3 + astronomer-cosmos[dbt-snowflake,snowflake] installed
python dev/live_snowflake/run_async_dag.py
```

The script creates/replaces Airflow connection `live_snowflake_async` from those
env vars and runs `DbtDag(...).test()`.

## Auth caveat

The runner uses key-pair auth (`private_key_file` in the connection extras) for
both dbt setup/compile and the deferrable SQL API execute path.
`SnowflakeSqlApiOperator` needs key-pair JWT or OAuth and does not accept a
password.
