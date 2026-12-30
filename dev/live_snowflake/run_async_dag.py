#!/usr/bin/env python3
"""
Fork-only live runner for Snowflake AIRFLOW_ASYNC.

Reads ONLY these environment variables (never commit credentials):

  SNOWFLAKE_ACCOUNT
  SNOWFLAKE_USER
  SNOWFLAKE_PASSWORD
  SNOWFLAKE_ROLE
  SNOWFLAKE_WAREHOUSE
  SNOWFLAKE_DATABASE
  SNOWFLAKE_SCHEMA

Usage (from repo root, with Airflow 3 + Cosmos + providers installed):

  export SNOWFLAKE_ACCOUNT=...
  export SNOWFLAKE_USER=...
  export SNOWFLAKE_PASSWORD=...
  export SNOWFLAKE_ROLE=...
  export SNOWFLAKE_WAREHOUSE=...
  export SNOWFLAKE_DATABASE=...
  export SNOWFLAKE_SCHEMA=...
  python dev/live_snowflake/run_async_dag.py

Notes
-----
- Setup/compile uses dbt-snowflake via ProfileMapping (password OK).
- Deferrable model tasks use SnowflakeSqlApiOperator, which needs key-pair JWT
  or OAuth on the Airflow Snowflake connection for a full end-to-end SQL API
  run. Password-only connections can still exercise DAG build + setup compile;
  SQL API execute will fail until the connection also carries a private key.
- Requires a running Airflow meta-DB / home suitable for ``dag.test()`` and a
  triggerer for deferrable completion in a full deployment. ``dag.test()``
  behaviour for deferrable operators depends on your Airflow version.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path

REQUIRED_ENV = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ROLE",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
)

CONN_ID = "live_snowflake_async"
DBT_ADAPTER_VERSION = os.getenv("DBT_ADAPTER_VERSION", "1.9")


def _require_env() -> dict[str, str]:
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        raise SystemExit(
            "Missing required environment variables: "
            + ", ".join(missing)
            + ". Do not pass credentials on the CLI; export the vars listed in this script's docstring."
        )
    return {name: os.environ[name] for name in REQUIRED_ENV}


def _ensure_airflow_connection(env: dict[str, str]) -> None:
    """Create/replace a Snowflake connection from env vars only."""
    from airflow.models.connection import Connection

    try:
        from airflow.settings import Session
    except ImportError as exc:  # pragma: no cover
        raise SystemExit(f"Could not import Airflow Session: {exc}") from exc

    session = Session()
    try:
        existing = session.query(Connection).filter(Connection.conn_id == CONN_ID).one_or_none()
        if existing:
            session.delete(existing)
            session.commit()

        conn = Connection(
            conn_id=CONN_ID,
            conn_type="snowflake",
            login=env["SNOWFLAKE_USER"],
            password=env["SNOWFLAKE_PASSWORD"],
            schema=env["SNOWFLAKE_SCHEMA"],
            extra={
                "account": env["SNOWFLAKE_ACCOUNT"],
                "warehouse": env["SNOWFLAKE_WAREHOUSE"],
                "database": env["SNOWFLAKE_DATABASE"],
                "role": env["SNOWFLAKE_ROLE"],
            },
        )
        session.add(conn)
        session.commit()
    finally:
        session.close()
    print(f"Configured Airflow connection {CONN_ID!r} from environment variables.")


def main() -> int:
    env = _require_env()

    # Ensure Airflow home exists for standalone/dag.test usage.
    airflow_home = Path(os.environ.get("AIRFLOW_HOME", Path(__file__).resolve().parent / ".airflow"))
    airflow_home.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("AIRFLOW_HOME", str(airflow_home))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")

    _ensure_airflow_connection(env)

    from cosmos import DbtDag, ExecutionConfig, ExecutionMode, ProfileConfig, ProjectConfig, RenderConfig
    from cosmos.constants import TestBehavior
    from cosmos.profiles import SnowflakeUserPasswordProfileMapping

    project_dir = Path(__file__).resolve().parent / "dbt_project"

    dag = DbtDag(
        project_config=ProjectConfig(project_dir),
        profile_config=ProfileConfig(
            profile_name="live_snowflake",
            target_name="dev",
            profile_mapping=SnowflakeUserPasswordProfileMapping(
                conn_id=CONN_ID,
                profile_args={
                    "account": env["SNOWFLAKE_ACCOUNT"],
                    "database": env["SNOWFLAKE_DATABASE"],
                    "schema": env["SNOWFLAKE_SCHEMA"],
                    "warehouse": env["SNOWFLAKE_WAREHOUSE"],
                    "role": env["SNOWFLAKE_ROLE"],
                },
            ),
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.AIRFLOW_ASYNC,
            async_py_requirements=[f"dbt-snowflake=={DBT_ADAPTER_VERSION}"],
        ),
        render_config=RenderConfig(
            select=["path:models", "path:seeds"],
            test_behavior=TestBehavior.AFTER_EACH,
        ),
        schedule=None,
        start_date=datetime(2025, 1, 1),
        catchup=False,
        dag_id="live_snowflake_airflow_async",
        tags=["live", "snowflake", "async"],
        operator_args={
            "install_deps": True,
            "full_refresh": True,
            "virtualenv_dir": str(Path(__file__).resolve().parent / ".venv_dbt"),
        },
    )

    print(f"Running dag.test() for {dag.dag_id!r} with project {project_dir}")
    dag.test()
    print("dag.test() finished.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
