from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from . import utils as test_utils

EXAMPLE_DAGS_DIR = Path(__file__).parent.parent / "dev/dags"

PROFILES_YML = """
default:
  target: dev
  outputs:
    dev: {{type: duckdb, path: '{database}', schema: dev}}
    prod: {{type: duckdb, path: '{database}', schema: prod}}
"""


@pytest.mark.integration
def test_example_state_selection_runs_only_modified_model(tmp_path, monkeypatch):
    pytest.importorskip("dbt.adapters.duckdb")
    import duckdb

    project_dir = tmp_path / "jaffle_shop"
    state_dir = tmp_path / "prod_state"
    database = tmp_path / "jaffle_shop.duckdb"
    # The models do not use the packages, so leaving out packages.yml avoids running dbt deps.
    shutil.copytree(
        EXAMPLE_DAGS_DIR / "dbt" / "jaffle_shop",
        project_dir,
        ignore=shutil.ignore_patterns("packages*.yml", "package-lock.yml", "dbt_packages", "target", "logs"),
    )
    (project_dir / "profiles.yml").write_text(PROFILES_YML.format(database=database))
    subprocess.run(
        ["dbt", "build", "--target", "prod", "--target-path", str(state_dir), "--profiles-dir", str(project_dir)],
        check=True,
        cwd=project_dir,
    )
    customers_sql = project_dir / "models" / "customers.sql"
    customers_sql.write_text(customers_sql.read_text() + "\nwhere customer_id <= 10\n")

    monkeypatch.setenv("DBT_ROOT_PATH", str(tmp_path))
    monkeypatch.setenv("PROD_STATE_PATH", str(state_dir))
    dag_bag = test_utils.make_dag_bag(EXAMPLE_DAGS_DIR / "example_state_selection.py", include_examples=False)
    assert not dag_bag.import_errors
    dag = dag_bag.dags["example_state_selection"]
    assert set(dag.task_ids) == {"customers.run", "customers.test"}

    test_utils.run_dag(dag)

    with duckdb.connect(str(database)) as connection:
        dev_relations = connection.execute(
            "select table_name from information_schema.tables where table_schema = 'dev'"
        ).fetchall()
        assert dev_relations == [("customers",)]
        assert connection.execute("select count(*) from dev.customers").fetchone() == (10,)
