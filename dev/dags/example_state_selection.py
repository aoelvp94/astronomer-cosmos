"""
An example DAG that runs only the dbt models changed since the last production run, using dbt's state selection.

Before Airflow parses this DAG, ``PROD_STATE_PATH`` must contain the ``manifest.json`` of the production run, for example:

    dbt build --target prod --target-path <PROD_STATE_PATH>
"""

import os
from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, LoadMode, ProfileConfig, ProjectConfig, RenderConfig

DEFAULT_DBT_ROOT_PATH = Path(__file__).parent / "dbt"
DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
DBT_PROJECT_PATH = DBT_ROOT_PATH / "jaffle_shop"
PROD_STATE_PATH = Path(os.getenv("PROD_STATE_PATH", DBT_PROJECT_PATH / "prod_state"))

# [START state_selection_example]
example_state_selection = DbtDag(
    dag_id="example_state_selection",
    project_config=ProjectConfig(DBT_PROJECT_PATH),
    profile_config=ProfileConfig(
        profile_name="default",
        target_name="dev",
        profiles_yml_filepath=DBT_PROJECT_PATH / "profiles.yml",
    ),
    render_config=RenderConfig(
        load_method=LoadMode.DBT_LS,
        select=["state:modified+"],
        state_path=PROD_STATE_PATH,
    ),
    # Read the unchanged parents of the selected models from production, instead of building them.
    operator_args={"dbt_cmd_flags": ["--defer"]},
    schedule=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
)
# [END state_selection_example]
