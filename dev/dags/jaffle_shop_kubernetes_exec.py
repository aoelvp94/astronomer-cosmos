"""
[Jaffle Shop](https://github.com/dbt-labs/jaffle_shop) is a fictional eCommerce store. This dbt project originates from
dbt Labs as an example project with dummy data to demonstrate a working dbt core project.

This DAG runs every dbt node with ExecutionMode.KUBERNETES_EXEC: each task executes its dbt command in an existing,
long-lived Pod. Cosmos does not create, restart or delete the Pod; here it is started by
``scripts/test/kubernetes-setup.sh`` (``scripts/test/dbt-exec-pod.yaml``), the way another team would run it.

The Airflow DAG is built from the dbt manifest.json file, so Airflow does not need dbt installed.

The step-by-step to run this DAG are described in:
https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/container/kubernetes-exec.html
"""

import importlib.util
import os
from pathlib import Path

from pendulum import datetime

from cosmos import DbtDag
from cosmos.config import ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode

DEFAULT_DBT_ROOT_PATH = Path(__file__).resolve().parent / "dbt"

DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
AIRFLOW_DBT_PROJECT_DIR = DBT_ROOT_PATH / "jaffle_shop"

# Paths inside the Pod's dbt-jaffle-shop:1.0.0 image (dev/Dockerfile.postgres_profile_docker_k8s).
POD_DBT_PROJECT_DIR = "/dags/dbt/jaffle_shop"
POD_DBT_PROFILES_YAML_FILEPATH = Path("/root/.dbt/profiles.yml")

# ExecutionMode.KUBERNETES_EXEC needs apache-airflow-providers-cncf-kubernetes 10.22.0 or above. Skip the DAG on older
# providers so the other Kubernetes example DAGs still load.
if importlib.util.find_spec("airflow.providers.cncf.kubernetes.operators.pod_exec") is not None:
    dag = DbtDag(
        dag_id="jaffle_shop_kubernetes_exec",
        start_date=datetime(2022, 11, 27),
        doc_md=__doc__,
        catchup=False,
        # Cosmos-specific parameters:
        project_config=ProjectConfig(
            project_name="jaffle_shop",
            manifest_path=AIRFLOW_DBT_PROJECT_DIR / "target/manifest.json",
        ),
        # Selects the profile and target only: the profiles.yml file lives in the Pod.
        profile_config=ProfileConfig(
            profile_name="default", target_name="dev", profiles_yml_filepath=POD_DBT_PROFILES_YAML_FILEPATH
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.KUBERNETES_EXEC,
            dbt_project_path=POD_DBT_PROJECT_DIR,
        ),
        # The exec target. The connection details come from the Pod's environment (scripts/test/dbt-exec-pod.yaml).
        operator_args={
            "namespace": "default",
            "pod_name": "dbt-jaffle-shop-exec",
            "container_name": "dbt",
            "retries": 0,
        },
    )
