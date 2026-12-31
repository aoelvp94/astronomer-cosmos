from __future__ import annotations

import shlex
from typing import Any
from unittest.mock import MagicMock

import pytest

from cosmos.operators.aws_eks import DbtRunAwsEksOperator
from cosmos.operators.gcp_gke import DbtRunGcpGkeOperator
from cosmos.operators.kubernetes import DbtRunKubernetesOperator
from cosmos.operators.watcher_kubernetes import DbtProducerWatcherKubernetesOperator

base_kwargs: dict[str, Any] = {
    "task_id": "my-task",
    "image": "my_image",
    "project_dir": "/dbt/my project",
    "no_version_check": True,
}

PACKAGES_CHECK = "if [ -s '/dbt/my project/dependencies.yml' ] || [ -s '/dbt/my project/packages.yml' ]; then "


def _script(operator: Any) -> str:
    operator.build_kube_args(context=MagicMock(), cmd_flags=None)
    if operator.cmds == ["/bin/bash", "-c"]:
        return operator.arguments[0]
    assert operator.arguments[:2] == ["/bin/bash", "-c"]
    return operator.arguments[2]


@pytest.mark.parametrize(
    ("operator_class", "extra_kwargs"),
    [
        (DbtRunKubernetesOperator, {}),
        (DbtRunAwsEksOperator, {"cluster_name": "my-cluster"}),
        (DbtRunGcpGkeOperator, {"project_id": "p", "location": "us-central1", "cluster_name": "c"}),
    ],
)
def test_install_deps_is_disabled_by_default(operator_class: Any, extra_kwargs: dict[str, Any]) -> None:
    operator = operator_class(**base_kwargs, **extra_kwargs)
    operator.build_kube_args(context=MagicMock(), cmd_flags=None)
    assert operator.cmds == []
    assert operator.arguments[0] == "dbt"
    assert "deps" not in operator.arguments


def test_install_deps_false_keeps_command() -> None:
    operator = DbtRunKubernetesOperator(**base_kwargs, install_deps=False)
    operator.build_kube_args(context=MagicMock(), cmd_flags=None)
    assert operator.cmds == []
    assert "/bin/bash" not in operator.arguments


def test_install_deps_runs_dbt_deps_before_dbt_command() -> None:
    operator = DbtRunKubernetesOperator(**base_kwargs, install_deps=True)
    script = _script(operator)
    assert operator.cmds == []
    assert script.startswith(PACKAGES_CHECK)
    deps, _, rest = script.partition("; fi && exec ")
    assert "dbt deps --project-dir '/dbt/my project' --no-version-check || exit $?" in deps
    assert shlex.split(rest)[:2] == ["dbt", "run"]
    assert "--select" not in deps


def test_install_deps_with_explicit_dbt_cmds() -> None:
    operator = DbtRunKubernetesOperator(**base_kwargs, install_deps=True, cmds=["dbt"])
    script = _script(operator)
    assert operator.cmds == ["/bin/bash", "-c"]
    rest = script.partition("; fi && exec ")[2]
    assert shlex.split(rest)[:2] == ["dbt", "run"]


def test_install_deps_preserves_custom_cmds() -> None:
    operator = DbtRunKubernetesOperator(**base_kwargs, install_deps=True, cmds=["/custom-entrypoint.sh"])
    script = _script(operator)
    assert operator.cmds == ["/custom-entrypoint.sh"]
    rest = script.partition("; fi && exec ")[2]
    assert shlex.split(rest)[:3] == ["/custom-entrypoint.sh", "dbt", "run"]


def test_install_deps_quotes_paths_and_forwards_profiles_dir() -> None:
    operator = DbtRunKubernetesOperator(
        **{**base_kwargs, "project_dir": "/dbt/it's here"},
        install_deps="True",
        dbt_cmd_flags=["--profiles-dir", "/dbt/profiles dir"],
    )
    script = _script(operator)
    assert "[ -s " + shlex.quote("/dbt/it's here/packages.yml") + " ]" in script
    assert "--profiles-dir '/dbt/profiles dir'" in script.partition("; fi && exec ")[0]


def test_install_deps_templated_false_string() -> None:
    operator = DbtRunKubernetesOperator(**base_kwargs, install_deps="False")
    operator.build_kube_args(context=MagicMock(), cmd_flags=None)
    assert operator.arguments[0] == "dbt"


def test_install_deps_is_templated() -> None:
    assert "install_deps" in DbtRunKubernetesOperator.template_fields
    assert "install_deps" in DbtRunGcpGkeOperator.template_fields


def test_watcher_kubernetes_producer_install_deps() -> None:
    operator = DbtProducerWatcherKubernetesOperator(**base_kwargs, install_deps=True)
    script = _script(operator)
    assert "dbt deps" in script
    assert shlex.split(script.partition("; fi && exec ")[2])[:2] == ["dbt", "build"]
