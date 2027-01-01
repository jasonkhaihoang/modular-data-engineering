"""TC-99: dbt run planning and execution, without Spark or dbt."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from data_platform.batch import DbtRunner
from data_platform.dbt_plan import plan_dbt_run, project_catalog

pytestmark = pytest.mark.tc("TC-99")


def _plan(command="run", *, lake="/tmp/a", disposable=True, **kwargs):
    defaults = {
        "project_path": Path("/repo/dbt/finance"),
        "endpoint": ("localhost", 10000),
        "catalog": None,
        "env": {"PATH": "/bin"},
    }
    return plan_dbt_run(
        command, lake_root=lake, disposable=disposable, **{**defaults, **kwargs}
    )


@pytest.mark.parametrize("command", ["run", "build", "test"])
def test_plan_rebinds_every_command_on_disposable_lakes_only(command):
    assert _plan(command).env["DBT_RESET_CATALOG"] == "true"
    assert _plan(command, disposable=False).env["DBT_RESET_CATALOG"] == "false"


def test_plan_binds_unity_catalog_without_touching_the_callers_env():
    env = {"UNITY_CATALOG_URL": "http://uc", "ENV": "prod"}
    catalog = project_catalog("finance", env)
    plan = _plan(lake="s3a://lake", disposable=False, catalog=catalog, env=env)
    assert plan.env["UC_CATALOG"] == "finance_prod"
    assert plan.env["DBT_CATALOG_MANAGED"] == "true"
    assert env == {"UNITY_CATALOG_URL": "http://uc", "ENV": "prod"}
    assert project_catalog("finance", {}) is None


class FakeServer:
    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def ensure(self, endpoint, catalog, env) -> None:
        self.calls.append((endpoint, catalog))

    def stop(self) -> None:
        pass


def test_runner_targets_the_projects_server_and_reports_failures(tmp_path):
    env = {"UNITY_CATALOG_URL": "http://uc", "DBT_THRIFT_HOST_FINANCE": "finance-thrift"}
    server, seen = FakeServer(), []

    def execute(args, run_env):
        seen.append((args[0], run_env["LAKE_ROOT"], run_env["DBT_THRIFT_HOST"]))
        return subprocess.CompletedProcess(args, 1, "", "Database Error: boom")

    runner = DbtRunner(server, env, execute)
    with pytest.raises(RuntimeError, match=r"dbt test failed \(1\)[\s\S]*boom"):
        runner.run("test", lake_root=tmp_path, project="finance")
    assert server.calls == [(("finance-thrift", 10000), "finance_dev")]
    assert seen == [("test", str(tmp_path.resolve()), "finance-thrift")]
