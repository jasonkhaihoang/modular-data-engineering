"""dbt batch engine shell: run a dbt command on a Spark Thrift Server for one lake.

The local pipeline, Airflow DAG and tests all trigger dbt through this module.
Decisions live in `data_platform.dbt_plan`; the server (a local one, or one
already listening, e.g. the Compose `spark-thriftserver`) is managed by
`data_platform.io.thrift_process`.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Protocol

from data_platform.dbt_plan import (
    failure_report,
    is_disposable_lake,
    plan_dbt_run,
    project_catalog,
    select_for,
    thrift_endpoint,
)
from data_platform.io import storage
from data_platform.io.thrift_process import ThriftServerProcess

REPO_ROOT = Path(__file__).resolve().parents[2]


class ThriftServer(Protocol):
    """Server capability a runner needs."""

    def ensure(
        self, endpoint: tuple[str, int], catalog: str | None, env: Mapping[str, str]
    ) -> None: ...
    def stop(self) -> None: ...


def _dbt_executable() -> str:
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.exists():
        return str(candidate)
    found = shutil.which("dbt")
    if not found:
        raise RuntimeError("dbt is not installed — install the `dbt` extra (dbt-spark)")
    return found


def _execute_dbt(args: tuple[str, ...], env: Mapping[str, str]) -> subprocess.CompletedProcess:
    work = Path(tempfile.mkdtemp(prefix="dbt_run_"))
    try:
        return subprocess.run(
            [_dbt_executable(), *args],
            cwd=str(REPO_ROOT),
            env={
                **env,
                "DBT_LOG_PATH": str(work / "logs"),
                "DBT_TARGET_PATH": str(work / "target"),
            },
            capture_output=True,
            text=True,
            timeout=600,
        )
    finally:
        shutil.rmtree(work, ignore_errors=True)


def project_dir(project: str | Path | None = None) -> Path:
    if project is None:
        raise ValueError("a dbt project is required")
    path = Path(project)
    if not path.is_absolute():
        path = REPO_ROOT / "dbt" / path
    if not (path / "dbt_project.yml").exists():
        raise ValueError(f"unknown dbt project: {project}")
    return path


def _lake_root(value: str | Path | None, env: Mapping[str, str]) -> str | Path:
    raw = value or env.get("LAKE_ROOT") or REPO_ROOT / "data" / "lake"
    if storage.is_remote_path(raw):
        return str(raw).rstrip("/")
    return Path(raw).resolve()


class DbtRunner:
    """Run dbt commands against one Thrift Server."""

    def __init__(
        self,
        server: ThriftServer,
        env: Mapping[str, str],
        execute: Callable[
            [tuple[str, ...], Mapping[str, str]], subprocess.CompletedProcess
        ] = _execute_dbt,
    ) -> None:
        self._server = server
        self._env = env
        self._execute = execute

    def run(
        self,
        command: str = "build",
        select: str | None = None,
        full_refresh: bool = False,
        lake_root: str | Path | None = None,
        extra_args: list[str] | None = None,
        project: str | Path | None = None,
    ) -> subprocess.CompletedProcess:
        env = dict(self._env)
        path = project_dir(project)
        endpoint = thrift_endpoint(path.name, env)
        catalog = project_catalog(path.name, env)
        root = _lake_root(lake_root, env)
        self._server.ensure(endpoint, catalog, env)
        plan = plan_dbt_run(
            command,
            project_path=path,
            lake_root=root,
            disposable=is_disposable_lake(root, Path(tempfile.gettempdir()), env),
            endpoint=endpoint,
            catalog=catalog,
            env=env,
            select=select,
            full_refresh=full_refresh,
            extra_args=extra_args or (),
        )
        proc = self._execute(plan.args, plan.env)
        if proc.returncode != 0:
            output = (proc.stdout + "\n" + proc.stderr).strip()
            raise RuntimeError(failure_report(command, proc.returncode, output))
        return proc

    def stop(self) -> None:
        self._server.stop()


# Process-wide runner: a local Thrift Server is too slow to start per call, so the
# pipelines, DAG tasks and tests in one process share it.
_runner = DbtRunner(ThriftServerProcess(), os.environ)
run_dbt = _runner.run
stop_thrift_server = _runner.stop


def run_layer(
    layer: str,
    full_refresh: bool = False,
    lake_root: str | Path | None = None,
    project: str | Path | None = None,
) -> subprocess.CompletedProcess:
    """Run + test a dbt layer (silver or gold), including quarantine models."""
    return run_dbt(
        "build",
        select=f"tag:{layer}",
        full_refresh=full_refresh,
        lake_root=lake_root,
        project=project,
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="data_platform.batch")
    parser.add_argument("command", nargs="?", default="build", choices=["build", "run", "test"])
    parser.add_argument("--layer", action="append", choices=["silver", "gold"], default=None)
    parser.add_argument("--select", default=None)
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--lake-root", default=None)
    parser.add_argument("--project", required=True)
    args = parser.parse_args(argv)
    proc = run_dbt(
        args.command,
        select=select_for(args.layer, args.select),
        full_refresh=args.full_refresh,
        lake_root=args.lake_root,
        project=args.project,
    )
    if proc.stdout:
        print(proc.stdout)


if __name__ == "__main__":
    main()
