"""dbt batch engine shell: Spark Thrift Server lifecycle + dbt CLI invocation.

The local pipeline, Airflow DAG and tests all trigger dbt through this module.
It starts a local Spark Thrift Server on demand (or reuses one already listening
on DBT_THRIFT_HOST:DBT_THRIFT_PORT, e.g. the Compose `spark-thriftserver`).
"""

from __future__ import annotations

import argparse
import atexit
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path

from data_platform.io import storage

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_ROOT = REPO_ROOT / "dbt"
THRIFT_HOST = os.environ.get("DBT_THRIFT_HOST", "localhost")
THRIFT_PORT = int(os.environ.get("DBT_THRIFT_PORT", "10000"))

_local_proc: subprocess.Popen | None = None
_local_base: Path | None = None
_log_handle = None
_prepared_lakes: set[str] = set()
_active_lake: str | None = None
_active_catalog: str | None = None


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


def thrift_is_up() -> bool:
    return _port_open(THRIFT_HOST, THRIFT_PORT)


def _tail(path: Path, lines: int = 40) -> str:
    try:
        return "\n".join(path.read_text(errors="replace").splitlines()[-lines:])
    except OSError:
        return ""


def thrift_endpoint(project: str, env: Mapping[str, str]) -> tuple[str, int]:
    """Thrift Server for a dbt project: `DBT_THRIFT_HOST_<PROJECT>`/`_PORT_<PROJECT>`, then shared."""
    suffix = project.upper().replace("-", "_")
    host = env.get(f"DBT_THRIFT_HOST_{suffix}") or env.get("DBT_THRIFT_HOST") or "localhost"
    port = env.get(f"DBT_THRIFT_PORT_{suffix}") or env.get("DBT_THRIFT_PORT") or "10000"
    return host, int(port)


def _use_thrift_endpoint(project: str) -> None:
    global THRIFT_HOST, THRIFT_PORT
    endpoint = thrift_endpoint(project, os.environ)
    if endpoint != (THRIFT_HOST, THRIFT_PORT):
        if _local_proc is not None:
            stop_thrift_server()
        THRIFT_HOST, THRIFT_PORT = endpoint


def _current_catalog() -> str:
    from pyhive import hive

    connection = hive.connect(host=THRIFT_HOST, port=THRIFT_PORT, username="dbt", auth="NONE")
    try:
        cursor = connection.cursor()
        cursor.execute("SELECT current_catalog()")
        return str(cursor.fetchone()[0])
    finally:
        connection.close()


def _assert_catalog(expected: str) -> None:
    """Refuse to run dbt on a server bound to no catalog or another domain's catalog."""
    actual = _current_catalog()
    if actual != expected:
        raise RuntimeError(
            f"Spark Thrift Server {THRIFT_HOST}:{THRIFT_PORT} uses catalog {actual!r}, "
            f"but this dbt project needs {expected!r}"
        )


def ensure_thrift_server(timeout: float = 120.0) -> str:
    """Return 'external' if a server is already up, else start a local one."""
    global _local_proc, _local_base, _log_handle, _active_catalog
    if thrift_is_up():
        return "external"
    if _local_proc is not None and _local_proc.poll() is None:
        return "local"
    base = Path(tempfile.mkdtemp(prefix="m2b_thriftserver_"))
    log_path = base / "thriftserver.log"
    env = os.environ.copy()
    env["THRIFTSERVER_BASE_DIR"] = str(base)
    env["THRIFT_BIND_HOST"] = env.get("THRIFT_BIND_HOST", "localhost")
    env["DBT_THRIFT_PORT"] = str(THRIFT_PORT)
    env["PYTHONPATH"] = os.pathsep.join(
        p for p in (str(REPO_ROOT / "src"), env.get("PYTHONPATH", "")) if p
    )
    log = open(log_path, "w")
    proc = subprocess.Popen(
        [sys.executable, "-m", "data_platform.io.thriftserver"],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    _local_proc, _local_base, _log_handle = proc, base, log
    atexit.register(stop_thrift_server)
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(
                f"Spark Thrift Server exited early ({proc.returncode}):\n{_tail(log_path)}"
            )
        if thrift_is_up():
            _active_catalog = env.get("UC_CATALOG")
            return "local"
        time.sleep(0.5)
    stop_thrift_server()
    raise RuntimeError(f"Spark Thrift Server did not start:\n{_tail(log_path)}")


def stop_thrift_server(timeout: float = 20.0) -> None:
    global _local_proc, _local_base, _log_handle, _active_lake, _active_catalog
    if _local_proc is not None and _local_proc.poll() is None:
        _local_proc.terminate()
        try:
            _local_proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            _local_proc.kill()
            try:
                _local_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
    # The JVM can linger briefly after its Python parent exits; wait until the
    # Thrift port is actually closed so a fresh server can bind immediately.
    deadline = time.time() + timeout
    while time.time() < deadline and _port_open(THRIFT_HOST, THRIFT_PORT):
        time.sleep(0.2)
    if _log_handle is not None:
        _log_handle.close()
    if _local_base is not None:
        shutil.rmtree(_local_base, ignore_errors=True)
    _local_proc = None
    _local_base = None
    _log_handle = None
    _prepared_lakes.clear()
    _active_lake = None
    _active_catalog = None


def _dbt_executable() -> str:
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.exists():
        return str(candidate)
    found = shutil.which("dbt")
    if not found:
        raise RuntimeError("dbt is not installed — install the `dbt` extra (dbt-spark)")
    return found


def project_dir(project: str | Path | None = None) -> Path:
    if project is None:
        raise ValueError("a dbt project is required")
    path = Path(project)
    if not path.is_absolute():
        path = REPO_ROOT / "dbt" / path
    if not (path / "dbt_project.yml").exists():
        raise ValueError(f"unknown dbt project: {project}")
    return path


def _is_temp_lake(root: str | Path) -> bool:
    """Catalog reset is only safe for disposable temp lakes or explicit opt-in."""
    if os.environ.get("DBT_ALLOW_CATALOG_RESET", "").lower() == "true":
        return True
    if storage.is_remote_path(root):
        return False
    temp_root = Path(tempfile.gettempdir()).resolve()
    try:
        return Path(root).resolve().is_relative_to(temp_root)
    except ValueError:
        return False


def _lake_root(value: str | Path | None) -> str | Path:
    raw = value or os.environ.get("LAKE_ROOT") or REPO_ROOT / "data" / "lake"
    if storage.is_remote_path(raw):
        return str(raw).rstrip("/")
    return Path(raw).resolve()


def run_dbt(
    command: str = "build",
    select: str | None = None,
    full_refresh: bool = False,
    lake_root: str | Path | None = None,
    extra_args: list[str] | None = None,
    project: str | Path | None = None,
) -> subprocess.CompletedProcess:
    global _active_lake, _active_catalog
    project_path = project_dir(project)
    _use_thrift_endpoint(project_path.name)
    project_catalog = None
    if os.environ.get("UNITY_CATALOG_URL"):
        project_catalog = f"{project_path.name}_{os.environ.get('ENV', 'dev')}"
        if _active_catalog and _active_catalog != project_catalog:
            stop_thrift_server()
        os.environ["UC_CATALOG"] = project_catalog
    ensure_thrift_server()
    if project_catalog:
        _assert_catalog(project_catalog)
    root = _lake_root(lake_root)
    reset_catalog = str(root) not in _prepared_lakes or _active_lake != str(root)
    work = Path(tempfile.mkdtemp(prefix="dbt_run_"))
    env = os.environ.copy()
    env.update(
        {
            "LAKE_ROOT": str(root),
            "DBT_THRIFT_HOST": THRIFT_HOST,
            "DBT_THRIFT_PORT": str(THRIFT_PORT),
            "DBT_PROFILES_DIR": str(project_path),
            "DBT_LOG_PATH": str(work / "logs"),
            "DBT_TARGET_PATH": str(work / "target"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DBT_RESET_CATALOG": "true"
            if (reset_catalog and _is_temp_lake(root))
            else "false",
            "DBT_CATALOG_MANAGED": "true"
            if (os.environ.get("UNITY_CATALOG_URL") and not _is_temp_lake(root))
            else "false",
        }
    )
    args = [
        _dbt_executable(),
        command,
        "--project-dir",
        str(project_path),
        "--profiles-dir",
        str(project_path),
        "--target",
        "dev",
        "--no-use-colors",
    ]
    if select:
        args += ["--select", select]
    if full_refresh:
        args.append("--full-refresh")
    if extra_args:
        args += list(extra_args)
    proc = subprocess.run(
        args,
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    if proc.returncode != 0:
        _prepared_lakes.discard(str(root))
        _active_lake = None
        output = (proc.stdout + "\n" + proc.stderr).strip()
        error_lines = [
            line
            for line in output.splitlines()
            if any(
                marker in line
                for marker in (
                    "ERROR",
                    "Error",
                    "Exception",
                    "Caused by",
                    "unsupported",
                    "Unsupported",
                    "not supported",
                    "must",
                    "Invalid",
                    "invalid",
                )
            )
        ]
        shutil.rmtree(work, ignore_errors=True)
        raise RuntimeError(
            f"dbt {command} failed ({proc.returncode}):\n"
            f"{output[:2500]}\n...\n"
            + "\n".join(error_lines[:80])
            + f"\n...\n{output[-4000:]}"
        )
    if command in ("run", "build"):
        _prepared_lakes.add(str(root))
        _active_lake = str(root)
    shutil.rmtree(work, ignore_errors=True)
    return proc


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


def _select_for(layers: list[str], select: str | None) -> str:
    if select:
        return select
    # dbt uses spaces for union and commas for intersection.
    return " ".join(f"tag:{layer}" for layer in (layers or ["silver", "gold"]))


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
        select=_select_for(args.layer, args.select),
        full_refresh=args.full_refresh,
        lake_root=args.lake_root,
        project=args.project,
    )
    if proc.stdout:
        print(proc.stdout)


if __name__ == "__main__":
    main()
