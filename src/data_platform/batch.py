"""dbt batch engine shell: Spark Thrift Server lifecycle + dbt CLI invocation.

The local pipeline, Airflow DAG and tests all trigger dbt through this module.
It starts a local Spark Thrift Server on demand (or reuses one already listening
on DBT_THRIFT_HOST:DBT_THRIFT_PORT, e.g. the Compose `spark-thriftserver`).
"""

from __future__ import annotations

import atexit
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT = REPO_ROOT / "dbt" / "shipping"
THRIFT_HOST = os.environ.get("DBT_THRIFT_HOST", "localhost")
THRIFT_PORT = int(os.environ.get("DBT_THRIFT_PORT", "10000"))

_local_proc: subprocess.Popen | None = None
_local_base: Path | None = None
_log_handle = None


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


def ensure_thrift_server(timeout: float = 120.0) -> str:
    """Return 'external' if a server is already up, else start a local one."""
    global _local_proc, _local_base, _log_handle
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
            return "local"
        time.sleep(0.5)
    stop_thrift_server()
    raise RuntimeError(f"Spark Thrift Server did not start:\n{_tail(log_path)}")


def stop_thrift_server() -> None:
    global _local_proc, _local_base, _log_handle
    if _local_proc is not None and _local_proc.poll() is None:
        _local_proc.terminate()
        try:
            _local_proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            _local_proc.kill()
    if _log_handle is not None:
        _log_handle.close()
    if _local_base is not None:
        shutil.rmtree(_local_base, ignore_errors=True)
    _local_proc = None
    _local_base = None
    _log_handle = None


def _dbt_executable() -> str:
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.exists():
        return str(candidate)
    found = shutil.which("dbt")
    if not found:
        raise RuntimeError("dbt is not installed — install the `dbt` extra (dbt-spark)")
    return found


def run_dbt(
    command: str = "build",
    select: str | None = None,
    full_refresh: bool = False,
    lake_root: str | Path | None = None,
    extra_args: list[str] | None = None,
) -> subprocess.CompletedProcess:
    ensure_thrift_server()
    root = Path(lake_root or os.environ.get("LAKE_ROOT") or REPO_ROOT / "data" / "lake")
    root = root.resolve()
    work = Path(tempfile.mkdtemp(prefix="dbt_run_"))
    env = os.environ.copy()
    env.update(
        {
            "LAKE_ROOT": str(root),
            "DBT_THRIFT_HOST": THRIFT_HOST,
            "DBT_THRIFT_PORT": str(THRIFT_PORT),
            "DBT_PROFILES_DIR": str(DBT_PROJECT),
            "DBT_LOG_PATH": str(work / "logs"),
            "DBT_TARGET_PATH": str(work / "target"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }
    )
    args = [
        _dbt_executable(),
        command,
        "--project-dir",
        str(DBT_PROJECT),
        "--profiles-dir",
        str(DBT_PROJECT),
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
        output = (proc.stdout + "\n" + proc.stderr).strip()
        shutil.rmtree(work, ignore_errors=True)
        raise RuntimeError(
            f"dbt {command} failed ({proc.returncode}):\n{output[-4000:]}"
        )
    shutil.rmtree(work, ignore_errors=True)
    return proc


def run_layer(
    layer: str,
    full_refresh: bool = False,
    lake_root: str | Path | None = None,
) -> subprocess.CompletedProcess:
    """Run + test a dbt layer (silver or gold), including quarantine models."""
    return run_dbt(
        "build",
        select=f"tag:{layer}",
        full_refresh=full_refresh,
        lake_root=lake_root,
    )
