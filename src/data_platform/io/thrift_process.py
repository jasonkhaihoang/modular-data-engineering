"""Adapter for the Spark Thrift Server dbt connects to: reuse a running one or start a local one."""

from __future__ import annotations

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
from typing import TextIO

from data_platform.io import thriftserver

REPO_ROOT = Path(__file__).resolve().parents[3]


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


def _tail(path: Path, lines: int = 40) -> str:
    try:
        return "\n".join(path.read_text(errors="replace").splitlines()[-lines:])
    except OSError:
        return ""


class ThriftServerProcess:
    """One Thrift Server at a time; only a server started here is ever stopped."""

    def __init__(self) -> None:
        self.endpoint = ("localhost", 10000)
        self._catalog: str | None = None
        self._proc: subprocess.Popen | None = None
        self._base: Path | None = None
        self._log: TextIO | None = None
        atexit.register(self.stop)

    def is_up(self) -> bool:
        return _port_open(*self.endpoint)

    def current_catalog(self) -> str:
        from pyhive import hive

        host, port = self.endpoint
        connection = hive.connect(host=host, port=port, username="dbt", auth="NONE")
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT current_catalog()")
            return str(cursor.fetchone()[0])
        finally:
            connection.close()

    def ensure(
        self,
        endpoint: tuple[str, int],
        catalog: str | None,
        env: Mapping[str, str],
        timeout: float = 120.0,
    ) -> None:
        """Serve `endpoint` bound to `catalog`, or raise if the server there uses another one."""
        if endpoint != self.endpoint or (
            catalog and self._catalog and catalog != self._catalog
        ):
            self.stop()
            self.endpoint = endpoint
        if not self.is_up():
            self._start(catalog, env, timeout)
        if catalog and (actual := self.current_catalog()) != catalog:
            host, port = self.endpoint
            raise RuntimeError(
                f"Spark Thrift Server {host}:{port} uses catalog {actual!r}, "
                f"but this dbt project needs {catalog!r}"
            )

    def _start(self, catalog: str | None, env: Mapping[str, str], timeout: float) -> None:
        self.stop()
        # A first run downloads the Spark jars; keep that out of the startup timeout.
        ivy_dir = env.get("THRIFTSERVER_IVY_DIR") or REPO_ROOT / ".dbt_deps" / "ivy"
        thriftserver.resolve_jars(Path(ivy_dir))
        base = Path(tempfile.mkdtemp(prefix="m2b_thriftserver_"))
        log_path = base / "thriftserver.log"
        server_env = {
            "THRIFT_BIND_HOST": "localhost",
            **env,
            "THRIFTSERVER_BASE_DIR": str(base),
            "DBT_THRIFT_PORT": str(self.endpoint[1]),
            "PYTHONPATH": os.pathsep.join(
                p for p in (str(REPO_ROOT / "src"), env.get("PYTHONPATH", "")) if p
            ),
        }
        if catalog:
            server_env["UC_CATALOG"] = catalog
        self._base = base
        self._log = open(log_path, "w")
        self._proc = subprocess.Popen(
            [sys.executable, "-m", "data_platform.io.thriftserver"],
            cwd=str(REPO_ROOT),
            env=server_env,
            stdout=self._log,
            stderr=subprocess.STDOUT,
        )
        self._catalog = catalog
        deadline = time.time() + timeout
        while time.time() < deadline:
            if (returncode := self._proc.poll()) is not None:
                log = _tail(log_path)
                self.stop()
                raise RuntimeError(f"Spark Thrift Server exited early ({returncode}):\n{log}")
            if self.is_up():
                return
            time.sleep(0.5)
        log = _tail(log_path)
        self.stop()
        raise RuntimeError(f"Spark Thrift Server did not start:\n{log}")

    def stop(self, timeout: float = 20.0) -> None:
        """Stop the local server, if any."""
        if self._proc is not None:
            if self._proc.poll() is None:
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
                    try:
                        self._proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        pass
            # The JVM can linger briefly after its Python parent exits; wait until the
            # Thrift port is actually closed so a fresh server can bind immediately.
            deadline = time.time() + timeout
            while time.time() < deadline and self.is_up():
                time.sleep(0.2)
        if self._log is not None:
            self._log.close()
        if self._base is not None:
            shutil.rmtree(self._base, ignore_errors=True)
        self._proc = self._base = self._log = None
        self._catalog = None
