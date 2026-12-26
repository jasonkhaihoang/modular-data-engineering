"""Minimal streaming-service health/heartbeat status for M5 operations."""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_HEALTH_DIR = "data/ops/streaming"


def health_dir(root: str | Path | None = None) -> Path:
    return Path(root or os.environ.get("STREAMING_HEALTH_DIR", DEFAULT_HEALTH_DIR))


def status_path(job: str, root: str | Path | None = None) -> Path:
    return health_dir(root) / f"{job}.json"


def _stamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_status(
    job: str,
    *,
    status: str = "running",
    domain: str | None = None,
    mode: str | None = None,
    queries: list[str] | None = None,
    error: str | None = None,
    root: str | Path | None = None,
    **extra,
) -> Path:
    path = status_path(job, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "job": job,
        "status": status,
        "domain": domain,
        "mode": mode,
        "queries": queries or [],
        "heartbeat_at": _stamp(),
        "error": error,
        **extra,
    }
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True))
    os.replace(tmp, path)
    return path


def read_status(job: str, root: str | Path | None = None) -> dict | None:
    path = status_path(job, root)
    if not path.exists():
        return None
    return json.loads(path.read_text())


class Heartbeat:
    """Background heartbeat independent of micro-batch completion."""

    def __init__(
        self,
        job: str,
        *,
        domain: str,
        mode: str,
        interval: float = 15.0,
        root: str | Path | None = None,
    ):
        self.job = job
        self.domain = domain
        self.mode = mode
        self.interval = interval
        self.root = root
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._state: dict = {}
        self._lock = threading.Lock()

    def start(self) -> "Heartbeat":
        self._write(status="running")
        self._thread = threading.Thread(target=self._run, name=f"heartbeat-{self.job}", daemon=True)
        self._thread.start()
        return self

    def update(self, **fields) -> None:
        with self._lock:
            self._state.update(fields)
        self._write(status=self._state.get("status", "running"))

    def stop(self, *, status: str = "stopped", error: str | None = None) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        self._write(status=status, error=error)

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            self._write(status=self._state.get("status", "running"))

    def _write(self, *, status: str, error: str | None = None) -> None:
        with self._lock:
            state = dict(self._state)
        write_status(
            self.job,
            status=status,
            domain=self.domain,
            mode=self.mode,
            error=error,
            root=self.root,
            **state,
        )


def wait_interval(seconds: float = 0.05) -> None:
    time.sleep(seconds)
