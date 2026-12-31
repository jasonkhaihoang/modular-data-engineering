"""Minimal streaming-service health/heartbeat status for M5 operations."""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from data_platform.io import storage
from data_platform.io.object_store import ObjectStore
from data_platform.io.paths import lake_root_from_env, normalize_root

HEALTH_SUBDIR = ("_ops", "streaming")
logger = logging.getLogger(__name__)


def health_dir(root: str | Path | None = None) -> str | Path:
    if root is not None:
        return normalize_root(root)
    configured = os.environ.get("STREAMING_HEALTH_DIR", "").strip()
    if configured:
        return normalize_root(configured)
    return storage.join_path(lake_root_from_env(), *HEALTH_SUBDIR)


def status_path(job: str, root: str | Path | None = None) -> str | Path:
    return storage.join_path(health_dir(root), f"{job}.json")


def _stamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def _require_store(store: ObjectStore | None) -> ObjectStore:
    if store is None:
        raise ValueError("an object store is required for remote health status paths")
    return store


def write_status(
    job: str,
    *,
    status: str = "running",
    domain: str | None = None,
    mode: str | None = None,
    queries: list[str] | None = None,
    error: str | None = None,
    root: str | Path | None = None,
    store: ObjectStore | None = None,
    **extra,
) -> str | Path:
    path = status_path(job, root)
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
    text = json.dumps(payload, indent=2, sort_keys=True)
    if storage.is_remote_path(path):
        _require_store(store).put_text(str(path), text)
        return path
    local = Path(path)
    local.parent.mkdir(parents=True, exist_ok=True)
    tmp = local.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(text)
    os.replace(tmp, local)
    return local


def read_status(
    job: str,
    root: str | Path | None = None,
    *,
    store: ObjectStore | None = None,
) -> dict | None:
    path = status_path(job, root)
    if storage.is_remote_path(path):
        text = _require_store(store).get_text(str(path))
        return json.loads(text) if text is not None else None
    local = Path(path)
    if not local.exists():
        return None
    return json.loads(local.read_text())


def list_statuses(
    root: str | Path | None = None,
    *,
    store: ObjectStore | None = None,
) -> dict[str, dict]:
    directory = health_dir(root)
    if storage.is_remote_path(directory):
        texts = _require_store(store).list_texts(str(directory))
    else:
        texts = {
            path.name: path.read_text()
            for path in sorted(Path(directory).glob("*.json"))
        }
    return {name.removesuffix(".json"): json.loads(text) for name, text in texts.items()}


def status_is_fresh(
    payload: dict | None, max_age_seconds: float, *, now: datetime | None = None
) -> bool:
    if not payload or payload.get("status") != "running":
        return False
    stamp = payload.get("heartbeat_at")
    if not stamp:
        return False
    try:
        beat = datetime.fromisoformat(str(stamp))
    except ValueError:
        return False
    if beat.tzinfo is None:
        beat = beat.replace(tzinfo=timezone.utc)
    reference = now or datetime.now(timezone.utc)
    return (reference - beat).total_seconds() <= max_age_seconds


class Heartbeat:
    """Background heartbeat independent of micro-batch completion.

    Status writes are best effort: a failed write is logged and retried on the
    next interval, and never stops the stream or hides its error. Writes are
    serialized so a late heartbeat cannot replace the final status.
    """

    def __init__(
        self,
        job: str,
        *,
        domain: str,
        mode: str,
        interval: float = 15.0,
        root: str | Path | None = None,
        store: ObjectStore | None = None,
    ):
        self.job = job
        self.domain = domain
        self.mode = mode
        self.interval = interval
        self.root = root
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._state: dict = {"mode": mode}
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._store = store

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
        self._write(status=status, error=error, final=True)
        if self._thread is not None:
            self._thread.join(timeout=2)

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            self._write(status=self._state.get("status", "running"))

    def _write(self, *, status: str, error: str | None = None, final: bool = False) -> None:
        with self._write_lock:
            if self._stop.is_set() and not final:
                return
            with self._lock:
                state = dict(self._state)
            try:
                write_status(
                    self.job,
                    status=status,
                    domain=self.domain,
                    error=error,
                    root=self.root,
                    store=self._store,
                    **state,
                )
            except Exception:
                logger.warning("could not write health status for %s", self.job, exc_info=True)


def wait_interval(seconds: float = 0.05) -> None:
    time.sleep(seconds)
