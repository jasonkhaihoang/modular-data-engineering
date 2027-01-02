"""TC-83: streaming service health/heartbeat status artifacts."""

from __future__ import annotations

import json
import threading
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

from data_platform.streaming import cli
from data_platform.streaming.cli import build_parser
from data_platform.streaming.health import (
    Heartbeat,
    health_dir,
    read_status,
    status_is_fresh,
    status_path,
    write_status,
)
from data_platform.streaming.health_cli import main as health_main

REPO = Path(__file__).resolve().parents[2]


@pytest.mark.tc("TC-83")
def test_write_and_read_status(tmp_path):
    path = write_status(
        "shipping_stream_ingest",
        domain="shipping",
        mode="ingest",
        queries=["shipping.vessels"],
        root=tmp_path,
    )
    assert path == status_path("shipping_stream_ingest", tmp_path)
    payload = read_status("shipping_stream_ingest", tmp_path)
    assert payload["job"] == "shipping_stream_ingest"
    assert payload["domain"] == "shipping"
    assert payload["mode"] == "ingest"
    assert payload["queries"] == ["shipping.vessels"]
    assert payload["status"] == "running"
    assert payload["heartbeat_at"]


@pytest.mark.tc("TC-83")
def test_heartbeat_updates_independently(tmp_path):
    heartbeat = Heartbeat(
        "finance_stream_transform",
        domain="finance",
        mode="transform",
        interval=0.01,
        root=tmp_path,
    ).start()
    first = read_status("finance_stream_transform", tmp_path)
    heartbeat.update(checkpoint_lag=3, active_queries=2)
    heartbeat.stop(status="stopped")
    final = read_status("finance_stream_transform", tmp_path)
    assert first["status"] == "starting"
    assert final["status"] == "stopped"
    assert final["checkpoint_lag"] == 3
    assert final["active_queries"] == 2
    assert final["heartbeat_at"] >= first["heartbeat_at"]


@pytest.mark.tc("TC-103")
def test_blocked_status_keeps_its_error_while_the_heartbeat_continues(tmp_path, monkeypatch):
    monkeypatch.setenv("STREAMING_HEALTH_DIR", str(tmp_path))
    job = "shipping_stream_ingest"
    heartbeat = Heartbeat(job, domain="shipping", mode="ingest", interval=0.01, root=tmp_path)
    heartbeat.start()
    try:
        assert health_main(["--job", job]) == 1  # not healthy until the checks pass
        heartbeat.update(status="running", queries=["q"])
        assert health_main(["--job", job]) == 0
        heartbeat.update(status="blocked", error="KeyError: teu", queries=[])
        first = read_status(job, tmp_path)
        while read_status(job, tmp_path)["heartbeat_at"] == first["heartbeat_at"]:
            threading.Event().wait(0.01)
        later = read_status(job, tmp_path)
        assert (later["status"], later["error"]) == ("blocked", "KeyError: teu")
        assert health_main(["--job", job]) == 1
    finally:
        heartbeat.stop()


@pytest.mark.tc("TC-83", "TC-94")
def test_health_dir_follows_lake_root_and_freshness(tmp_path, monkeypatch):
    monkeypatch.delenv("STREAMING_HEALTH_DIR", raising=False)
    monkeypatch.setenv("LAKE_ROOT", "s3a://silo-bucket/lake")
    assert health_dir() == "s3a://silo-bucket/lake/_ops/streaming"
    assert status_path("shipping_stream_ingest") == (
        "s3a://silo-bucket/lake/_ops/streaming/shipping_stream_ingest.json"
    )
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    assert health_dir() == tmp_path / "lake" / "_ops" / "streaming"
    monkeypatch.setenv("STREAMING_HEALTH_DIR", "s3a://lake/ops/streaming")
    assert health_dir() == "s3a://lake/ops/streaming"

    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    fresh = {"status": "running", "heartbeat_at": "2026-01-01T00:00:00+00:00"}
    stale = {"status": "running", "heartbeat_at": "2025-12-31T23:57:00+00:00"}
    stopped = {"status": "stopped", "heartbeat_at": "2026-01-01T00:00:00+00:00"}
    assert status_is_fresh(fresh, 120, now=now)
    assert not status_is_fresh(stale, 120, now=now)
    assert not status_is_fresh(stopped, 120, now=now)
    assert not status_is_fresh(None, 120, now=now)


@pytest.mark.tc("TC-83")
def test_health_cli_checks_local_status(tmp_path, monkeypatch):
    monkeypatch.setenv("STREAMING_HEALTH_DIR", str(tmp_path))
    write_status("shipping_stream_ingest", status="running", root=tmp_path)
    assert health_main(["--job", "shipping_stream_ingest", "--max-age", "120"]) == 0
    write_status("shipping_stream_ingest", status="stopped", root=tmp_path)
    assert health_main(["--job", "shipping_stream_ingest", "--max-age", "120"]) == 1
    assert health_main(["--job", "missing", "--max-age", "120"]) == 1


@pytest.mark.tc("TC-94")
def test_remote_health_status_requires_injected_object_store():
    with pytest.raises(ValueError, match="object store"):
        write_status("shipping_stream_ingest", root="s3a://lake/_ops/streaming")
    with pytest.raises(ValueError, match="object store"):
        read_status("shipping_stream_ingest", root="s3a://lake/_ops/streaming")


@pytest.mark.tc("TC-83")
def test_streaming_service_commands_and_compose_topology():
    parser = build_parser()
    ingest = parser.parse_args(["ingest", "--domain", "shipping"])
    transform = parser.parse_args(["transform", "--domain", "finance"])
    assert ingest.func.__name__ == "run_ingest_service"
    assert transform.func.__name__ == "run_transform_service"

    compose = (REPO / "docker-compose.yml").read_text()
    for service in (
        "shipping_stream_ingest",
        "finance_stream_ingest",
        "shipping_stream_transform",
        "finance_stream_transform",
    ):
        assert f"  {service}:" in compose
        assert f"hostname: {service}" in compose
        # Spark rejects host names with underscores, so the driver needs its own.
        environment = yaml.safe_load(compose)["services"][service]["environment"]
        assert environment["SPARK_LOCAL_HOSTNAME"] == "localhost"
    assert compose.count('profiles: ["streaming"]') >= 4
    assert compose.count("restart: unless-stopped") >= 4
    assert "replicas:" not in compose
    makefile = (REPO / "Makefile").read_text()
    assert "stream-restart" in makefile
    assert "streaming-jobs-up" in makefile


class _RecordingStore:
    """ObjectStore seam fake: records statuses, with optional failure or blocking."""

    def __init__(self, *, fail_on: int | None = None, block: bool = False):
        self.statuses: list[str] = []
        self.calls = 0
        self.fail_on = fail_on
        self.block = block
        self.in_flight = threading.Event()
        self.release = threading.Event()
        self.recovered = threading.Event()

    def put_text(self, uri: str, text: str, *, content_type: str = "application/json") -> None:
        self.calls += 1
        if self.calls == self.fail_on:
            raise ConnectionError("transient")
        if self.block and threading.current_thread().name.startswith("heartbeat-"):
            self.in_flight.set()
            assert self.release.wait(5)
        self.statuses.append(json.loads(text)["status"])
        if self.fail_on and self.calls > self.fail_on:
            self.recovered.set()


def _remote_heartbeat(store) -> Heartbeat:
    return Heartbeat(
        "shipping_stream_ingest",
        domain="shipping",
        mode="ingest",
        interval=0.01,
        root="s3a://lake/_ops/streaming",
        store=store,
    )


@pytest.mark.tc("TC-94")
@pytest.mark.parametrize("fail_on", [1, 2])
def test_heartbeat_survives_failed_status_write(fail_on):
    store = _RecordingStore(fail_on=fail_on)
    heartbeat = _remote_heartbeat(store).start()
    try:
        assert store.recovered.wait(5)
    finally:
        heartbeat.stop(status="stopped")
    assert store.statuses[-1] == "stopped"


@pytest.mark.tc("TC-94")
def test_late_heartbeat_cannot_replace_final_status():
    store = _RecordingStore(block=True)
    heartbeat = _remote_heartbeat(store).start()
    assert store.in_flight.wait(5)
    stopper = threading.Thread(target=heartbeat.stop, kwargs={"status": "failed"})
    stopper.start()
    store.release.set()
    stopper.join(5)
    assert not stopper.is_alive()
    assert store.statuses[-1] == "failed"
    assert store.statuses.count("failed") == 1


@pytest.mark.tc("TC-94")
@pytest.mark.parametrize("command", ["rt", "transform"])
def test_object_store_follows_checkpoint_location(command, monkeypatch, tmp_path):
    class Reached(Exception):
        pass

    seen = []

    def record(directory):
        seen.append(directory)
        raise Reached

    heartbeat = Namespace(job=command, stop=lambda **_fields: None)
    monkeypatch.setattr(cli, "_object_store_for", record)
    monkeypatch.setattr(cli, "get_spark", lambda *a, **k: Namespace(stop=lambda: None))
    monkeypatch.setattr(cli.health, "Heartbeat", lambda *a, **k: Namespace(start=lambda: heartbeat))
    monkeypatch.setattr(cli.health, "health_dir", lambda: seen.append("health") or tmp_path)
    flag = "--checkpoint" if command == "rt" else "--checkpoint-root"
    argv = [command, "--domain", "shipping", "--lake-root", str(tmp_path), flag, "s3a://lake/cp"]
    if command == "rt":
        argv += ["--product", "gold_port_performance_rt"]
    else:
        monkeypatch.setattr(
            cli,
            "_object_store_for",
            lambda directory: record(directory) if directory != tmp_path else None,
        )
    args = build_parser().parse_args(argv)
    with pytest.raises(Reached):
        args.func(args)
    assert seen[-1] == "s3a://lake/cp"
