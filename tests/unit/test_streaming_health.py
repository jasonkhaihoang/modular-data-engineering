"""TC-83: streaming service health/heartbeat status artifacts."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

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
    assert first["status"] == "running"
    assert final["status"] == "stopped"
    assert final["checkpoint_lag"] == 3
    assert final["active_queries"] == 2
    assert final["heartbeat_at"] >= first["heartbeat_at"]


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
    assert compose.count('profiles: ["streaming"]') >= 4
    assert compose.count("restart: unless-stopped") >= 4
    assert "replicas:" not in compose
    makefile = (REPO / "Makefile").read_text()
    assert "stream-restart" in makefile
    assert "streaming-jobs-up" in makefile
