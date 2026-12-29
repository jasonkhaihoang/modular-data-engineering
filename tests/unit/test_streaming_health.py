"""TC-83: streaming service health/heartbeat status artifacts."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_platform.streaming.cli import build_parser
from data_platform.streaming.health import Heartbeat, read_status, status_path, write_status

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
