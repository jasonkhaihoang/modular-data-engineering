"""TC-85: M5 minimal operations baseline and secret hygiene."""

from __future__ import annotations

from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


@pytest.mark.tc("TC-85")
def test_secret_hygiene_env_example():
    lines = (REPO / ".env.example").read_text().splitlines()
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        assert key.strip(), line
        assert value.strip() == "", f"secret value must not be committed: {key}"


@pytest.mark.tc("TC-85")
def test_ops_runbook_and_restart_targets():
    runbook = (REPO / "docs" / "runbooks" / "m5-operations.md").read_text().lower()
    for term in (
        "retention",
        "vacuum",
        "single active replica",
        "docker compose --profile streaming restart",
        "down -v",
        "checkpoint",
        "pending",
    ):
        assert term in runbook, term
    makefile = (REPO / "Makefile").read_text()
    assert "stream-restart:" in makefile
    assert "stream-status:" in makefile


@pytest.mark.tc("TC-85")
def test_streaming_health_surface_configured():
    compose = (REPO / "docker-compose.yml").read_text()
    assert "STREAMING_HEALTH_DIR" in compose
    assert "shipping_stream_ingest" in compose
    assert "finance_stream_transform" in compose
    assert "prometheus" in compose.lower() or "healthcheck" in compose
    health = (REPO / "src" / "data_platform" / "streaming" / "health.py").read_text()
    assert "heartbeat_at" in health
    assert "STREAMING_HEALTH_DIR" in health
