"""TC-103: a streaming service started with a configuration mistake blocks; it does not restart."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from data_platform.streaming import cli, jobs
from data_platform.streaming.health import read_status

pytestmark = pytest.mark.tc("TC-103")
REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def service(tmp_path, monkeypatch):
    """Run a service command with Spark and the wait for an operator replaced."""
    monkeypatch.setenv("STREAMING_HEALTH_DIR", str(tmp_path / "health"))
    seen = SimpleNamespace(waited=False, spark_stopped=False, lake=tmp_path / "lake")
    fake_spark = SimpleNamespace(
        stop=lambda: setattr(seen, "spark_stopped", True),
        streams=SimpleNamespace(awaitAnyTermination=lambda: None),
    )
    monkeypatch.setattr(cli, "get_spark", lambda *a, **k: fake_spark)
    monkeypatch.setattr(cli, "wait_until_stopped", lambda: setattr(seen, "waited", True))

    def run(*argv: str) -> dict:
        args = cli.build_parser().parse_args([*argv, "--lake-root", str(seen.lake)])
        return args.func(args)

    seen.run = run
    return seen


def _missing_contract(name):
    raise FileNotFoundError(f"{name}.yaml")


def test_missing_contract_blocks_ingest(service, tmp_path, monkeypatch):
    monkeypatch.setattr("shipping.contracts.check.load_contract", _missing_contract)
    service.run("ingest", "--domain", "shipping")
    status = read_status("shipping_stream_ingest", tmp_path / "health")
    assert service.waited
    assert status["status"] == "blocked"
    assert "FileNotFoundError" in status["error"]
    assert not service.lake.exists()


def test_failing_gate_blocks_ingest_before_any_stream_starts(service, tmp_path, monkeypatch):
    def fail(*_args, **_kwargs):
        raise jobs.ConfigurationError("contract gate for vessels: KeyError: port")

    monkeypatch.setattr(jobs, "check_gates", fail)
    monkeypatch.setattr(jobs, "start_ingest", lambda *a, **k: pytest.fail("a stream started"))
    service.run("ingest", "--domain", "shipping")
    status = read_status("shipping_stream_ingest", tmp_path / "health")
    assert (service.waited, service.spark_stopped, status["status"]) == (True, True, "blocked")


def test_gate_failure_in_a_running_stream_blocks_ingest(service, tmp_path, monkeypatch):
    def start(*_args, mistakes, **_kwargs):
        mistakes.append(jobs.ConfigurationError("contract gate for voyages: KeyError: port"))
        return [SimpleNamespace(name="voyages", isActive=False, exception=lambda: "text only")]

    monkeypatch.setattr(jobs, "check_gates", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(jobs, "start_ingest", start)
    service.run("ingest", "--domain", "shipping")
    status = read_status("shipping_stream_ingest", tmp_path / "health")
    assert (service.waited, service.spark_stopped, status["status"]) == (True, True, "blocked")
    assert "voyages: KeyError: port" in status["error"]


def test_invalid_trigger_blocks_transform(service, tmp_path):
    service.run("transform", "--domain", "finance", "--trigger-minutes", "90")
    status = read_status("finance_stream_transform", tmp_path / "health")
    assert (service.waited, status["status"]) == (True, "blocked")
    assert "trigger minutes 90" in status["error"]


def test_one_off_run_exits_with_the_error(service, tmp_path, monkeypatch):
    monkeypatch.setattr("shipping.contracts.check.load_contract", _missing_contract)
    with pytest.raises(jobs.ConfigurationError):
        service.run("ingest", "--domain", "shipping", "--available-now")
    status = read_status("shipping_stream_ingest", tmp_path / "health")
    assert (service.waited, status["status"]) == (False, "failed")


def test_outage_exits_so_compose_restarts_the_service(service, tmp_path, monkeypatch):
    def unreachable(*_args, **_kwargs):
        raise ConnectionError("no route")

    monkeypatch.setattr(cli, "get_spark", unreachable)
    with pytest.raises(ConnectionError):
        service.run("ingest", "--domain", "shipping")
    status = read_status("shipping_stream_ingest", tmp_path / "health")
    assert (service.waited, status["status"]) == (False, "failed")


def test_blocked_process_stays_up_and_stops_promptly_on_sigterm(tmp_path):
    health = tmp_path / "health"
    argv = ["transform", "--domain", "finance", "--trigger-minutes", "90"]
    process = subprocess.Popen(
        [sys.executable, "-m", "data_platform.streaming.cli", *argv, "--lake-root", str(tmp_path)],
        env=os.environ | {"PYTHONPATH": str(REPO / "src"), "STREAMING_HEALTH_DIR": str(health)},
    )
    try:
        path = health / "finance_stream_transform.json"
        deadline = time.monotonic() + 60
        while not (path.exists() and json.loads(path.read_text())["status"] == "blocked"):
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.1)
        time.sleep(0.5)
        assert process.poll() is None
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=5) == 0
    finally:
        process.kill()
