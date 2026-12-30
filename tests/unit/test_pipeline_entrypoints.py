"""Entrypoint exit-code mapping, shared pipeline order, and shared failure checks."""

from __future__ import annotations

from pathlib import Path

import finance.pipeline as finance_pipeline
import pytest
import shipping.pipeline as shipping_pipeline

from data_platform.pipeline import run_batch_pipeline
from data_platform.verify import failed_checks
from finance.pipeline import main as finance_main
from shipping.pipeline import main as shipping_main

REPO = Path(__file__).resolve().parents[2]


def test_failed_checks_uses_false_and_empty_row_counts():
    summary = {
        "gold_rows": 0,
        "dwell_ok": False,
        "teu_ok": True,
        "note": "not a check",
    }
    assert failed_checks(summary) == ["gold_rows", "dwell_ok"]


def test_shared_pipeline_runs_steps_in_order():
    events: list[str] = []

    class FakeStore:
        def register(self, table: str) -> None:
            events.append(f"register:{table}")

    store = FakeStore()
    result = run_batch_pipeline(
        store,
        ingest=lambda s: events.append("ingest"),
        run_silver=lambda: events.append("silver"),
        register_silver=lambda s: s.register("silver_events"),
        run_gold=lambda s: events.append("gold"),
        run_verify=lambda s: {"gold_rows": 1},
    )
    assert events == ["ingest", "silver", "register:silver_events", "gold"]
    assert result == {"gold_rows": 1}


@pytest.mark.parametrize("entrypoint", [shipping_main, finance_main])
def test_cli_entrypoint_maps_failed_verify_to_exit_code(entrypoint):
    assert entrypoint(["--demo"], pipeline_runner=lambda args: {"gold_rows": 0}) == 1
    assert entrypoint(
        ["--demo"], pipeline_runner=lambda args: {"gold_rows": 1, "dwell_ok": True}
    ) == 0


@pytest.mark.parametrize("module", [shipping_pipeline, finance_pipeline])
@pytest.mark.parametrize(
    ("summary", "expected"),
    [
        ({"gold_rows": 0, "dwell_ok": False}, 1),
        ({"gold_rows": 1, "dwell_ok": True}, 0),
    ],
)
def test_run_test_cli_result_maps_to_exit_code(
    module, summary, expected, monkeypatch, capsys
):
    monkeypatch.delenv("UNITY_CATALOG_URL", raising=False)
    called = []

    def fake_test_cli(seed, scale, catalog_url, env):
        called.append((seed, scale, catalog_url, env))
        return summary

    monkeypatch.setattr(module, "run_test_cli", fake_test_cli)

    assert (
        module.main(["--demo", "--seed", "11", "--scale", "small", "--env", "test"])
        == expected
    )
    assert called == [(11, "small", None, "test")]
    captured = capsys.readouterr()
    if expected == 1:
        assert "verify failed" in captured.err
    else:
        assert captured.err == ""


def test_transform_dags_use_shared_failed_checks():
    for name in ("shipping_batch_transform.py", "finance_batch_transform.py"):
        source = (REPO / "dags" / name).read_text()
        assert "failed_checks" in source
        assert 'endswith("_rows")' not in source
