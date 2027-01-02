"""Entrypoint exit-code mapping, shared pipeline order, and shared failure checks."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import finance.__main__ as finance_main
import shipping.__main__ as shipping_main
from data_platform import batch_main
from data_platform.pipeline import run_batch_pipeline
from data_platform.verify import failed_checks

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
@pytest.mark.parametrize(
    ("summary", "expected"),
    [({"gold_rows": 0, "dwell_ok": False}, 1), ({"gold_rows": 1, "dwell_ok": True}, 0)],
)
def test_cli_maps_verify_result_to_exit_code(entrypoint, summary, expected, monkeypatch, capsys):
    monkeypatch.delenv("UNITY_CATALOG_URL", raising=False)
    called = []

    def runner(binding, steps, args):
        called.append((binding, steps, args.demo, args.seed, args.scale, args.catalog_url, args.env))
        return summary

    argv = ["--demo", "--seed", "11", "--scale", "small", "--env", "test"]
    domain = (entrypoint.BINDING, entrypoint.STEPS)
    assert batch_main.main(argv, *domain, runner=runner) == expected
    assert called == [(*domain, True, 11, "small", None, "test")]
    assert ("verify failed" in capsys.readouterr().err) is (expected == 1)


@pytest.mark.parametrize("flag, ingested", [([], ["ingest"]), (["--demo"], ["demo:7:tiny"])])
def test_run_pipeline_wires_the_configured_lake_and_always_cleans_up(
    flag, ingested, monkeypatch, tmp_path
):
    events: list[str] = []
    stores = []
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path))
    monkeypatch.setattr(
        batch_main,
        "get_spark",
        lambda *a, **k: SimpleNamespace(stop=lambda: events.append("spark stopped")),
    )
    monkeypatch.setattr(batch_main.batch, "stop_thrift_server", lambda: events.append("thrift stopped"))
    monkeypatch.setattr(
        batch_main.uc, "ensure_catalog", lambda url, catalog: events.append(f"{url}/{catalog}")
    )

    def fail(store):
        raise RuntimeError("gold failed")

    steps = batch_main.BatchSteps(
        ingest=lambda spark, store: (stores.append(store), events.append("ingest")),
        demo=lambda spark, store, seed, scale: (
            stores.append(store),
            events.append(f"demo:{seed}:{scale}"),
        ),
        run_silver=lambda: None,
        register_silver=lambda store: None,
        run_gold=fail,
        run_verify=lambda store: {},
    )
    argv = [*flag, "--env", "test", "--catalog-url", "http://uc"]
    with pytest.raises(RuntimeError, match="gold failed"):
        batch_main.main(argv, shipping_main.BINDING, steps)
    assert events == ["http://uc/shipping_test", *ingested, "spark stopped", "thrift stopped"]
    assert str(stores[0].path("bronze_cppi")).startswith(str(tmp_path))


@pytest.mark.parametrize("domain", ["shipping", "finance"])
def test_old_pipeline_command_says_where_it_moved(domain):
    """It must not exit 0 without running anything."""
    done = subprocess.run(
        [sys.executable, "-m", f"{domain}.pipeline"],
        env={**os.environ, "PYTHONPATH": str(REPO / "src")},
        capture_output=True,
        text=True,
    )
    assert done.returncode != 0
    assert f"python -m {domain}" in done.stderr


def test_transform_dags_use_shared_failed_checks():
    for name in ("shipping_batch_transform.py", "finance_batch_transform.py"):
        source = (REPO / "dags" / name).read_text()
        assert "failed_checks" in source
        assert 'endswith("_rows")' not in source
