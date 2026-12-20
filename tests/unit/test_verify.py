"""AC-11, TC-24, TC-25: run_verify reports row counts and sanity booleans over gold tables."""

from shipping_mart.io import MemoryStore
from shipping_mart.pipeline import run_fake, run_verify


def test_run_verify_all_ok(spark):
    out = run_fake(spark, seed=7, scale="tiny")
    store = MemoryStore(spark, namespace="test_verify")
    try:
        for name, df in out.items():
            if name.startswith("gold_"):
                store.write(name, df)
        result = run_verify(store)
        assert result["port_performance_rows"] > 0
        assert result["voyage_economics_rows"] > 0
        assert result["container_journeys_rows"] > 0
        assert result["dwell_ok"] and result["on_time_ok"]
        assert result["teu_ok"] and result["journeys_ok"]
    finally:
        store.drop_namespace()


def test_run_verify_flags_empty_gold(spark):
    store = MemoryStore(spark, namespace="test_verify_empty")
    try:
        out = run_fake(spark, seed=7, scale="tiny")
        for name, df in out.items():
            if name.startswith("gold_"):
                store.write(name, df.limit(0))
        result = run_verify(store)
        assert result["port_performance_rows"] == 0
    finally:
        store.drop_namespace()
