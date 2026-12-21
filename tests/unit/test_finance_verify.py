"""AC-11, TC-53: finance run_verify reports row counts and sanity booleans."""

from data_platform.io import MemoryStore
from finance.pipeline import run_verify


def test_run_verify_all_ok(spark, finance_fake_world_out):
    """TC-53: run_verify reports finance gold counts and all invariants hold."""
    store = MemoryStore(spark, namespace="test_finance_verify")
    try:
        for name, df in finance_fake_world_out.items():
            if name.startswith("gold_"):
                store.write(name, df)
        result = run_verify(store)
        assert result["lc_exposure_rows"] > 0
        assert result["portfolio_summary_rows"] > 0
        assert result["document_discrepancies_rows"] > 0
        assert result["amounts_ok"]
        assert result["utilization_ok"]
        assert result["discrepancy_rate_ok"]
    finally:
        store.drop_namespace()


def test_run_verify_flags_empty_gold(spark, finance_fake_world_out):
    """TC-53: run_verify flags zero gold rows."""
    store = MemoryStore(spark, namespace="test_finance_verify_empty")
    try:
        for name, df in finance_fake_world_out.items():
            if name.startswith("gold_"):
                store.write(name, df.limit(0))
        result = run_verify(store)
        assert result["lc_exposure_rows"] == 0
        assert result["portfolio_summary_rows"] == 0
        assert result["document_discrepancies_rows"] == 0
    finally:
        store.drop_namespace()
