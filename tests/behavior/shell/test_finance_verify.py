"""AC-11, TC-53: finance run_verify reports row counts and sanity booleans over gold Delta tables."""
import pytest

from data_platform.io import DeltaStore
from data_platform.io.layout import AddressLayout
from finance.pipeline import GOLD_TABLES, run_verify


@pytest.mark.tc("TC-53")
def test_run_verify_all_ok(spark, finance_pipeline_out, finance_pipeline_lake):
    """TC-53: run_verify reports finance gold counts and all invariants hold."""
    store = DeltaStore(spark, AddressLayout("finance", finance_pipeline_lake))
    result = run_verify(store)
    assert result["lc_exposure_rows"] > 0
    assert result["portfolio_summary_rows"] > 0
    assert result["document_discrepancies_and_causes_rows"] > 0
    assert result["amounts_ok"]
    assert result["utilization_ok"]
    assert result["discrepancy_fields_ok"]
    assert result["discrepancy_rate_ok"]


@pytest.mark.tc("TC-53")
def test_run_verify_flags_empty_gold(spark, finance_pipeline_out, tmp_path):
    """TC-53: run_verify flags zero gold rows."""
    store = DeltaStore(spark, AddressLayout("finance", tmp_path / "empty_lake"))
    for table in GOLD_TABLES:
        store.write(table, finance_pipeline_out[table].limit(0))
    result = run_verify(store)
    assert result["lc_exposure_rows"] == 0
    assert result["portfolio_summary_rows"] == 0
    assert result["document_discrepancies_and_causes_rows"] == 0
