"""AC-11, TC-24, TC-25: run_verify reports row counts and sanity booleans over gold Delta tables."""
import pytest

from data_platform.io import DeltaStore
from shipping.pipeline import GOLD_TABLES, run_verify


@pytest.mark.tc("TC-24")
def test_run_verify_all_ok(spark, pipeline_out, shipping_pipeline_lake):
    store = DeltaStore(spark, domain="shipping", lake_root=shipping_pipeline_lake)
    result = run_verify(store)
    assert result["port_performance_rows"] > 0
    assert result["voyage_economics_rows"] > 0
    assert result["container_journeys_rows"] > 0
    assert result["dwell_ok"] and result["on_time_ok"]
    assert result["teu_ok"] and result["journeys_ok"]


@pytest.mark.tc("TC-25")
def test_run_verify_flags_empty_gold(spark, pipeline_out, tmp_path):
    store = DeltaStore(spark, domain="shipping", lake_root=tmp_path / "empty_lake")
    for table in GOLD_TABLES:
        store.write(table, pipeline_out[table].limit(0))
    result = run_verify(store)
    assert result["port_performance_rows"] == 0
    assert result["voyage_economics_rows"] == 0
    assert result["container_journeys_rows"] == 0
