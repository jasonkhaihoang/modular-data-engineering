"""AC-4, AC-5, AC-6, AC-7, AC-9, AC-15, AC-16, AC-17, TC-21, TC-33, TC-34, TC-35, TC-36: full pipeline behavior e2e; wiring, invariants, determinism."""
import pytest

from datetime import datetime, timezone

from data_platform.io import paths
from tests.synthetic import run_synthetic

FIXED_NOW = datetime(2025, 1, 1, tzinfo=timezone.utc)


def _lake_files():
    root = paths.lake_root_from_env()
    if not root.exists():
        return set()
    return {str(p) for p in root.rglob("*") if p.is_file()}


@pytest.mark.tc("TC-21", "TC-33")
def test_pipeline_end_to_end(pipeline_out):
    for name in ("gold_port_performance", "gold_voyage_economics", "gold_container_journeys"):
        assert pipeline_out[name].count() > 0, name


@pytest.mark.tc("TC-33")
def test_pipeline_gold_invariants(pipeline_out):
    perf = pipeline_out["gold_port_performance"]
    assert perf.filter("avg_dwell_hrs < 0").count() == 0
    assert perf.filter("on_time_pct < 0 OR on_time_pct > 100").count() == 0
    assert perf.filter("total_teu <= 0").count() == 0
    journeys = pipeline_out["gold_container_journeys"]
    assert journeys.filter("total_dwell_hrs < 0").count() == 0
    assert journeys.filter("transship_count < 0").count() == 0


def _comparable(df):
    return sorted(
        repr(sorted((k, str(v)) for k, v in r.asDict().items()))
        for r in df.collect()
    )


@pytest.mark.tc("TC-35", "TC-36")
def test_pipeline_deterministic(spark, tmp_path):
    before = _lake_files()
    kwargs = {"seed": 7, "scale": "tiny", "now": FIXED_NOW}
    one = {
        k: _comparable(v)
        for k, v in run_synthetic(spark, "shipping", lake_root=tmp_path / "run1", **kwargs).items()
    }
    two = {
        k: _comparable(v)
        for k, v in run_synthetic(spark, "shipping", lake_root=tmp_path / "run2", **kwargs).items()
    }
    assert one.keys() == two.keys()
    for k in one:
        assert one[k] == two[k], k
    assert _lake_files() == before


@pytest.mark.tc("TC-34")
def test_pipeline_wiring_schemas_line_up(pipeline_out):
    bronze_cols = set(pipeline_out["bronze_vessels"].columns)
    assert {"vessel_id", "imo", "capacity_teu", "_ingest_ts", "_source_file"} <= bronze_cols
    silver_cols = set(pipeline_out["silver_vessels"].columns)
    assert {"vessel_id", "imo", "capacity_teu"} <= silver_cols
    perf_cols = set(pipeline_out["gold_port_performance"].columns)
    assert {"locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"} <= perf_cols
