"""AC-4, AC-15, AC-16, AC-18, AC-19, TC-46, TC-47, TC-48: finance pipeline behavior e2e, invariants, determinism."""

from __future__ import annotations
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


@pytest.mark.tc("TC-46")
def test_pipeline_end_to_end(finance_pipeline_out):
    """TC-46, AC-18: all three finance gold products are non-empty through dbt."""
    for name in (
        "gold_lc_exposure",
        "gold_portfolio_summary",
        "gold_document_discrepancies_and_causes",
    ):
        assert finance_pipeline_out[name].count() > 0, name


def _fact_cohorts(df):
    rows = df.selectExpr(
        "doc_type", "discrepancy_code", "unix_timestamp(presented_date) AS epoch"
    ).collect()
    cohorts = {}
    for r in rows:
        month = datetime.fromtimestamp(int(r["epoch"]), timezone.utc).strftime("%Y-%m")
        stats = cohorts.setdefault((month, r["doc_type"]), [0, 0])
        stats[0] += 1
        if r["discrepancy_code"] != "NONE":
            stats[1] += 1
    return cohorts


@pytest.mark.tc("TC-47")
def test_pipeline_gold_invariants(finance_pipeline_out):
    """TC-47, AC-19: amounts >= 0, utilization/discrepancy rates in [0, 100]."""
    exposure = finance_pipeline_out["gold_lc_exposure"]
    assert exposure.filter("total_issued < 0 OR total_drawn < 0").count() == 0
    assert exposure.filter("utilization_pct < 0 OR utilization_pct > 100").count() == 0
    summary = finance_pipeline_out["gold_portfolio_summary"]
    assert summary.filter("issued_amount < 0 OR drawn_amount < 0").count() == 0
    assert summary.filter("utilization_pct < 0 OR utilization_pct > 100").count() == 0
    discrepancies = finance_pipeline_out["gold_document_discrepancies_and_causes"]
    assert discrepancies.select("presentation_id").distinct().count() == discrepancies.count()
    assert discrepancies.filter(
        "(discrepancy_code = 'NONE' AND discrepancy_reason IS NOT NULL) "
        "OR (discrepancy_code <> 'NONE' AND discrepancy_reason IS NULL)"
    ).count() == 0
    cohorts = _fact_cohorts(discrepancies)
    assert cohorts
    for presentations, discrepancy_count in cohorts.values():
        assert 0 <= discrepancy_count <= presentations
        rate = 100.0 * discrepancy_count / presentations
        assert 0.0 <= rate <= 100.0


def _comparable(df):
    return sorted(
        repr(sorted((k, str(v)) for k, v in r.asDict().items()))
        for r in df.collect()
    )


@pytest.mark.tc("TC-47", "TC-48")
def test_pipeline_deterministic(spark, tmp_path):
    """TC-47, TC-48: two same-seed runs are equal and touch zero production lake files."""
    before = _lake_files()
    one = {
        k: _comparable(v)
        for k, v in run_synthetic(
            spark, "finance", seed=7, scale="tiny", now=FIXED_NOW, lake_root=tmp_path / "run1"
        ).items()
    }
    two = {
        k: _comparable(v)
        for k, v in run_synthetic(
            spark, "finance", seed=7, scale="tiny", now=FIXED_NOW, lake_root=tmp_path / "run2"
        ).items()
    }
    assert one.keys() == two.keys()
    for k in one:
        assert one[k] == two[k], k
    assert _lake_files() == before


@pytest.mark.tc("TC-48")
def test_pipeline_wiring_schemas_line_up(finance_pipeline_out):
    """TC-48: bronze/silver/gold columns line up across stages."""
    bronze_cols = set(finance_pipeline_out["bronze_applicants"].columns)
    assert {"applicant_id", "applicant_name", "country", "credit_rating", "_ingest_ts", "_source_file"} <= bronze_cols
    silver_cols = set(finance_pipeline_out["silver_applicants"].columns)
    assert {"applicant_id", "applicant_name", "country", "credit_rating"} <= silver_cols
    exposure_cols = set(finance_pipeline_out["gold_lc_exposure"].columns)
    assert {
        "applicant_id",
        "country",
        "credit_rating",
        "currency",
        "lc_count",
        "total_issued",
        "total_drawn",
        "utilization_pct",
    } <= exposure_cols
    summary_cols = set(finance_pipeline_out["gold_portfolio_summary"].columns)
    assert {"month", "currency", "lc_count", "issued_amount", "drawn_amount", "utilization_pct"} <= summary_cols
    disc_cols = set(finance_pipeline_out["gold_document_discrepancies_and_causes"].columns)
    assert {
        "presentation_id",
        "presented_date",
        "doc_type",
        "discrepancy_code",
        "discrepancy_reason",
    } <= disc_cols
