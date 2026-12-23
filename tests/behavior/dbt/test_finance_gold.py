"""AC-18, AC-19, TC-43, TC-44: finance gold products on tiny silver seed and run_gold shell."""

from __future__ import annotations
import pytest

from datetime import datetime, timezone

from finance import pipeline
from tests.behavior.dbt.helpers import read_table


UTC = timezone.utc


def _epoch(year, month, day=1):
    return int(datetime(year, month, day, tzinfo=UTC).timestamp())


@pytest.mark.tc("TC-43")
def test_run_lc_exposure(spark, finance_dbt_lake):
    """TC-43: gold_lc_exposure grain/metrics, non-negative amounts and bounded utilization."""
    out = read_table(spark, finance_dbt_lake["lake"], "finance", "gold", "lc_exposure")
    assert out.count() == 2
    assert out.filter("total_issued < 0 OR total_drawn < 0").count() == 0
    assert out.filter("utilization_pct < 0 OR utilization_pct > 100").count() == 0
    a1 = out.filter("applicant_id = 'A1' AND currency = 'USD'").collect()[0]
    assert a1["lc_count"] == 1
    assert float(a1["total_issued"]) == 1000.0
    assert float(a1["total_drawn"]) == 300.0
    assert float(a1["utilization_pct"]) == 30.0
    a2 = out.filter("applicant_id = 'A2' AND currency = 'EUR'").collect()[0]
    assert float(a2["total_issued"]) == 500.0
    assert float(a2["total_drawn"]) == 50.0
    assert float(a2["utilization_pct"]) == 10.0


@pytest.mark.tc("TC-43")
def test_run_portfolio_summary(spark, finance_dbt_lake):
    """TC-43: gold_portfolio_summary month x currency totals and utilization."""
    out = read_table(spark, finance_dbt_lake["lake"], "finance", "gold", "portfolio_summary")
    assert out.count() == 2
    assert out.filter("issued_amount < 0 OR drawn_amount < 0").count() == 0
    assert out.filter("utilization_pct < 0 OR utilization_pct > 100").count() == 0
    usd = out.filter("currency = 'USD'").collect()[0]
    assert usd["lc_count"] == 1
    assert float(usd["issued_amount"]) == 1000.0
    assert float(usd["drawn_amount"]) == 300.0
    assert float(usd["utilization_pct"]) == 30.0
    assert out.filter(f"currency = 'USD' AND unix_timestamp(month) = {_epoch(2024, 1)}").count() == 1
    eur = out.filter("currency = 'EUR'").collect()[0]
    assert float(eur["issued_amount"]) == 500.0
    assert out.filter(f"currency = 'EUR' AND unix_timestamp(month) = {_epoch(2024, 2)}").count() == 1


@pytest.mark.tc("TC-43")
def test_run_document_discrepancies(spark, finance_dbt_lake):
    """TC-43: gold_document_discrepancies month x doc type counts and rate bounds."""
    out = read_table(
        spark, finance_dbt_lake["lake"], "finance", "gold", "document_discrepancies"
    )
    assert out.count() == 3
    assert out.filter("presentation_count < 0 OR discrepancy_count < 0").count() == 0
    assert out.filter("discrepancy_rate_pct < 0 OR discrepancy_rate_pct > 100").count() == 0
    feb_invoice = out.filter(
        f"doc_type = 'INVOICE' AND unix_timestamp(month) = {_epoch(2024, 2)}"
    ).collect()[0]
    assert feb_invoice["presentation_count"] == 1
    assert feb_invoice["discrepancy_count"] == 0
    assert float(feb_invoice["discrepancy_rate_pct"]) == 0.0
    mar_invoice = out.filter(
        f"doc_type = 'INVOICE' AND unix_timestamp(month) = {_epoch(2024, 3)}"
    ).collect()[0]
    assert mar_invoice["presentation_count"] == 1
    assert mar_invoice["discrepancy_count"] == 1
    assert float(mar_invoice["discrepancy_rate_pct"]) == 100.0


@pytest.mark.tc("TC-44")
def test_run_product_with_args(spark, finance_dbt_lake):
    """TC-44: run_gold shell contract accepts lake_root/full_refresh args and writes gold."""
    lake = finance_dbt_lake["lake"]
    out = pipeline.run_gold(lake_root=lake, full_refresh=False)
    assert out == {}
    for entity in pipeline.GOLD_ENTITIES:
        assert (lake / "finance" / "gold" / entity / "_delta_log").exists()
