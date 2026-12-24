"""AC-18, AC-19, TC-14, TC-43, TC-44, TC-77: finance gold products on tiny silver seed and discrepancy fact edges."""

from __future__ import annotations
import pytest

from datetime import datetime, timezone

from finance import pipeline
from tests.behavior.dbt.helpers import read_table


UTC = timezone.utc
FACT_COLUMNS = {
    "presentation_id",
    "presented_date",
    "doc_type",
    "discrepancy_code",
    "discrepancy_reason",
}


def _epoch(year, month, day=1):
    return int(datetime(year, month, day, tzinfo=UTC).timestamp())


def _fact_months(out):
    rows = out.selectExpr(
        "presentation_id", "unix_timestamp(presented_date) AS epoch"
    ).collect()
    return {
        r["presentation_id"]: datetime.fromtimestamp(int(r["epoch"]), UTC).strftime(
            "%Y-%m"
        )
        for r in rows
    }


def _fact_cohorts(out):
    rows = out.selectExpr(
        "doc_type", "discrepancy_code", "unix_timestamp(presented_date) AS epoch"
    ).collect()
    cohorts: dict[tuple[str, str], list[int]] = {}
    for r in rows:
        month = datetime.fromtimestamp(int(r["epoch"]), UTC).strftime("%Y-%m")
        stats = cohorts.setdefault((month, r["doc_type"]), [0, 0])
        stats[0] += 1
        if r["discrepancy_code"] != "NONE":
            stats[1] += 1
    return cohorts


@pytest.mark.tc("TC-14", "TC-43")
def test_run_lc_exposure(spark, finance_dbt_lake):
    """TC-14, TC-43: gold_lc_exposure grain/metrics, non-negative amounts and bounded utilization."""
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


@pytest.mark.tc("TC-43", "TC-77")
def test_run_document_discrepancies_and_causes(spark, finance_dbt_lake):
    """TC-43, TC-77: presentation-grain discrepancy fact retains all presentations."""
    out = read_table(
        spark,
        finance_dbt_lake["lake"],
        "finance",
        "gold",
        "document_discrepancies_and_causes",
    )
    assert set(out.columns) == FACT_COLUMNS
    assert out.count() == 3
    assert out.select("presentation_id").distinct().count() == out.count()
    rows = {r["presentation_id"]: r for r in out.collect()}
    assert set(rows) == {"P1", "P2", "P3"}
    assert rows["P1"]["discrepancy_code"] == "NONE"
    assert rows["P1"]["discrepancy_reason"] is None
    assert rows["P2"]["doc_type"] == "BILL_OF_LADING"
    assert rows["P2"]["discrepancy_code"] == "LATE_PRESENTATION"
    assert rows["P2"]["discrepancy_reason"] == "CARRIER_DELAY"
    assert rows["P3"]["discrepancy_code"] == "AMOUNT_MISMATCH"
    assert rows["P3"]["discrepancy_reason"] == "SELLER_PROCESS"


@pytest.mark.tc("TC-77")
def test_discrepancy_fact_retains_every_presentation(spark, finance_discrepancy_lake):
    """TC-77: one row per presentation; NONE retained with null reason; all codes present."""
    out = read_table(
        spark,
        finance_discrepancy_lake["lake"],
        "finance",
        "gold",
        "document_discrepancies_and_causes",
    )
    assert set(out.columns) == FACT_COLUMNS
    assert out.count() == 7
    assert out.select("presentation_id").distinct().count() == 7
    assert out.filter("presentation_id = 'Q1'").count() == 1  # duplicate deduped
    rows = {r["presentation_id"]: r for r in out.collect()}
    assert set(rows) == {f"Q{i}" for i in range(1, 8)}
    none_rows = {
        pid: row for pid, row in rows.items() if row["discrepancy_code"] == "NONE"
    }
    assert set(none_rows) == {"Q1", "Q3", "Q6"}
    assert all(row["discrepancy_reason"] is None for row in none_rows.values())
    assert {row["discrepancy_code"] for row in rows.values()} == {
        "NONE",
        "LATE_PRESENTATION",
        "AMOUNT_MISMATCH",
        "MISSING_DOCUMENT",
    }
    assert {
        (pid, row["discrepancy_code"], row["discrepancy_reason"])
        for pid, row in rows.items()
        if row["discrepancy_code"] != "NONE"
    } == {
        ("Q2", "LATE_PRESENTATION", "CARRIER_DELAY"),
        ("Q4", "LATE_PRESENTATION", "PORT_DELAY"),
        ("Q5", "MISSING_DOCUMENT", "SELLER_PROCESS"),
        ("Q7", "AMOUNT_MISMATCH", "UNKNOWN"),
    }
    assert _fact_months(out) == {
        "Q1": "2024-01",
        "Q2": "2024-02",
        "Q3": "2024-01",
        "Q4": "2024-01",
        "Q5": "2024-01",
        "Q6": "2024-02",
        "Q7": "2024-02",
    }
    epochs = {
        r["presentation_id"]: int(r["epoch"])
        for r in out.selectExpr(
            "presentation_id", "unix_timestamp(presented_date) AS epoch"
        ).collect()
    }
    assert epochs["Q1"] == int(datetime(2024, 1, 31, 23, 59, 59, tzinfo=UTC).timestamp())
    assert epochs["Q2"] == int(datetime(2024, 2, 1, 0, 0, 0, tzinfo=UTC).timestamp())


@pytest.mark.tc("TC-77")
def test_discrepancy_fact_cohort_rates_bounded(spark, finance_discrepancy_lake):
    """TC-77: all-NONE and all-discrepancy cohorts yield rates within [0, 100]."""
    out = read_table(
        spark,
        finance_discrepancy_lake["lake"],
        "finance",
        "gold",
        "document_discrepancies_and_causes",
    )
    cohorts = _fact_cohorts(out)
    assert cohorts[("2024-01", "INVOICE")] == [2, 0]  # all-NONE cohort
    assert cohorts[("2024-01", "BILL_OF_LADING")] == [2, 2]  # all-discrepancy cohort
    assert cohorts[("2024-02", "BILL_OF_LADING")] == [1, 1]
    assert cohorts[("2024-02", "INVOICE")] == [2, 1]  # mixed cohort
    rates = {}
    for key, (presentations, discrepancies) in cohorts.items():
        assert 0 <= discrepancies <= presentations
        rate = 100.0 * discrepancies / presentations
        assert 0.0 <= rate <= 100.0
        rates[key] = rate
    assert rates[("2024-01", "INVOICE")] == 0.0
    assert rates[("2024-01", "BILL_OF_LADING")] == 100.0
    assert rates[("2024-02", "BILL_OF_LADING")] == 100.0
    assert rates[("2024-02", "INVOICE")] == 50.0


@pytest.mark.tc("TC-44")
def test_run_product_with_args(spark, finance_dbt_lake):
    """TC-44: run_gold shell contract accepts lake_root/full_refresh args and writes gold."""
    lake = finance_dbt_lake["lake"]
    out = pipeline.run_gold(lake_root=lake, full_refresh=False)
    assert out == {}
    for entity in pipeline.GOLD_ENTITIES:
        assert (lake / "finance" / "gold" / entity / "_delta_log").exists()
