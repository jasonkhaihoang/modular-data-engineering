"""Pure shipping and finance verify calculations (no Delta I/O)."""

from __future__ import annotations

from datetime import datetime

import pytest

from finance import rules as finance_rules
from finance.verify import summarize_gold as summarize_finance_gold
from shipping.verify import summarize_gold as summarize_shipping_gold


def test_shipping_verify_calculation_ok_and_failures(spark):
    perf = spark.createDataFrame(
        [("SGSIN", "2024-01-01", 1, 2, 48.0, 100.0)],
        ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
    )
    economics = spark.createDataFrame([(1,)], ["x"])
    journeys = spark.createDataFrame(
        [("C1", 1, 24.0)], ["container_id", "transship_count", "total_dwell_hrs"]
    )
    result = summarize_shipping_gold(perf, economics, journeys)
    assert result["port_performance_rows"] == 1
    assert result["voyage_economics_rows"] == 1
    assert result["container_journeys_rows"] == 1
    assert result["dwell_ok"] is True
    assert result["on_time_ok"] is True
    assert result["teu_ok"] is True
    assert result["journeys_ok"] is True

    bad_perf = spark.createDataFrame(
        [("SGSIN", "2024-01-01", 1, 0, -1.0, 101.0)],
        ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
    )
    bad_journeys = spark.createDataFrame(
        [("C1", -1, -1.0)], ["container_id", "transship_count", "total_dwell_hrs"]
    )
    bad = summarize_shipping_gold(bad_perf, economics, bad_journeys)
    assert bad["dwell_ok"] is False
    assert bad["on_time_ok"] is False
    assert bad["teu_ok"] is False
    assert bad["journeys_ok"] is False


def test_finance_verify_calculation_ok_and_failures(spark):
    exposure = spark.createDataFrame(
        [(10.0, 3.0, 30.0)],
        ["total_issued", "total_drawn", "utilization_pct"],
    )
    summary = spark.createDataFrame(
        [(10.0, 3.0, 30.0)],
        ["issued_amount", "drawn_amount", "utilization_pct"],
    )
    discrepancies = spark.createDataFrame(
        [
            (
                "P1",
                datetime(2024, 1, 10),
                "INVOICE",
                "NONE",
                None,
            )
        ],
        "presentation_id string, presented_date timestamp, doc_type string, "
        "discrepancy_code string, discrepancy_reason string",
    )
    result = summarize_finance_gold(exposure, summary, discrepancies)
    assert result["lc_exposure_rows"] == 1
    assert result["portfolio_summary_rows"] == 1
    assert result["document_discrepancies_and_causes_rows"] == 1
    assert result["amounts_ok"] is True
    assert result["utilization_ok"] is True
    assert result["discrepancy_fields_ok"] is True
    assert result["discrepancy_rate_ok"] is True

    bad_exposure = spark.createDataFrame(
        [(-1.0, -2.0, 101.0)],
        ["total_issued", "total_drawn", "utilization_pct"],
    )
    bad_summary = spark.createDataFrame(
        [(-1.0, -2.0, 101.0)],
        ["issued_amount", "drawn_amount", "utilization_pct"],
    )
    bad_discrepancies = spark.createDataFrame(
        [("P1", None, "BAD_TYPE", "BAD_CODE", None)],
        "presentation_id string, presented_date timestamp, doc_type string, "
        "discrepancy_code string, discrepancy_reason string",
    )
    bad = summarize_finance_gold(bad_exposure, bad_summary, bad_discrepancies)
    assert bad["amounts_ok"] is False
    assert bad["utilization_ok"] is False
    assert bad["discrepancy_fields_ok"] is False


def _finance_fields_ok(spark, *rows) -> bool:
    money = "issued_amount double, drawn_amount double, utilization_pct double"
    exposure = "total_issued double, total_drawn double, utilization_pct double"
    discrepancies = spark.createDataFrame(
        list(rows),
        "presentation_id string, presented_date timestamp, doc_type string, "
        "discrepancy_code string, discrepancy_reason string",
    )
    return summarize_finance_gold(
        spark.createDataFrame([], exposure), spark.createDataFrame([], money), discrepancies
    )["discrepancy_fields_ok"]


@pytest.mark.tc("TC-53")
def test_finance_verify_accepts_every_value_in_the_rules(spark):
    """A document type or code added to `finance.rules` must not need a second edit in verify."""
    day = datetime(2024, 1, 10)
    rows = [
        (f"P-{doc_type}-{code}-{reason}", day, doc_type, code, reason)
        for doc_type in finance_rules.DOC_TYPES
        for code in finance_rules.DISCREPANCY_CODES
        for reason in finance_rules.DISCREPANCY_REASONS_BY_CODE[code] or (None,)
    ]
    assert _finance_fields_ok(spark, *rows)


@pytest.mark.tc("TC-53")
@pytest.mark.parametrize(
    "change",
    [
        {"presentation_id": None},
        {"presented_date": None},
        {"doc_type": None},
        {"doc_type": "BAD_TYPE"},
        {"discrepancy_code": None},
        {"discrepancy_code": "BAD_CODE"},
        {"discrepancy_reason": None},
        {"discrepancy_code": "NONE"},
    ],
    ids=lambda change: "-".join(f"{key}={value}" for key, value in change.items()),
)
def test_finance_verify_rejects_each_invalid_field(spark, change):
    valid = {
        "presentation_id": "P1",
        "presented_date": datetime(2024, 1, 10),
        "doc_type": "INVOICE",
        "discrepancy_code": "AMOUNT_MISMATCH",
        "discrepancy_reason": "UNKNOWN",
    }
    assert not _finance_fields_ok(spark, tuple({**valid, **change}.values()))
