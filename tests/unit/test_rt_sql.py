"""TC-59, TC-60: RT product SQL model logic on temp views (no Delta I/O, no services)."""

from __future__ import annotations
import pytest

from shipping.streaming import PRODUCTS as SHIPPING_PRODUCTS
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS

SHIPPING_PRODUCT = SHIPPING_PRODUCTS["gold_port_performance_rt"]
FINANCE_PRODUCT = FINANCE_PRODUCTS["gold_document_discrepancies_rt"]

EVENT_COLS = ["event_id", "container_id", "voyage_id", "port", "event_type", "event_time", "teu"]
VOYAGE_COLS = [
    "voyage_id",
    "vessel_id",
    "origin",
    "dest",
    "dep_planned",
    "dep_actual",
    "arr_planned",
    "arr_actual",
]
PRES_COLS = ["presentation_id", "lc_id", "doc_type", "amount", "presented_date", "discrepancy_code"]


def _run_sql(spark, sql, views):
    try:
        for name, (rows, cols) in views.items():
            spark.createDataFrame(rows, cols).createOrReplaceTempView(name)
        return spark.sql(sql).collect()
    finally:
        for name in views:
            spark.catalog.dropTempView(name)


@pytest.mark.tc("TC-59", "TC-80")
def test_shipping_rt_sql_only_affects_changed_port_month(spark):
    events = [
        ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
        ("E2", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
        ("W1", "C2", "Y2", "NLRTM", "LOAD", "2024-02-05T00:00:00", 3),
        ("X1", "C3", "Y3", "CNSHA", "LOAD", "2024-01-15T00:00:00", 4),
    ]
    voyages = [
        ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
        ("Y2", "V1", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-03T00:00:00"),
        ("Y3", "V1", "CNSHA", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ]
    changes = [("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2)]
    rows = _run_sql(
        spark,
        SHIPPING_PRODUCT.sql,
        {
            "rt_changes": (changes, EVENT_COLS),
            "silver_container_events": (events, EVENT_COLS),
            "silver_voyages": (voyages, VOYAGE_COLS),
        },
    )
    assert len(rows) == 1
    row = rows[0].asDict()
    assert row["locode"] == "SGSIN"
    assert row["vessel_calls"] == 1
    assert row["total_teu"] == 4
    assert float(row["avg_dwell_hrs"]) == 48.0
    assert float(row["on_time_pct"]) == 100.0


@pytest.mark.tc("TC-80")
def test_shipping_rt_sql_dedupes_events_and_ignores_empty_changes(spark):
    events = [
        ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
        ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
        ("E2", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
        ("W1", "C2", "Y2", "NLRTM", "LOAD", "2024-02-05T00:00:00", 3),
    ]
    voyages = [
        ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
        ("Y2", "V1", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-03T00:00:00"),
    ]
    changes = [("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2)]
    views = {
        "rt_changes": (changes, EVENT_COLS),
        "silver_container_events": (events, EVENT_COLS),
        "silver_voyages": (voyages, VOYAGE_COLS),
    }
    rows = _run_sql(spark, SHIPPING_PRODUCT.sql, views)
    assert len(rows) == 1
    row = rows[0].asDict()
    assert row["locode"] == "SGSIN"
    assert row["vessel_calls"] == 1
    assert row["total_teu"] == 4
    assert float(row["avg_dwell_hrs"]) == 48.0

    assert _run_sql(
        spark,
        SHIPPING_PRODUCT.sql,
        {
            "rt_changes": (
                [("X1", "C9", "Z1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2)],
                EVENT_COLS,
            ),
            "silver_container_events": (events, EVENT_COLS),
            "silver_voyages": (voyages, VOYAGE_COLS),
        },
    ) == []


@pytest.mark.tc("TC-60")
def test_finance_rt_sql_aggregates_affected_doc_types(spark):
    presentations = [
        ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE"),
        ("P2", "L1", "INVOICE", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION"),
        ("P3", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH"),
        ("P4", "L1", "INVOICE", 150.0, "2024-04-05T00:00:00", "NONE"),
    ]
    changes = [presentations[1], presentations[2]]
    rows = _run_sql(
        spark,
        FINANCE_PRODUCT.sql,
        {
            "rt_changes": (changes, PRES_COLS),
            "silver_presentations": (presentations, PRES_COLS),
        },
    )
    result = {
        (str(r["month"])[:7], r["doc_type"]): (
            r["presentation_count"],
            r["discrepancy_count"],
            float(r["discrepancy_rate_pct"]),
        )
        for r in rows
    }
    assert result == {
        ("2024-03", "INVOICE"): (1, 1, 100.0),
        ("2024-03", "BILL_OF_LADING"): (1, 1, 100.0),
    }
