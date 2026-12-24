"""TC-59, TC-60, TC-79, TC-80: RT product SQL model logic on temp views (no Delta I/O)."""

from __future__ import annotations
import pytest

from shipping.streaming import PRODUCTS as SHIPPING_PRODUCTS
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS

SHIPPING_PRODUCT = SHIPPING_PRODUCTS["gold_port_performance_rt"]
FINANCE_PRODUCT = FINANCE_PRODUCTS["gold_document_late_presentation_ops_rt"]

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
PRES_COLS = [
    "presentation_id",
    "lc_id",
    "doc_type",
    "amount",
    "presented_date",
    "discrepancy_code",
    "discrepancy_reason",
]

FINANCE_PRESENTATIONS = [
    ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
    ("P2", "L1", "BILL_OF_LADING", 150.0, "2024-03-11T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
    ("P3", "L1", "INVOICE", 200.0, "2024-03-12T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
    ("P4", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH", "UNKNOWN"),
    ("P5", "L1", "PACKING_LIST", 10.0, "2024-03-16T00:00:00", "NONE", None),
    ("P6", "L2", "BILL_OF_LADING", 75.0, "2024-03-17T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
]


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


@pytest.mark.tc("TC-60", "TC-79")
def test_finance_ops_rt_sql_filters_only_bl_late_presentation(spark):
    """TC-79: only BILL_OF_LADING + LATE_PRESENTATION rows with reason preserved."""
    views = {
        "rt_changes": (FINANCE_PRESENTATIONS, PRES_COLS),
        "silver_presentations": (FINANCE_PRESENTATIONS, PRES_COLS),
    }
    rows = _run_sql(spark, FINANCE_PRODUCT.sql, views)
    result = {r["presentation_id"]: r.asDict() for r in rows}
    assert set(result) == {"P1", "P2", "P6"}
    assert {row["doc_type"] for row in result.values()} == {"BILL_OF_LADING"}
    assert {row["discrepancy_code"] for row in result.values()} == {"LATE_PRESENTATION"}
    assert result["P1"]["discrepancy_reason"] == "CARRIER_DELAY"
    assert result["P2"]["discrepancy_reason"] == "SELLER_PROCESS"
    assert result["P6"]["discrepancy_reason"] == "PORT_DELAY"
    assert result["P1"]["lc_id"] == "L1"
    assert float(result["P1"]["amount"]) == 100.0
    assert str(result["P1"]["presented_date"]).startswith("2024-03-10")

    # A non-qualifying change produces no queue row.
    assert _run_sql(
        spark,
        FINANCE_PRODUCT.sql,
        {
            "rt_changes": ([FINANCE_PRESENTATIONS[2]], PRES_COLS),
            "silver_presentations": (FINANCE_PRESENTATIONS, PRES_COLS),
        },
    ) == []


@pytest.mark.tc("TC-79")
def test_finance_ops_rt_sql_retracts_only_changed_non_qualifying(spark):
    """TC-79: changed rows outside the filter are selected for retraction; qualifying rows are not."""
    views = {
        "rt_changes": (FINANCE_PRESENTATIONS, PRES_COLS),
        "silver_presentations": (FINANCE_PRESENTATIONS, PRES_COLS),
    }
    rows = _run_sql(spark, FINANCE_PRODUCT.retract_sql, views)
    assert {r["presentation_id"] for r in rows} == {"P3", "P4", "P5"}

    # A qualifying change is updated, not retracted.
    assert _run_sql(
        spark,
        FINANCE_PRODUCT.retract_sql,
        {
            "rt_changes": ([FINANCE_PRESENTATIONS[0]], PRES_COLS),
            "silver_presentations": (FINANCE_PRESENTATIONS, PRES_COLS),
        },
    ) == []

    # A single change that left the filter is retracted.
    retracted = _run_sql(
        spark,
        FINANCE_PRODUCT.retract_sql,
        {
            "rt_changes": ([FINANCE_PRESENTATIONS[2]], PRES_COLS),
            "silver_presentations": (FINANCE_PRESENTATIONS, PRES_COLS),
        },
    )
    assert [r["presentation_id"] for r in retracted] == ["P3"]
