"""AC-23, TC-59: RT product SQL/MERGE behavior on temp Delta CDF fixtures (no services).

Covers the foreachBatch SQL transform and idempotent natural-key MERGE on
temp Delta sinks; pure config/trigger/sink assertions live in tests/unit.
"""

from __future__ import annotations

import pytest
from delta.tables import DeltaTable

from data_platform.io import writers
from data_platform.streaming import (
    DeltaRtSink,
    RtProduct,
    apply_rt_micro_batch,
    cdf_window,
)
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS
from shipping.streaming import PRODUCTS as SHIPPING_PRODUCTS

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


def _write_versions(spark, path, cols, v0_rows, v1_rows=None):
    writers.write_delta(
        spark.createDataFrame(v0_rows, cols), path, mode="overwrite", change_data_feed=True
    )
    if v1_rows is not None:
        writers.write_delta(
            spark.createDataFrame(v1_rows, cols), path, mode="append", change_data_feed=True
        )


@pytest.fixture()
def shipping_lake(spark, tmp_path):
    lake = tmp_path / "shipping"
    events = [
        ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
        ("E2", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
        ("W1", "C2", "Y2", "NLRTM", "LOAD", "2024-02-05T00:00:00", 3),
    ]
    events_v1 = [("E3", "C3", "Y1", "SGSIN", "LOAD", "2024-01-11T00:00:00", 3)]
    voyages = [
        ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
        ("Y2", "V1", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-03T00:00:00"),
    ]
    _write_versions(spark, lake / "silver" / "container_events", EVENT_COLS, events, events_v1)
    _write_versions(spark, lake / "silver" / "voyages", VOYAGE_COLS, voyages)
    return lake


@pytest.fixture()
def finance_lake(spark, tmp_path):
    lake = tmp_path / "finance"
    v0 = [
        ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE"),
        ("P2", "L1", "INVOICE", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION"),
        ("P3", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH"),
    ]
    v1 = [("P4", "L1", "INVOICE", 150.0, "2024-02-15T00:00:00", "NONE")]
    _write_versions(spark, lake / "silver" / "presentations", PRES_COLS, v0, v1)
    return lake


def _snapshot(spark, lake, entity):
    return spark.read.format("delta").load(str(lake / "silver" / entity))


@pytest.mark.tc("TC-59", "TC-80")
def test_cdf_micro_batch_transform(spark, shipping_lake, finance_lake, tmp_path):
    """TC-59, AC-23: CDF window → SQL in foreachBatch → natural-key MERGE is idempotent."""
    changes = cdf_window(
        spark, shipping_lake / "silver" / "container_events", starting_version=1, ending_version=1
    ).cache()
    assert sorted(r["event_id"] for r in changes.collect()) == ["E3"]

    snapshots = {
        "silver_container_events": _snapshot(spark, shipping_lake, "container_events"),
        "silver_voyages": _snapshot(spark, shipping_lake, "voyages"),
    }
    sink = DeltaRtSink(tmp_path)
    out = apply_rt_micro_batch(spark, SHIPPING_PRODUCT, changes, snapshots, sink).cache()
    rows = out.collect()
    assert len(rows) == 1
    row = {k: rows[0][k] for k in rows[0].asDict()}
    assert row["locode"] == "SGSIN"
    assert str(row["month"]).startswith("2024-01-01")
    assert row["vessel_calls"] == 1
    assert row["total_teu"] == 7
    assert float(row["avg_dwell_hrs"]) == 48.0
    assert float(row["on_time_pct"]) == 100.0
    assert out.filter("avg_dwell_hrs < 0 OR on_time_pct < 0 OR on_time_pct > 100 OR total_teu <= 0").count() == 0

    apply_rt_micro_batch(spark, SHIPPING_PRODUCT, changes, snapshots, sink)
    stored = spark.read.format("delta").load(str(sink.path(SHIPPING_PRODUCT)))
    assert stored.count() == 1
    assert stored.collect()[0]["total_teu"] == 7

    fin_changes = cdf_window(
        spark, finance_lake / "silver" / "presentations", starting_version=1, ending_version=1
    ).cache()
    fin_snapshots = {"silver_presentations": _snapshot(spark, finance_lake, "presentations")}
    fin_out = apply_rt_micro_batch(spark, FINANCE_PRODUCT, fin_changes, fin_snapshots, sink).cache()
    fin_rows = fin_out.collect()
    assert len(fin_rows) == 1
    fin = {k: fin_rows[0][k] for k in fin_rows[0].asDict()}
    assert str(fin["month"]).startswith("2024-02-01")
    assert fin["doc_type"] == "INVOICE"
    assert fin["presentation_count"] == 2
    assert fin["discrepancy_count"] == 0
    assert float(fin["discrepancy_rate_pct"]) == 0.0
    assert fin_out.filter(
        "presentation_count < 0 OR discrepancy_count < 0 "
        "OR discrepancy_rate_pct < 0 OR discrepancy_rate_pct > 100"
    ).count() == 0

    apply_rt_micro_batch(spark, FINANCE_PRODUCT, fin_changes, fin_snapshots, sink)
    stored_fin = spark.read.format("delta").load(str(sink.path(FINANCE_PRODUCT)))
    assert stored_fin.count() == 1
    assert stored_fin.filter(
        "presentation_count < 0 OR discrepancy_count < 0 OR discrepancy_rate_pct < 0 OR discrepancy_rate_pct > 100"
    ).count() == 0


@pytest.mark.tc("TC-59")
def test_standard_silver_and_gold_untouched(shipping_lake, tmp_path):
    """TC-59, AC-23: streaming writes only *_rt sinks; standard silver/gold stay untouched."""
    standard = [
        shipping_lake / "silver" / "container_events",
        shipping_lake / "silver" / "voyages",
    ]
    before = [(p, sorted(x.name for x in p.rglob("*"))) for p in standard]
    sink = DeltaRtSink(tmp_path)
    assert sink.path(SHIPPING_PRODUCT).parts[-1].endswith("_rt")
    with pytest.raises(ValueError, match="only .*_rt tables are streaming-owned"):
        sink.path(type("Standard", (), {"name": "gold_port_performance"})())
    with pytest.raises(ValueError, match="must end with _rt"):
        RtProduct(
            name="gold_port_performance",
            domain="shipping",
            layer="gold",
            entity="port_performance",
            upstream="silver_container_events",
            keys=("locode", "month"),
            sql="select 1",
        )
    after = [(p, sorted(x.name for x in p.rglob("*"))) for p in standard]
    assert before == after


@pytest.mark.tc("TC-80")
def test_shipping_rt_duplicate_events_and_no_change_window(spark, tmp_path):
    """TC-80: duplicate events do not double-count; empty CDF changes leave sink untouched."""
    lake = tmp_path / "lake"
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
    events_path = lake / "shipping" / "silver" / "container_events"
    voyages_path = lake / "shipping" / "silver" / "voyages"
    writers.write_delta(
        spark.createDataFrame(events, EVENT_COLS),
        events_path,
        mode="overwrite",
        change_data_feed=True,
    )
    writers.write_delta(
        spark.createDataFrame(voyages, VOYAGE_COLS),
        voyages_path,
        mode="overwrite",
        change_data_feed=True,
    )
    changes = cdf_window(spark, events_path, starting_version=0, ending_version=0).cache()
    snapshots = {
        "silver_container_events": _snapshot(spark, lake / "shipping", "container_events"),
        "silver_voyages": _snapshot(spark, lake / "shipping", "voyages"),
    }
    sink = DeltaRtSink(tmp_path / "sink")
    out = apply_rt_micro_batch(spark, SHIPPING_PRODUCT, changes, snapshots, sink).cache()
    rows = {r["locode"]: r for r in out.collect()}
    assert set(rows) == {"SGSIN", "NLRTM"}
    assert rows["SGSIN"]["vessel_calls"] == 1
    assert rows["SGSIN"]["total_teu"] == 4

    stored_path = sink.path(SHIPPING_PRODUCT)
    history_before = DeltaTable.forPath(spark, str(stored_path)).history().count()
    empty = spark.createDataFrame([], changes.schema)
    assert apply_rt_micro_batch(spark, SHIPPING_PRODUCT, empty, snapshots, sink).count() == 0
    assert DeltaTable.forPath(spark, str(stored_path)).history().count() == history_before
    stored = spark.read.format("delta").load(str(stored_path)).cache()
    assert stored.filter("locode = 'SGSIN'").collect()[0]["total_teu"] == 4
