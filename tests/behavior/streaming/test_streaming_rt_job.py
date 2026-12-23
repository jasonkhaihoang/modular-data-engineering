"""AC-23, TC-59, TC-60: real stream_rt job on temp Delta CDF fixtures and DeltaRtSink.

Seeds real temporary Delta CDF tables for the required snapshots (shipping
`silver_container_events` + `silver_voyages`; finance `silver_presentations`),
starts the actual `stream_rt(... available_now=True)` query, awaits
termination, appends a new CDF version and restarts from the same checkpoint,
then replays the CDF window to assert snapshot-view resolution, merged rows /
natural-key counts, and idempotent replay. No Kafka/UC/Iceberg required.
"""

from __future__ import annotations

import pytest

from data_platform.io import DeltaStore, writers
from data_platform.streaming import DeltaRtSink, stream_rt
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

SHIPPING_EVENTS_V0 = [
    ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
    ("E2", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
    ("W1", "C2", "Y2", "NLRTM", "LOAD", "2024-02-05T00:00:00", 3),
]
SHIPPING_EVENTS_V1 = [("E3", "C3", "Y1", "SGSIN", "LOAD", "2024-01-11T00:00:00", 3)]
SHIPPING_EVENTS_V2 = [("E4", "C4", "Y1", "SGSIN", "LOAD", "2024-01-11T12:00:00", 1)]
SHIPPING_VOYAGES = [
    ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y2", "V1", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-03T00:00:00"),
]
FINANCE_PRES_V0 = [
    ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE"),
    ("P2", "L1", "INVOICE", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION"),
    ("P3", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH"),
]
FINANCE_PRES_V1 = [("P4", "L1", "INVOICE", 150.0, "2024-02-15T00:00:00", "NONE")]
FINANCE_PRES_V2 = [("P5", "L1", "INVOICE", 50.0, "2024-04-05T00:00:00", "MISSING_DOCUMENT")]


def _write_versions(spark, path, cols, versions):
    for index, rows in enumerate(versions):
        writers.write_delta(
            spark.createDataFrame(rows, cols),
            path,
            mode="overwrite" if index == 0 else "append",
            change_data_feed=True,
        )


def _run_available_now(spark, product, store, sink, checkpoint_dir, **kwargs):
    query = stream_rt(
        spark,
        product,
        store=store,
        sink=sink,
        checkpoint_dir=checkpoint_dir,
        available_now=True,
        **kwargs,
    )
    try:
        query.awaitTermination(180)
    finally:
        if query.isActive:
            query.stop()
    assert not query.isActive, "available-now stream_rt query did not terminate"


def _sink_table(spark, sink, product):
    path = sink.path(product)
    assert (path / "_delta_log").exists()
    return spark.read.format("delta").load(str(path))


@pytest.fixture(scope="module")
def separate_session(spark):
    # Distinct SparkSession (same JVM context) passed to DeltaStore so the job
    # must use the streaming batch session for snapshot reads/temp views.
    return spark.newSession()


@pytest.mark.tc("TC-59", "TC-60", "TC-80")
def test_stream_rt_job_shipping_checkpoint_restart_and_replay(spark, separate_session, tmp_path):
    """TC-59, TC-60: real stream_rt job resolves snapshots, merges keys, resumes checkpoint, replays."""
    lake = tmp_path / "lake"
    store = DeltaStore(separate_session, domain="shipping", lake_root=lake)
    events_path = lake / "shipping" / "silver" / "container_events"
    voyages_path = lake / "shipping" / "silver" / "voyages"
    _write_versions(spark, events_path, EVENT_COLS, [SHIPPING_EVENTS_V0, SHIPPING_EVENTS_V1])
    _write_versions(spark, voyages_path, VOYAGE_COLS, [SHIPPING_VOYAGES])

    sink = DeltaRtSink(tmp_path / "sink")
    checkpoint = tmp_path / "checkpoint"

    _run_available_now(spark, SHIPPING_PRODUCT, store, sink, checkpoint)
    stored = _sink_table(spark, sink, SHIPPING_PRODUCT)
    assert stored.count() == 2
    assert stored.select("locode", "month").distinct().count() == 2
    sgsin = stored.filter("locode = 'SGSIN'").collect()[0]
    assert sgsin["vessel_calls"] == 1
    assert sgsin["total_teu"] == 7
    assert float(sgsin["avg_dwell_hrs"]) == 48.0
    assert float(sgsin["on_time_pct"]) == 100.0
    nlrtm = stored.filter("locode = 'NLRTM'").collect()[0]
    assert nlrtm["total_teu"] == 3
    assert float(nlrtm["on_time_pct"]) == 0.0
    assert stored.filter(
        "avg_dwell_hrs < 0 OR on_time_pct < 0 OR on_time_pct > 100 OR total_teu <= 0"
    ).count() == 0

    # New Delta CDF commit version; restart from the same checkpoint processes it.
    writers.write_delta(
        spark.createDataFrame(SHIPPING_EVENTS_V2, EVENT_COLS),
        events_path,
        mode="append",
        change_data_feed=True,
    )
    _run_available_now(spark, SHIPPING_PRODUCT, store, sink, checkpoint)
    stored = _sink_table(spark, sink, SHIPPING_PRODUCT)
    assert stored.count() == 2
    assert stored.select("locode", "month").distinct().count() == 2
    sgsin = stored.filter("locode = 'SGSIN'").collect()[0]
    assert sgsin["total_teu"] == 8
    assert float(sgsin["avg_dwell_hrs"]) == 48.0

    # Restarting the same checkpoint again with no new data is a no-op.
    _run_available_now(spark, SHIPPING_PRODUCT, store, sink, checkpoint)
    assert _sink_table(spark, sink, SHIPPING_PRODUCT).count() == 2

    # Replaying the same CDF window from a fresh checkpoint MERGEs idempotently.
    _run_available_now(
        spark, SHIPPING_PRODUCT, store, sink, tmp_path / "checkpoint_replay", starting_version=2
    )
    replayed = _sink_table(spark, sink, SHIPPING_PRODUCT)
    assert replayed.count() == 2
    assert replayed.select("locode", "month").distinct().count() == 2
    assert replayed.filter("locode = 'SGSIN'").collect()[0]["total_teu"] == 8


@pytest.mark.tc("TC-59")
def test_stream_rt_job_finance_checkpoint_restart_and_replay(spark, separate_session, tmp_path):
    """TC-59: finance stream_rt job resolves the presentations snapshot and merges keyed rows."""
    lake = tmp_path / "lake"
    store = DeltaStore(separate_session, domain="finance", lake_root=lake)
    pres_path = lake / "finance" / "silver" / "presentations"
    _write_versions(spark, pres_path, PRES_COLS, [FINANCE_PRES_V0, FINANCE_PRES_V1])

    sink = DeltaRtSink(tmp_path / "sink")
    checkpoint = tmp_path / "checkpoint"

    _run_available_now(spark, FINANCE_PRODUCT, store, sink, checkpoint)
    stored = _sink_table(spark, sink, FINANCE_PRODUCT)
    assert stored.count() == 3
    assert stored.select("month", "doc_type").distinct().count() == 3
    rows = {
        (str(r["month"])[:7], r["doc_type"]): (
            r["presentation_count"],
            r["discrepancy_count"],
            float(r["discrepancy_rate_pct"]),
        )
        for r in stored.collect()
    }
    assert rows[("2024-02", "INVOICE")] == (2, 0, 0.0)
    assert rows[("2024-03", "INVOICE")] == (1, 1, 100.0)
    assert rows[("2024-03", "BILL_OF_LADING")] == (1, 1, 100.0)
    assert stored.filter(
        "presentation_count < 0 OR discrepancy_count < 0 "
        "OR discrepancy_rate_pct < 0 OR discrepancy_rate_pct > 100"
    ).count() == 0

    writers.write_delta(
        spark.createDataFrame(FINANCE_PRES_V2, PRES_COLS),
        pres_path,
        mode="append",
        change_data_feed=True,
    )
    _run_available_now(spark, FINANCE_PRODUCT, store, sink, checkpoint)
    stored = _sink_table(spark, sink, FINANCE_PRODUCT)
    assert stored.count() == 4
    assert stored.select("month", "doc_type").distinct().count() == 4

    _run_available_now(
        spark, FINANCE_PRODUCT, store, sink, tmp_path / "checkpoint_replay", starting_version=2
    )
    replayed = _sink_table(spark, sink, FINANCE_PRODUCT)
    assert replayed.count() == 4
    assert replayed.select("month", "doc_type").distinct().count() == 4
