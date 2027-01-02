"""AC-23, TC-59, TC-60, TC-79, TC-80: real stream_rt job on temp Delta CDF fixtures and DeltaRtSink.

Seeds real temporary Delta CDF tables for the required snapshots (shipping
`silver_container_events` + `silver_voyages`; finance `silver_presentations`),
starts the actual `stream_rt(... available_now=True)` query, awaits
termination, advances a new CDF version and restarts from the same checkpoint,
then replays the CDF window to assert snapshot-view resolution, merged rows /
natural-key counts, retraction/update semantics, and idempotent replay. No
Kafka/UC/Iceberg required.
"""

from __future__ import annotations

import pytest
from delta.tables import DeltaTable

from data_platform.io import writers
from data_platform.io.layout import AddressLayout
from data_platform.streaming import DeltaRtSink, stream_rt
from data_platform.streaming.checkpoint import StreamCheckpoint
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS
from shipping.streaming import PRODUCTS as SHIPPING_PRODUCTS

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
    ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
    ("P2", "L1", "BILL_OF_LADING", 120.0, "2024-03-11T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
    ("P3", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
    ("P4", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH", "UNKNOWN"),
    ("P5", "L1", "PACKING_LIST", 80.0, "2024-03-16T00:00:00", "NONE", None),
]
# Version 1: P1 reason update; P2 leaves the filter (doc_type change); P6 joins.
FINANCE_PRES_V1 = [
    ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
    ("P2", "L1", "INVOICE", 120.0, "2024-03-11T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
    ("P6", "L1", "BILL_OF_LADING", 90.0, "2024-04-01T00:00:00", "LATE_PRESENTATION", "UNKNOWN"),
]


def _write_versions(spark, path, cols, versions):
    for index, rows in enumerate(versions):
        writers.write_delta(
            spark.createDataFrame(rows, cols),
            path,
            mode="overwrite" if index == 0 else "append",
            change_data_feed=True,
        )


def _merge_presentations(spark, path, rows):
    source = spark.createDataFrame(rows, PRES_COLS)
    (
        DeltaTable.forPath(spark, str(path))
        .alias("t")
        .merge(source.alias("s"), "t.presentation_id = s.presentation_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _run_available_now(spark, product, layout, sink, checkpoint_dir, **kwargs):
    query = stream_rt(
        spark,
        product,
        sink=sink,
        layout=layout,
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


def _finance_queue(spark, sink):
    return {
        r["presentation_id"]: (r["discrepancy_reason"], r["doc_type"], r["discrepancy_code"])
        for r in _sink_table(spark, sink, FINANCE_PRODUCT).collect()
    }


@pytest.mark.tc("TC-59", "TC-60", "TC-80")
def test_stream_rt_job_shipping_checkpoint_restart_and_replay(spark, tmp_path):
    """TC-59, TC-60: real stream_rt job resolves snapshots, merges keys, resumes checkpoint, replays."""
    lake = tmp_path / "lake"
    layout = AddressLayout("shipping", lake)
    events_path = lake / "shipping" / "silver" / "container_events"
    voyages_path = lake / "shipping" / "silver" / "voyages"
    _write_versions(spark, events_path, EVENT_COLS, [SHIPPING_EVENTS_V0, SHIPPING_EVENTS_V1])
    _write_versions(spark, voyages_path, VOYAGE_COLS, [SHIPPING_VOYAGES])

    sink = DeltaRtSink(tmp_path / "sink")
    checkpoint = tmp_path / "checkpoint"

    _run_available_now(spark, SHIPPING_PRODUCT, layout, sink, checkpoint)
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
    _run_available_now(spark, SHIPPING_PRODUCT, layout, sink, checkpoint)
    stored = _sink_table(spark, sink, SHIPPING_PRODUCT)
    assert stored.count() == 2
    assert stored.select("locode", "month").distinct().count() == 2
    sgsin = stored.filter("locode = 'SGSIN'").collect()[0]
    assert sgsin["total_teu"] == 8
    assert float(sgsin["avg_dwell_hrs"]) == 48.0

    # Restarting the same checkpoint again with no new data is a no-op.
    _run_available_now(spark, SHIPPING_PRODUCT, layout, sink, checkpoint)
    assert _sink_table(spark, sink, SHIPPING_PRODUCT).count() == 2

    # Replaying the same CDF window from a fresh checkpoint MERGEs idempotently.
    _run_available_now(
        spark, SHIPPING_PRODUCT, layout, sink, tmp_path / "checkpoint_replay", starting_version=2
    )
    replayed = _sink_table(spark, sink, SHIPPING_PRODUCT)
    assert replayed.count() == 2
    assert replayed.select("locode", "month").distinct().count() == 2
    assert replayed.filter("locode = 'SGSIN'").collect()[0]["total_teu"] == 8


@pytest.mark.tc("TC-59", "TC-60", "TC-79")
def test_stream_rt_job_finance_checkpoint_restart_and_replay(spark, tmp_path):
    """TC-79: finance ops queue resolves snapshots, updates reason, retracts formatted-out rows, replays."""
    lake = tmp_path / "lake"
    layout = AddressLayout("finance", lake)
    pres_path = lake / "finance" / "silver" / "presentations"
    _write_versions(spark, pres_path, PRES_COLS, [FINANCE_PRES_V0])

    sink = DeltaRtSink(tmp_path / "sink")
    checkpoint = tmp_path / "checkpoint"

    _run_available_now(spark, FINANCE_PRODUCT, layout, sink, checkpoint)
    queue = _finance_queue(spark, sink)
    assert set(queue) == {"P1", "P2"}
    assert queue["P1"] == ("CARRIER_DELAY", "BILL_OF_LADING", "LATE_PRESENTATION")
    assert queue["P2"] == ("SELLER_PROCESS", "BILL_OF_LADING", "LATE_PRESENTATION")
    assert not (sink.path(FINANCE_PRODUCT).parent / "document_discrepancies_rt").exists()

    # Version 1: P1 reason update, P2 leaves the B/L filter, P6 enters the queue.
    _merge_presentations(spark, pres_path, FINANCE_PRES_V1)
    _run_available_now(spark, FINANCE_PRODUCT, layout, sink, checkpoint)
    queue = _finance_queue(spark, sink)
    assert set(queue) == {"P1", "P6"}
    assert queue["P1"] == ("PORT_DELAY", "BILL_OF_LADING", "LATE_PRESENTATION")
    assert queue["P6"] == ("UNKNOWN", "BILL_OF_LADING", "LATE_PRESENTATION")
    assert _sink_table(spark, sink, FINANCE_PRODUCT).count() == 2

    # Restarting the same checkpoint with no new data is a no-op.
    _run_available_now(spark, FINANCE_PRODUCT, layout, sink, checkpoint)
    assert _finance_queue(spark, sink) == queue

    # Replaying the same CDF window from a fresh checkpoint is idempotent.
    _run_available_now(
        spark, FINANCE_PRODUCT, layout, sink, tmp_path / "checkpoint_replay", starting_version=1
    )
    replayed = _finance_queue(spark, sink)
    assert replayed == queue
    assert _sink_table(spark, sink, FINANCE_PRODUCT).count() == 2


@pytest.mark.tc("TC-101")
def test_stream_restarts_from_a_replaced_local_offset(spark, tmp_path):
    """TC-101: Spark keeps checksums next to local offsets and still accepts a replaced one."""
    lake = tmp_path / "lake"
    layout = AddressLayout("finance", lake)
    source = lake / "finance" / "silver" / "presentations"
    sink, location = DeltaRtSink(tmp_path / "sink"), tmp_path / "checkpoint"
    _write_versions(spark, source, PRES_COLS, [FINANCE_PRES_V0])
    _run_available_now(spark, FINANCE_PRODUCT, layout, sink, location)
    assert (location / "offsets" / ".0.crc").exists()

    checkpoint = StreamCheckpoint(location)
    name, text = checkpoint.latest_offset()
    reformatted = text.replace('"sourceVersion":', '"sourceVersion": ')
    assert reformatted != text
    checkpoint.replace_offset(name, reformatted)

    _merge_presentations(spark, source, FINANCE_PRES_V1)
    _run_available_now(spark, FINANCE_PRODUCT, layout, sink, location)
    assert set(_finance_queue(spark, sink)) == {"P1", "P6"}
