"""AC-23, TC-59, TC-60, TC-79, TC-80: RT product SQL/MERGE behavior on temp Delta CDF fixtures.

Covers the foreachBatch SQL transform, upsert/retraction sink lifecycle and
idempotent natural-key MERGE on temp Delta sinks; pure config/trigger/sink
assertions live in tests/unit.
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

FINANCE_OPS_ROWS = [
    ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
    ("P2", "L2", "BILL_OF_LADING", 150.0, "2024-03-11T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
    ("P3", "L1", "INVOICE", 200.0, "2024-03-12T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
    ("P4", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH", "UNKNOWN"),
    ("P5", "L1", "PACKING_LIST", 10.0, "2024-03-16T00:00:00", "NONE", None),
    ("P6", "L2", "BILL_OF_LADING", 75.0, "2024-03-17T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
]


def _write_versions(spark, path, cols, v0_rows, v1_rows=None):
    writers.write_delta(
        spark.createDataFrame(v0_rows, cols), path, mode="overwrite", change_data_feed=True
    )
    if v1_rows is not None:
        writers.write_delta(
            spark.createDataFrame(v1_rows, cols), path, mode="append", change_data_feed=True
        )


def _seed_finance_presentations(spark, lake_root, rows):
    path = lake_root / "finance" / "silver" / "presentations"
    writers.write_delta(
        spark.createDataFrame(rows, PRES_COLS), path, mode="overwrite", change_data_feed=True
    )
    return path


def _merge_presentations(spark, path, rows):
    """Keyed update/insert onto the fixture (mirrors silver merge with CDF on)."""
    source = spark.createDataFrame(rows, PRES_COLS)
    (
        DeltaTable.forPath(spark, str(path))
        .alias("t")
        .merge(source.alias("s"), "t.presentation_id = s.presentation_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _finance_snapshot(spark, path):
    return {"silver_presentations": spark.read.format("delta").load(str(path))}


def _stored_rows(spark, sink):
    return {
        r["presentation_id"]: r.asDict()
        for r in spark.read.format("delta").load(str(sink.path(FINANCE_PRODUCT))).collect()
    }


def _table_files(path):
    return sorted(str(p.relative_to(path)) for p in path.rglob("*") if p.is_file())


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


def _snapshot(spark, lake, entity):
    return spark.read.format("delta").load(str(lake / "silver" / entity))


@pytest.mark.tc("TC-59", "TC-80")
def test_cdf_micro_batch_transform(spark, shipping_lake, tmp_path):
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


@pytest.mark.tc("TC-59", "TC-80")
def test_standard_silver_and_gold_untouched(shipping_lake, tmp_path):
    """TC-59, TC-80, AC-23: streaming writes only *_rt sinks; standard silver/gold stay untouched."""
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


@pytest.mark.tc("TC-60", "TC-79")
def test_finance_ops_queue_filter_and_reason_preserved(spark, tmp_path):
    """TC-79: queue holds only B/L + LATE_PRESENTATION rows, keyed by presentation_id, reason preserved."""
    lake = tmp_path / "lake"
    sink_root = tmp_path / "sink"
    pres_path = _seed_finance_presentations(spark, lake, FINANCE_OPS_ROWS)
    standard_before = _table_files(pres_path)

    changes = cdf_window(spark, pres_path, starting_version=0, ending_version=0).cache()
    sink = DeltaRtSink(sink_root)
    out = apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, changes, _finance_snapshot(spark, pres_path), sink
    ).cache()
    out_rows = {r["presentation_id"]: r.asDict() for r in out.collect()}
    assert set(out_rows) == {"P1", "P2", "P6"}
    assert {row["doc_type"] for row in out_rows.values()} == {"BILL_OF_LADING"}
    assert {row["discrepancy_code"] for row in out_rows.values()} == {"LATE_PRESENTATION"}
    assert out_rows["P1"]["discrepancy_reason"] == "CARRIER_DELAY"
    assert out_rows["P2"]["discrepancy_reason"] == "PORT_DELAY"
    assert out_rows["P6"]["discrepancy_reason"] == "SELLER_PROCESS"
    assert out_rows["P1"]["lc_id"] == "L1"
    assert float(out_rows["P1"]["amount"]) == 100.0
    assert str(out_rows["P1"]["presented_date"]).startswith("2024-03-10")

    stored = _stored_rows(spark, sink)
    assert set(stored) == {"P1", "P2", "P6"}
    assert stored["P1"]["discrepancy_reason"] == "CARRIER_DELAY"
    assert stored["P2"]["discrepancy_reason"] == "PORT_DELAY"
    assert stored["P6"]["discrepancy_reason"] == "SELLER_PROCESS"
    for row in stored.values():
        assert row["doc_type"] == "BILL_OF_LADING"
        assert row["discrepancy_code"] == "LATE_PRESENTATION"

    # Only the *_rt sink is written; the old aggregate is absent; standard silver is untouched.
    assert sink.path(FINANCE_PRODUCT) == (
        sink_root / "finance" / "gold" / "document_late_presentation_ops_rt"
    )
    assert {p.name for p in (sink_root / "finance" / "gold").iterdir()} == {
        "document_late_presentation_ops_rt"
    }
    assert not (sink_root / "finance" / "gold" / "document_discrepancies_rt").exists()
    assert "gold_document_discrepancies_rt" not in FINANCE_PRODUCTS
    assert set(FINANCE_PRODUCTS) == {"gold_document_late_presentation_ops_rt"}
    assert _table_files(pres_path) == standard_before


@pytest.mark.tc("TC-79")
def test_finance_ops_queue_reason_update_mutates_row(spark, tmp_path):
    """TC-79: a reason update mutates the existing queue row without duplicating or disturbing other rows."""
    lake = tmp_path / "lake"
    v0 = [
        ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
        ("P2", "L2", "BILL_OF_LADING", 150.0, "2024-03-11T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
        ("P3", "L1", "INVOICE", 200.0, "2024-03-12T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
    ]
    pres_path = _seed_finance_presentations(spark, lake, v0)
    sink = DeltaRtSink(tmp_path / "sink")
    changes_v0 = cdf_window(spark, pres_path, starting_version=0, ending_version=0).cache()
    apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, changes_v0, _finance_snapshot(spark, pres_path), sink
    )
    assert set(_stored_rows(spark, sink)) == {"P1", "P2"}

    _merge_presentations(
        spark,
        pres_path,
        [
            ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
        ],
    )
    changes_v1 = cdf_window(spark, pres_path, starting_version=1, ending_version=1).cache()
    out = apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, changes_v1, _finance_snapshot(spark, pres_path), sink
    ).cache()
    out_rows = {r["presentation_id"]: r.asDict() for r in out.collect()}
    assert set(out_rows) == {"P1"}
    assert out_rows["P1"]["discrepancy_reason"] == "CARRIER_DELAY"

    stored = _stored_rows(spark, sink)
    assert set(stored) == {"P1", "P2"}
    assert stored["P1"]["discrepancy_reason"] == "CARRIER_DELAY"
    assert stored["P2"]["discrepancy_reason"] == "PORT_DELAY"
    stored_df = spark.read.format("delta").load(str(sink.path(FINANCE_PRODUCT)))
    assert stored_df.count() == 2
    assert stored_df.select("presentation_id").distinct().count() == 2


@pytest.mark.tc("TC-79")
def test_finance_ops_queue_retraction_removes_rows_leaving_filter(spark, tmp_path):
    """TC-79: a presentation leaving doc_type/code filter is retracted, not left stale."""
    lake = tmp_path / "lake"
    v0 = [
        ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
        ("P2", "L2", "BILL_OF_LADING", 150.0, "2024-03-11T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
        ("P3", "L1", "BILL_OF_LADING", 75.0, "2024-03-12T00:00:00", "LATE_PRESENTATION", "UNKNOWN"),
    ]
    pres_path = _seed_finance_presentations(spark, lake, v0)
    sink = DeltaRtSink(tmp_path / "sink")
    changes_v0 = cdf_window(spark, pres_path, starting_version=0, ending_version=0).cache()
    apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, changes_v0, _finance_snapshot(spark, pres_path), sink
    )
    assert set(_stored_rows(spark, sink)) == {"P1", "P2", "P3"}

    _merge_presentations(
        spark,
        pres_path,
        [
            ("P1", "L1", "INVOICE", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
            ("P2", "L2", "BILL_OF_LADING", 150.0, "2024-03-11T00:00:00", "NONE", None),
        ],
    )
    changes_v1 = cdf_window(spark, pres_path, starting_version=1, ending_version=1).cache()
    out = apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, changes_v1, _finance_snapshot(spark, pres_path), sink
    ).cache()
    assert out.count() == 0

    stored = _stored_rows(spark, sink)
    assert set(stored) == {"P3"}
    assert stored["P3"]["discrepancy_reason"] == "UNKNOWN"
    assert stored["P3"]["doc_type"] == "BILL_OF_LADING"
    assert stored["P3"]["discrepancy_code"] == "LATE_PRESENTATION"
    assert spark.read.format("delta").load(str(sink.path(FINANCE_PRODUCT))).count() == 1


@pytest.mark.tc("TC-79")
def test_finance_ops_queue_no_change_window_leaves_sink_unchanged(spark, tmp_path):
    """TC-79: a no-change CDF window leaves sink history unchanged; replay is idempotent."""
    lake = tmp_path / "lake"
    v0 = [
        ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
        ("P2", "L1", "INVOICE", 200.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
    ]
    pres_path = _seed_finance_presentations(spark, lake, v0)
    sink = DeltaRtSink(tmp_path / "sink")
    changes = cdf_window(spark, pres_path, starting_version=0, ending_version=0).cache()

    # An empty CDF window on a fresh sink writes nothing at all.
    empty = spark.createDataFrame([], changes.schema)
    assert apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, empty, _finance_snapshot(spark, pres_path), sink
    ).count() == 0
    assert not sink.path(FINANCE_PRODUCT).exists()

    apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, changes, _finance_snapshot(spark, pres_path), sink
    )
    stored_path = sink.path(FINANCE_PRODUCT)
    history_before = DeltaTable.forPath(spark, str(stored_path)).history().count()
    assert apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, empty, _finance_snapshot(spark, pres_path), sink
    ).count() == 0
    assert DeltaTable.forPath(spark, str(stored_path)).history().count() == history_before
    stored = _stored_rows(spark, sink)
    assert set(stored) == {"P1"}
    assert stored["P1"]["discrepancy_reason"] == "CARRIER_DELAY"

    # Replaying the same CDF window MERGEs idempotently (no duplicates, same row).
    apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, changes, _finance_snapshot(spark, pres_path), sink
    )
    replayed = _stored_rows(spark, sink)
    assert set(replayed) == {"P1"}
    assert replayed["P1"]["discrepancy_reason"] == "CARRIER_DELAY"
    assert spark.read.format("delta").load(str(stored_path)).count() == 1
