"""AC-25, TC-58, TC-60, TC-61: streaming behavior on Delta CDF fixtures (no Kafka).

Fixtures are tiny Delta tables with CDF enabled and fixed versions; products
merge into temp Delta sinks via the same SQL-in-foreachBatch micro-batch code
path used by the live native-Iceberg stream. No external services are needed
and two runs with the same fixtures produce equal frames.
"""

from __future__ import annotations

import pytest

from data_platform.cdc.producer import CdcProducer
from data_platform.cdc.schema import avro_schema_from_odcs
from data_platform.io import paths, writers
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.streaming import (
    DeltaRtSink,
    apply_rt_micro_batch,
    cdf_window,
)
from data_platform.streaming.ingest import run_bronze_micro_batch
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS
from shipping.cdc import TOPICS as SHIPPING_TOPICS
from shipping.contracts.check import assert_product as assert_shipping_product
from shipping.contracts.check import enforce_source as shipping_gate
from shipping.contracts.check import load_contract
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
SHIPPING_VOYAGES = [
    ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y2", "V1", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-03T00:00:00"),
]
FINANCE_PRES_V0 = [
    ("P1", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
    ("P2", "L1", "BILL_OF_LADING", 120.0, "2024-03-11T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
    ("P3", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
    ("P4", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH", "UNKNOWN"),
]
FINANCE_PRES_V1 = [
    ("P5", "L1", "BILL_OF_LADING", 150.0, "2024-04-15T00:00:00", "LATE_PRESENTATION", "UNKNOWN")
]


def _write_cdf_table(spark, path, cols, v0, v1=None):
    writers.write_delta(
        spark.createDataFrame(v0, cols), path, mode="overwrite", change_data_feed=True
    )
    if v1 is not None:
        writers.write_delta(
            spark.createDataFrame(v1, cols), path, mode="append", change_data_feed=True
        )


def _fixture_world(spark, root):
    _write_cdf_table(
        spark,
        root / "shipping" / "silver" / "container_events",
        EVENT_COLS,
        SHIPPING_EVENTS_V0,
        SHIPPING_EVENTS_V1,
    )
    _write_cdf_table(
        spark, root / "shipping" / "silver" / "voyages", VOYAGE_COLS, SHIPPING_VOYAGES
    )
    _write_cdf_table(
        spark,
        root / "finance" / "silver" / "presentations",
        PRES_COLS,
        FINANCE_PRES_V0,
        FINANCE_PRES_V1,
    )


def _run_world(spark, root):
    _fixture_world(spark, root)
    sink = DeltaRtSink(root)
    shipping_changes = cdf_window(
        spark, root / "shipping" / "silver" / "container_events", starting_version=1, ending_version=1
    )
    shipping_snapshots = {
        "silver_container_events": spark.read.format("delta").load(
            str(root / "shipping" / "silver" / "container_events")
        ),
        "silver_voyages": spark.read.format("delta").load(
            str(root / "shipping" / "silver" / "voyages")
        ),
    }
    shipping_out = apply_rt_micro_batch(
        spark, SHIPPING_PRODUCT, shipping_changes, shipping_snapshots, sink
    ).cache()

    finance_changes = cdf_window(
        spark, root / "finance" / "silver" / "presentations", starting_version=1, ending_version=1
    )
    finance_snapshots = {
        "silver_presentations": spark.read.format("delta").load(
            str(root / "finance" / "silver" / "presentations")
        )
    }
    finance_out = apply_rt_micro_batch(
        spark, FINANCE_PRODUCT, finance_changes, finance_snapshots, sink
    ).cache()
    return shipping_out, finance_out


def _rows(df, cols):
    return sorted(
        tuple(str(r[c]) if not isinstance(r[c], (int, float)) or isinstance(r[c], bool) else r[c] for c in cols)
        for r in df.collect()
    )


@pytest.mark.tc("TC-60", "TC-79")
def test_rt_examples(spark, tmp_path):
    """TC-60, TC-79, AC-25: RT candidates produce sane frames from CDF fixtures."""
    shipping_out, finance_out = _run_world(spark, tmp_path / "world")
    assert shipping_out.count() == 1
    assert_shipping_product(shipping_out, "gold_port_performance")
    assert shipping_out.filter(
        "avg_dwell_hrs < 0 OR on_time_pct < 0 OR on_time_pct > 100 OR total_teu <= 0"
    ).count() == 0
    assert finance_out.count() == 1
    assert finance_out.filter(
        "doc_type <> 'BILL_OF_LADING' OR discrepancy_code <> 'LATE_PRESENTATION'"
    ).count() == 0
    assert finance_out.filter("presentation_id is null").count() == 0
    row = shipping_out.collect()[0]
    assert row["locode"] == "SGSIN"
    assert row["total_teu"] == 7
    assert float(row["avg_dwell_hrs"]) == 48.0
    fin = finance_out.collect()[0]
    assert fin["presentation_id"] == "P5"
    assert fin["doc_type"] == "BILL_OF_LADING"
    assert fin["discrepancy_code"] == "LATE_PRESENTATION"
    assert fin["discrepancy_reason"] == "UNKNOWN"
    assert fin["lc_id"] == "L1"
    # RT products are configured for native Iceberg via UC Iceberg REST
    assert SHIPPING_PRODUCT.sink_format == "iceberg"
    assert FINANCE_PRODUCT.sink_format == "iceberg"
    assert FINANCE_PRODUCT.name == "gold_document_late_presentation_ops_rt"
    assert "gold_document_discrepancies_rt" not in FINANCE_PRODUCTS


@pytest.mark.tc("TC-61")
def test_streaming_pipeline_deterministic(spark, tmp_path):
    """TC-61, AC-25: two runs over the same fixed CDF fixtures produce equal frames."""
    root = paths.lake_root_from_env()
    before = (
        {str(p) for p in root.rglob("*") if p.is_file()} if root.exists() else set()
    )
    s1, f1 = _run_world(spark, tmp_path / "run1")
    s2, f2 = _run_world(spark, tmp_path / "run2")
    shipping_cols = ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"]
    finance_cols = [
        "presentation_id",
        "lc_id",
        "doc_type",
        "amount",
        "presented_date",
        "discrepancy_code",
        "discrepancy_reason",
    ]
    assert _rows(s1, shipping_cols) == _rows(s2, shipping_cols)
    assert _rows(f1, finance_cols) == _rows(f2, finance_cols)
    # temp Delta sinks only; the production lake is untouched
    assert (tmp_path / "run1" / "shipping" / "gold" / "port_performance_rt" / "_delta_log").exists()
    assert (tmp_path / "run2" / "shipping" / "gold" / "port_performance_rt" / "_delta_log").exists()
    assert (
        tmp_path
        / "run1"
        / "finance"
        / "gold"
        / "document_late_presentation_ops_rt"
        / "_delta_log"
    ).exists()
    assert not (tmp_path / "run1" / "finance" / "gold" / "document_discrepancies_rt").exists()
    after = (
        {str(p) for p in root.rglob("*") if p.is_file()} if root.exists() else set()
    )
    assert after == before


class _CollectingPublisher:
    def __init__(self):
        self.records: list[bytes] = []

    def send(self, topic: str, key: bytes, value: bytes) -> None:
        self.records.append(value)


@pytest.mark.tc("TC-58")
def test_bronze_cdf_replay_idempotent(spark, tmp_path):
    """TC-58, AC-22, AC-25: CDC micro-batch into temp Delta bronze is CDF-enabled and replay-safe."""
    contract = load_contract("source_container_events")
    envelope = avro_schema_from_odcs(contract, "container_events", namespace="shipping")
    pub = _CollectingPublisher()
    producer = CdcProducer(
        SHIPPING_TOPICS["container_events"],
        contract,
        11,
        pub,
    )
    producer.publish(
        {
            "event_id": "E1",
            "container_id": "C1",
            "voyage_id": "Y1",
            "port": "SGSIN",
            "event_type": "LOAD",
            "event_time": "2024-01-10T00:00:00",
            "teu": 2,
        }
    )
    assert decode_confluent_check(envelope, pub.records[0])
    rows = [
        ("shipping.container_events.cdc", 0, 0, b'["E1"]', pub.records[0]),
        ("shipping.container_events.cdc", 0, 1, b'["Ebad"]', b"poison-bytes"),
    ]
    batch = spark.createDataFrame(
        rows, "topic string, partition int, offset long, key binary, value binary"
    )
    lake = tmp_path / "lake"
    store = DeltaStore(spark, AddressLayout("shipping", lake))
    valid1, q1 = run_bronze_micro_batch(
        batch,
        0,
        store=store,
        contract=contract,
        domain="shipping",
        entity="container_events",
        contract_name="source_container_events",
        gate=shipping_gate,
    )
    assert valid1.count() == 1
    assert q1.count() == 1
    bronze = lake / "shipping" / "bronze" / "container_events"
    quarantine = lake / "shipping" / "bronze" / "container_events_quarantine"
    assert spark.read.format("delta").load(str(bronze)).count() == 1
    assert spark.read.format("delta").load(str(quarantine)).count() == 1

    # checkpoint replay of batch 0: no duplicate rows in bronze or quarantine
    run_bronze_micro_batch(
        batch,
        0,
        store=store,
        contract=contract,
        domain="shipping",
        entity="container_events",
        contract_name="source_container_events",
        gate=shipping_gate,
    )
    assert spark.read.format("delta").load(str(bronze)).count() == 1
    assert spark.read.format("delta").load(str(quarantine)).count() == 1
    props = {
        r["key"]: r["value"]
        for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{bronze}`").collect()
    }
    assert props.get("delta.enableChangeDataFeed", "").lower() == "true"
    changes = cdf_window(spark, bronze, starting_version=0)
    assert changes.filter("_change_type = 'insert'").count() == 1


def decode_confluent_check(envelope, payload):
    from data_platform.cdc.schema import decode_confluent

    schema_id, decoded = decode_confluent(envelope, payload)
    return schema_id == 11 and decoded["after"]["event_id"] == "E1"
