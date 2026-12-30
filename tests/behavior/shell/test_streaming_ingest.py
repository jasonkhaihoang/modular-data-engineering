"""AC-22, TC-58: streaming bronze micro-batch — decode, contract gate safety net, quarantine.

Poison/undecodable records and contract breaches are quarantined with reason
codes; valid records land in bronze with Delta CDF enabled, and replaying the
same micro-batch (checkpoint replay) is idempotent via Delta txn ids.
"""

from __future__ import annotations

import pytest

from data_platform.cdc.producer import CdcProducer, CdcRecord
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.streaming.ingest import (
    BRONZE_TRIGGER,
    QUARANTINE_COLUMNS,
    run_bronze_micro_batch,
    split_cdc_batch,
    write_bronze_batch,
)
from shipping.cdc import SOURCE_CONTRACT, TOPICS
from shipping.contracts.check import enforce_source, load_contract


class _CollectingPublisher:
    def __init__(self):
        self.records: list[CdcRecord] = []

    def send(self, topic: str, key: bytes, value: bytes) -> None:
        self.records.append(CdcRecord(topic=topic, key=key, value=value, schema_id=0))


def _raw_batch(spark, values: list[bytes]):
    rows = []
    for i, value in enumerate(values):
        rows.append(("shipping.container_events.cdc", 0, i, b'["E' + str(i).encode() + b'"]', value))
    return spark.createDataFrame(
        rows, "topic string, partition int, offset long, key binary, value binary"
    )


def _encoded_records(rows: list[dict]) -> list[bytes]:
    contract = load_contract(SOURCE_CONTRACT)
    pub = _CollectingPublisher()
    producer = CdcProducer(TOPICS["container_events"], contract, 5, pub)
    for row in rows:
        producer.publish(row)
    return [record.value for record in pub.records]


GOOD = {
    "event_id": "E1",
    "container_id": "C1",
    "voyage_id": "Y1",
    "port": "SGSIN",
    "event_type": "LOAD",
    "event_time": "2024-01-10T00:00:00",
    "teu": 2,
}
BAD_LOC = {**GOOD, "event_id": "E2", "port": "XXXXX"}
BAD_TEU = {**GOOD, "event_id": "E3", "teu": -3}


@pytest.mark.tc("TC-58")
def test_bronze_trigger_is_five_minutes():
    """AC-22: the streaming bronze job runs on a 5-minute processing-time trigger."""
    assert BRONZE_TRIGGER == "5 minutes"


@pytest.mark.tc("TC-58")
def test_micro_batch_gate_and_quarantine(spark):
    """TC-58, AC-22: valid records → bronze; poison/contract breaches → reason-coded quarantine."""
    contract = load_contract(SOURCE_CONTRACT)
    values = _encoded_records([GOOD, BAD_LOC, BAD_TEU])
    values.append(b"not-avro-at-all")  # poison: bad wire bytes
    values.append(b"")  # poison: empty payload
    batch = _raw_batch(spark, values)

    valid, quarantine = split_cdc_batch(
        batch,
        contract=contract,
        domain="shipping",
        entity="container_events",
        contract_name=SOURCE_CONTRACT,
        gate=enforce_source,
    )
    assert valid.count() == 1
    row = valid.collect()[0]
    assert row["event_id"] == "E1"
    assert row["teu"] == 2
    assert row["_ingest_ts"] is not None
    assert row["_source_file"] == "shipping.container_events.cdc"
    assert row["_cdc_op"] == "c"
    assert row["_cdc_ts_ms"] is not None

    q = quarantine.cache()
    assert list(q.columns) == QUARANTINE_COLUMNS
    reasons = {r["reason_code"]: r["count"] for r in q.groupBy("reason_code").count().collect()}
    assert reasons == {"poison": 2, "invalid_locode": 1, "bad_teu": 1}
    assert q.filter("source_table = 'shipping.container_events.cdc'").count() == 4
    assert q.filter("rejected_at IS NULL").count() == 0


@pytest.mark.tc("TC-58")
def test_bronze_write_enables_cdf_and_replay_is_idempotent(spark, tmp_path):
    """TC-58, AC-22: bronze has CDF enabled; replaying the same batch_id appends nothing."""
    contract = load_contract(SOURCE_CONTRACT)
    batch = _raw_batch(spark, _encoded_records([GOOD]) + [b"poison"])
    valid, quarantine = split_cdc_batch(
        batch,
        contract=contract,
        domain="shipping",
        entity="container_events",
        contract_name=SOURCE_CONTRACT,
        gate=enforce_source,
    )
    bronze = tmp_path / "lake" / "shipping" / "bronze" / "container_events"
    q_path = tmp_path / "lake" / "shipping" / "bronze" / "container_events_quarantine"
    store = DeltaStore(spark, AddressLayout("shipping", tmp_path / "lake"))

    write_bronze_batch(valid, quarantine, store=store, domain="shipping", entity="container_events", batch_id=0)
    assert spark.read.format("delta").load(str(bronze)).count() == 1
    assert spark.read.format("delta").load(str(q_path)).count() == 1
    props = {
        r["key"]: r["value"]
        for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{bronze}`").collect()
    }
    assert props.get("delta.enableChangeDataFeed", "").lower() == "true"

    # replay the same micro-batch: Delta txn id makes it a no-op
    write_bronze_batch(valid, quarantine, store=store, domain="shipping", entity="container_events", batch_id=0)
    assert spark.read.format("delta").load(str(bronze)).count() == 1
    assert spark.read.format("delta").load(str(q_path)).count() == 1

    # a later batch id appends normally and CDF records the change
    second = _raw_batch(spark, _encoded_records([{**GOOD, "event_id": "E9"}]))
    write_bronze_batch(
        split_cdc_batch(
            second,
            contract=contract,
            domain="shipping",
            entity="container_events",
            contract_name=SOURCE_CONTRACT,
            gate=enforce_source,
        )[0],
        second.limit(0).selectExpr(*[f"'' as {c}" for c in QUARANTINE_COLUMNS]),
        store=store,
        domain="shipping",
        entity="container_events",
        batch_id=1,
    )
    assert spark.read.format("delta").load(str(bronze)).count() == 2
    changes = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 1)
        .load(str(bronze))
    )
    assert changes.filter("_change_type = 'insert'").count() == 1


@pytest.mark.tc("TC-58")
def test_run_bronze_micro_batch_shell(spark, tmp_path):
    """TC-58: shell splits and writes bronze + quarantine via the shared path."""
    batch = _raw_batch(spark, _encoded_records([GOOD, BAD_LOC]) + [b"poison"])
    store = DeltaStore(spark, AddressLayout("shipping", tmp_path / "lake"))
    valid, quarantine = run_bronze_micro_batch(
        batch,
        3,
        store=store,
        contract=load_contract(SOURCE_CONTRACT),
        domain="shipping",
        entity="container_events",
        contract_name=SOURCE_CONTRACT,
        gate=enforce_source,
    )
    assert valid.count() == 1
    assert quarantine.count() == 2
    assert spark.read.format("delta").load(
        str(tmp_path / "lake" / "shipping" / "bronze" / "container_events")
    ).count() == 1


@pytest.mark.tc("TC-58")
def test_debezium_framed_record_decoded(spark, tmp_path):
    """TC-58, AC-22: Debezium/Apicurio 9-byte framing decodes through the same contract gate."""
    from data_platform.cdc.schema import debezium_envelope_schema, encode_value
    from data_platform.streaming.ingest import split_cdc_batch
    from shipping.cdc import SOURCE_CONTRACT
    from shipping.contracts.check import enforce_source, load_contract

    contract = load_contract(SOURCE_CONTRACT)
    schema = debezium_envelope_schema(contract, "container_events", namespace="shipping")
    row = {
        "event_id": "E-DEB-1",
        "container_id": "C1",
        "voyage_id": "Y1",
        "port": "SGSIN",
        "event_type": "LOAD",
        "event_time": "2024-01-10T00:00:00",
        "teu": 2,
    }
    envelope = {
        "before": None,
        "after": row,
        "source": {
            "version": "2.7.3.Final",
            "connector": "postgresql",
            "name": "shipping",
            "ts_ms": 1797830955178,
            "snapshot": "first",
            "db": "shipping",
            "sequence": '[null,"26842200"]',
            "ts_us": 1797830955178065,
            "ts_ns": 1797830955178065000,
            "schema": "public",
            "table": "container_events",
            "txId": 749,
            "lsn": 26842200,
            "xmin": None,
        },
        "transaction": None,
        "op": "r",
        "ts_ms": 1797830955178,
        "ts_us": 1797830955178065,
        "ts_ns": 1797830955178065000,
    }
    wire = b"\x00" + (9).to_bytes(8, "big") + encode_value(schema, envelope)
    raw = spark.createDataFrame(
        [("shipping.container_events.cdc", 0, 1, b'{"event_id":"E-DEB-1"}', wire)],
        ["topic", "partition", "offset", "key", "value"],
    )
    valid, quarantine = split_cdc_batch(
        raw,
        contract=contract,
        domain="shipping",
        entity="container_events",
        contract_name=SOURCE_CONTRACT,
        gate=enforce_source,
    )
    assert quarantine.count() == 0
    out = valid.collect()
    assert len(out) == 1
    assert out[0]["event_id"] == "E-DEB-1"
    assert out[0]["teu"] == 2
    assert out[0]["_cdc_op"] == "r"
