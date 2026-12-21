"""AC-21, TC-57: Kafka CDC topic shape + Avro roundtrip (live, skips when Kafka is absent)."""

from __future__ import annotations

import socket
import time

import pytest

from data_platform.cdc import (
    CdcProducer,
    KafkaPublisher,
    SchemaRegistryClient,
    avro_schema_from_odcs,
    decode_confluent,
    describe_topics,
    ensure_topics,
    kafka_available,
)
from data_platform.cdc.topics import TopicSpec, topic_catalog
from finance.cdc import TOPICS as FINANCE_TOPICS
from shipping.cdc import TOPICS as SHIPPING_TOPICS
from shipping.contracts.check import load_contract as load_shipping_contract

BOOTSTRAP = "localhost:9092"
SAMPLE_EVENT = {
    "event_id": "E-CDC-1",
    "container_id": "C1",
    "voyage_id": "Y1",
    "port": "SGSIN",
    "event_type": "LOAD",
    "event_time": "2024-01-01T00:00:00",
    "teu": 2,
}


def test_topic_shape_defaults():
    """TC-57: one topic per source table, `<domain>.<entity>.cdc`, 3 partitions default."""
    for domain, topics in (("shipping", SHIPPING_TOPICS), ("finance", FINANCE_TOPICS)):
        for entity, spec in topics.items():
            assert spec.name == f"{domain}.{entity}.cdc"
            assert spec.partitions == 3
            assert spec.replication_factor == 1
            assert spec.value_subject == f"{spec.name}-value"
    spec = TopicSpec(domain="shipping", entity="vessels", key_columns=("vessel_id",))
    assert spec.partitions == 3
    custom = TopicSpec(
        domain="shipping", entity="vessels", key_columns=("vessel_id",), partitions=6
    )
    assert custom.partitions == 6
    with pytest.raises(ValueError):
        TopicSpec(domain="shipping", entity="vessels", key_columns=())
    with pytest.raises(ValueError):
        TopicSpec(domain="shipping", entity="vessels", key_columns=("vessel_id",), partitions=0)
    assert topic_catalog("x", {"a": ("id",)})["a"].name == "x.a.cdc"


def test_natural_key_is_deterministic_and_ordered():
    """TC-57: composite key preserves natural-key column order and is stable."""
    spec = TopicSpec(
        domain="finance", entity="presentations", key_columns=("lc_id", "presentation_id")
    )
    row = {"presentation_id": "P1", "lc_id": "L1", "other": "ignored"}
    assert spec.key_bytes(row) == b'["L1","P1"]'
    assert spec.key_bytes(dict(reversed(list(row.items())))) == spec.key_bytes(row)
    with pytest.raises(ValueError):
        spec.key_bytes({"presentation_id": None})


def test_connector_configs_match_topics_and_avro():
    """TC-57: Debezium connector configs route one topic per source table with Avro."""
    import json
    import re
    from pathlib import Path

    repo = Path(__file__).resolve().parents[2]
    for domain, topics in (("shipping", SHIPPING_TOPICS), ("finance", FINANCE_TOPICS)):
        path = repo / "cdc" / "debezium" / f"{domain}-connector.json"
        config = json.loads(path.read_text())["config"]
        assert config["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
        assert config["topic.prefix"] == domain
        assert config["key.converter"].endswith("AvroConverter")
        assert config["value.converter"].endswith("AvroConverter")
        # Apicurio serves the native API to the Connect converter and the
        # Confluent-compatible ccompat API to consumers/producers/tests.
        assert config["value.converter.apicurio.registry.url"] == "http://apicurio:8080"
        assert config["key.converter.apicurio.registry.url"] == "http://apicurio:8080"
        regex = config["transforms.route.regex"]
        replacement = re.sub(r"\$(\d+)", r"\\g<\1>", config["transforms.route.replacement"])
        included = set(config["table.include.list"].split(","))
        assert included == {f"public.{entity}" for entity in topics}
        for entity, spec in topics.items():
            source_topic = f"{domain}.public.{entity}"
            assert re.sub(regex, replacement, source_topic) == spec.name
        # OLTP DDL matches the ODCS contract table list
        ddl = (repo / "cdc" / "oltp" / f"{domain}_schema.sql").read_text().lower()
        for entity in topics:
            assert f"create table if not exists {entity}" in ddl


def _wait_tcp(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def test_topic_partitions_and_avro_roundtrip():
    """TC-57, AC-21: live Kafka topic has 3 partitions and Avro values roundtrip by key."""
    pytest.importorskip("confluent_kafka")
    if not kafka_available(BOOTSTRAP):
        pytest.skip("Kafka not reachable at " + BOOTSTRAP)
    registry = SchemaRegistryClient()
    if not registry.is_up():
        pytest.skip("Schema Registry not reachable at " + registry.base_url)

    from confluent_kafka import Consumer

    spec = SHIPPING_TOPICS["container_events"]
    contract = load_shipping_contract("source_container_events")
    envelope = avro_schema_from_odcs(contract, "container_events", namespace="shipping")
    existing = registry.latest(spec.value_subject)
    if existing is None:
        schema_id = registry.register(spec.value_subject, envelope)
    else:
        # Debezium may have auto-registered its own envelope first; the wire
        # value written by this test's producer is still our ODCS-derived
        # envelope, so reuse the registered id without re-registering.
        latest = registry._req("GET", f"/subjects/{spec.value_subject}/versions/latest")
        schema_id = int(latest["id"])

    assert ensure_topics([spec], BOOTSTRAP)[spec.name] in ("created", "exists")
    meta = describe_topics([spec.name], BOOTSTRAP)
    assert meta[spec.name]["partitions"] == spec.partitions == 3

    sample_event = {**SAMPLE_EVENT, "event_id": f"E-TC57-{int(time.time() * 1000)}"}
    publisher = KafkaPublisher(BOOTSTRAP)
    producer = CdcProducer(spec, contract, schema_id, publisher)
    expected_key = spec.key_bytes(sample_event)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"mde-tc57-{spec.entity}-{int(time.time() * 1000)}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    try:
        consumer.subscribe([spec.name])
        published, rejected = producer.publish_many(
            [sample_event, {**sample_event, "teu": None}]
        )
        assert len(published) == 1 and len(rejected) == 1
        match = _consume_matching(consumer, spec.name, expected_key, timeout=20.0)
        assert match is not None
        decoded_id, decoded = decode_confluent(envelope, match.value())
        assert decoded_id == schema_id
        assert decoded["after"] == sample_event
        assert decoded["op"] == "c"
        assert match.key() == expected_key
    finally:
        consumer.close()


def _consume_matching(consumer, topic: str, expected_key: bytes, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        message = consumer.poll(0.5)
        if message is None:
            continue
        if message.error():
            continue
        if message.topic() == topic and message.key() == expected_key:
            return message
    return None
