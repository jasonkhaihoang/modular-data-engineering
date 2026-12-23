"""AC-21, TC-57: service-backed Kafka topic partitions and Avro roundtrip (opt-in, skips when down)."""

from __future__ import annotations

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
from shipping.cdc import TOPICS as SHIPPING_TOPICS
from shipping.contracts.check import load_contract as load_shipping_contract

pytestmark = pytest.mark.service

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


@pytest.mark.tc("TC-57")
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
