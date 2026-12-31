"""AC-22, AC-34, TC-95: service-backed Kafka→bronze streaming on Silo with checkpoint restart.

Runs the real streaming bronze CLI twice against the same Silo checkpoint and a
live Kafka/Apicurio pair, proving resume after a process restart and that
checkpoints live on Silo rather than the local filesystem. Skips cleanly when
services are unavailable.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid

import pytest

from data_platform.cdc import (
    CdcProducer,
    KafkaPublisher,
    SchemaRegistryClient,
    avro_schema_from_odcs,
    ensure_topics,
    kafka_available,
)
from shipping.cdc import TOPICS as SHIPPING_TOPICS
from shipping.contracts.check import load_contract as load_shipping_contract

from silo_support import REPO, cli_env, object_store, require_silo

pytestmark = pytest.mark.service

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")


def _require_kafka():
    pytest.importorskip("confluent_kafka")
    if not kafka_available(BOOTSTRAP):
        pytest.skip("Kafka not reachable at " + BOOTSTRAP)
    registry = SchemaRegistryClient()
    if not registry.is_up():
        pytest.skip("Schema Registry not reachable at " + registry.base_url)
    return registry


def _event(event_id: str) -> dict:
    return {
        "event_id": event_id,
        "container_id": "C1",
        "voyage_id": "Y1",
        "port": "SGSIN",
        "event_type": "LOAD",
        "event_time": "2024-01-10T00:00:00",
        "teu": 2,
    }


def _produce(events: list[dict]) -> None:
    registry = _require_kafka()
    spec = SHIPPING_TOPICS["container_events"]
    contract = load_shipping_contract("source_container_events")
    envelope = avro_schema_from_odcs(contract, "container_events", namespace="shipping")
    schema_id = registry.register(spec.value_subject, envelope)
    ensure_topics([spec], BOOTSTRAP)
    producer = CdcProducer(spec, contract, schema_id, KafkaPublisher(BOOTSTRAP))
    published, rejected = producer.publish_many(events)
    assert len(published) == len(events) and not rejected


def _run_bronze(lake_root: str) -> dict:
    command = [
        sys.executable,
        "-m",
        "data_platform.streaming.cli",
        "bronze",
        "--domain",
        "shipping",
        "--entity",
        "container_events",
        "--bootstrap",
        BOOTSTRAP,
        "--available-now",
        "--timeout",
        "180",
    ]
    result = subprocess.run(
        command,
        cwd=REPO,
        env=cli_env(lake_root),
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert result.returncode == 0, result.stdout + "\n" + result.stderr
    lines = [line for line in result.stdout.splitlines() if line.startswith("STREAM_RESULT=")]
    assert lines, result.stdout + "\n" + result.stderr
    return json.loads(lines[-1].removeprefix("STREAM_RESULT="))


def _event_counts(spark, bronze_path: str, event_ids: list[str]) -> dict[str, int]:
    frame = spark.read.format("delta").load(bronze_path)
    rows = (
        frame.filter(frame["event_id"].isin(event_ids))
        .groupBy("event_id")
        .count()
        .collect()
    )
    return {row["event_id"]: row["count"] for row in rows}


@pytest.mark.tc("TC-95")
def test_kafka_streaming_bronze_on_silo_checkpoint_restart(spark):
    require_silo()
    _require_kafka()
    suffix = uuid.uuid4().hex
    first_id = f"E-SILO-{suffix}-1"
    second_id = f"E-SILO-{suffix}-2"
    probe = f"s3a://lake/_service_stream_silo_kafka/{suffix}"
    bronze_path = f"{probe}/shipping/bronze/container_events"
    checkpoint = f"{probe}/shipping/_streaming/checkpoints/container_events-bronze"

    _produce([_event(first_id)])
    first = _run_bronze(probe)
    assert first["checkpoint"] == checkpoint
    assert first["bronze_rows"] >= 1
    counts = _event_counts(spark, bronze_path, [first_id])
    assert counts == {first_id: 1}
    store = object_store()
    assert store.has_entries(f"{checkpoint}/offsets")

    _produce([_event(second_id)])
    second = _run_bronze(probe)
    assert second["checkpoint"] == checkpoint
    counts = _event_counts(spark, bronze_path, [first_id, second_id])
    assert counts == {first_id: 1, second_id: 1}
    assert store.has_entries(f"{checkpoint}/offsets")

    # A restart with no new data is a no-op (checkpoint resume, no duplicates).
    time.sleep(1)
    third = _run_bronze(probe)
    assert third["checkpoint"] == checkpoint
    assert _event_counts(spark, bronze_path, [first_id, second_id]) == {
        first_id: 1,
        second_id: 1,
    }
