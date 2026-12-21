"""Producer-side structural gate: validate → key → Avro encode → publish.

The gate runs *before* the transport: a payload that violates the registered
Avro row schema (missing required field, null in a non-null field, wrong type,
unknown field) raises ``StructuralGateError`` and is never handed to Kafka.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable, Protocol

from data_platform.cdc.schema import (
    avro_schema_from_odcs,
    encode_confluent,
    row_avro_schema,
    validate_record,
)
from data_platform.cdc.topics import TopicSpec


class StructuralGateError(ValueError):
    """Payload does not conform to the registered Avro schema; nothing was published."""

    def __init__(self, topic: str, errors: list[str]):
        self.topic = topic
        self.errors = list(errors)
        super().__init__(f"{topic}: structural gate rejected payload {self.errors}")


class Publisher(Protocol):
    def send(self, topic: str, key: bytes, value: bytes) -> None: ...


class KafkaPublisher:
    """Thin confluent-kafka producer adapter (live path only)."""

    def __init__(self, bootstrap_servers: str = "localhost:9092", **conf):
        from confluent_kafka import Producer  # live dependency

        self._producer = Producer({"bootstrap.servers": bootstrap_servers, **conf})

    def send(self, topic: str, key: bytes, value: bytes) -> None:
        self._producer.produce(topic, key=key, value=value)
        self._producer.flush(10)


@dataclass(frozen=True)
class CdcRecord:
    topic: str
    key: bytes
    value: bytes
    schema_id: int


class CdcProducer:
    """Structural gate + Avro encoder + publisher for one source table topic."""

    def __init__(
        self,
        spec: TopicSpec,
        contract: dict,
        schema_id: int,
        publisher: Publisher,
        *,
        row_schema: dict | None = None,
        envelope_schema: dict | None = None,
        clock: Callable[[], int] | None = None,
    ):
        self.spec = spec
        self.contract = contract
        self.schema_id = int(schema_id)
        self.publisher = publisher
        self.row_schema = row_schema or row_avro_schema(
            contract, spec.entity, namespace=spec.domain
        )
        self.envelope_schema = envelope_schema or avro_schema_from_odcs(
            contract, spec.entity, namespace=spec.domain
        )
        self._clock = clock or (lambda: int(time.time() * 1000))

    def build(self, row: dict, *, op: str = "c", before: dict | None = None, ts_ms: int | None = None) -> CdcRecord:
        errors = validate_record(row, self.row_schema)
        if errors:
            raise StructuralGateError(self.spec.name, errors)
        if before is not None:
            before_errors = validate_record(before, self.row_schema)
            if before_errors:
                raise StructuralGateError(
                    self.spec.name, [f"before.{e}" for e in before_errors]
                )
        envelope = {
            "before": before,
            "after": row,
            "source": {
                "db": self.spec.domain,
                "schema": "public",
                "table": self.spec.entity,
                "lsn": None,
                "ts_ms": ts_ms or self._clock(),
            },
            "op": op,
            "ts_ms": ts_ms or self._clock(),
        }
        value = encode_confluent(self.envelope_schema, self.schema_id, envelope)
        return CdcRecord(
            topic=self.spec.name,
            key=self.spec.key_bytes(row),
            value=value,
            schema_id=self.schema_id,
        )

    def publish(self, row: dict, *, op: str = "c", before: dict | None = None, ts_ms: int | None = None) -> CdcRecord:
        """Gate and publish one row; invalid payloads raise and are not published."""
        record = self.build(row, op=op, before=before, ts_ms=ts_ms)
        self.publisher.send(record.topic, record.key, record.value)
        return record

    def publish_many(
        self, rows: list[dict], *, op: str = "c", ts_ms: int | None = None
    ) -> tuple[list[CdcRecord], list[tuple[dict, list[str]]]]:
        """Publish valid rows; route structural breaches to a reject list (unpublished)."""
        published: list[CdcRecord] = []
        rejected: list[tuple[dict, list[str]]] = []
        for row in rows:
            try:
                published.append(self.publish(row, op=op, ts_ms=ts_ms))
            except StructuralGateError as exc:
                rejected.append((row, exc.errors))
        return published, rejected
