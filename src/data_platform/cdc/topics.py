"""Kafka topic layout for CDC: one topic per source table, natural-key key, 3 partitions default."""

from __future__ import annotations

import json
import socket
from dataclasses import dataclass, field

DEFAULT_PARTITIONS = 3
DEFAULT_REPLICATION_FACTOR = 1
DEFAULT_RETENTION_MS = 7 * 24 * 3600 * 1000

DEFAULT_BOOTSTRAP = "localhost:9092"


def topic_name(domain: str, entity: str) -> str:
    """Canonical CDC topic name: ``<domain>.<entity>.cdc``."""
    if not domain or not entity:
        raise ValueError("domain and entity are required for a CDC topic name")
    return f"{domain}.{entity}.cdc"


def canonical_json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


@dataclass(frozen=True)
class TopicSpec:
    """One CDC topic: natural key columns, partition count and wire subjects."""

    domain: str
    entity: str
    key_columns: tuple[str, ...]
    partitions: int = DEFAULT_PARTITIONS
    replication_factor: int = DEFAULT_REPLICATION_FACTOR
    config: dict[str, str] = field(
        default_factory=lambda: {
            "cleanup.policy": "delete",
            "retention.ms": str(DEFAULT_RETENTION_MS),
        }
    )

    def __post_init__(self) -> None:
        if not self.key_columns:
            raise ValueError(f"topic {self.name} needs natural key columns")
        if self.partitions < 1:
            raise ValueError(f"topic {self.name} partitions must be >= 1")

    @property
    def name(self) -> str:
        return topic_name(self.domain, self.entity)

    @property
    def key_subject(self) -> str:
        return f"{self.name}-key"

    @property
    def value_subject(self) -> str:
        return f"{self.name}-value"

    def key_bytes(self, row: dict) -> bytes:
        """Deterministic wire key built from the natural key columns in order."""
        values = [row.get(column) for column in self.key_columns]
        if any(value is None for value in values):
            raise ValueError(
                f"topic {self.name}: null natural key {dict(zip(self.key_columns, values))}"
            )
        return canonical_json(values).encode("utf-8")


def topic_catalog(domain: str, entities: dict[str, tuple[str, ...]]) -> dict[str, TopicSpec]:
    """Build a domain's topic specs from ``{entity: natural_key_columns}``."""
    return {
        entity: TopicSpec(domain=domain, entity=entity, key_columns=tuple(columns))
        for entity, columns in entities.items()
    }


def _bootstrap_servers(bootstrap: str | None) -> str:
    return bootstrap or DEFAULT_BOOTSTRAP


def kafka_available(bootstrap: str | None = None, timeout: float = 0.75) -> bool:
    """True when a TCP listener answers for the bootstrap server (no Kafka client needed)."""
    first = _bootstrap_servers(bootstrap).split(",")[0].strip()
    host, _, port = first.rpartition(":")
    if not host:
        return False
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except (OSError, ValueError):
        return False


def _admin(bootstrap: str | None):
    from confluent_kafka.admin import AdminClient  # live dependency

    return AdminClient({"bootstrap.servers": _bootstrap_servers(bootstrap)})


def ensure_topics(
    specs: list[TopicSpec], bootstrap: str | None = None, timeout: float = 10.0
) -> dict[str, str]:
    """Create missing topics with their spec'd partitions (idempotent).

    Returns ``{topic: "created" | "exists"}``. Existing topics are left untouched.
    """
    if not specs:
        return {}
    from confluent_kafka.admin import NewTopic

    admin = _admin(bootstrap)
    existing = set(admin.list_topics(timeout=timeout).topics)
    new_topics = {
        spec.name: NewTopic(
            spec.name,
            num_partitions=spec.partitions,
            replication_factor=spec.replication_factor,
            config=dict(spec.config),
        )
        for spec in specs
        if spec.name not in existing
    }
    futures = admin.create_topics(list(new_topics.values())) if new_topics else {}
    result: dict[str, str] = {spec.name: "exists" for spec in specs if spec.name in existing}
    for name, future in futures.items():
        try:
            future.result(timeout=timeout)
            result[name] = "created"
        except Exception as exc:  # TOPIC_ALREADY_EXISTS race is fine
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                result[name] = "exists"
            else:
                raise
    return result


def describe_topics(
    names: list[str], bootstrap: str | None = None, timeout: float = 10.0
) -> dict[str, dict]:
    """Return ``{topic: {"partitions": N, "replication": N}}`` from Kafka metadata."""
    admin = _admin(bootstrap)
    metadata = admin.list_topics(timeout=timeout)
    out: dict[str, dict] = {}
    for name in names:
        topic = metadata.topics.get(name)
        if topic is None or topic.error is not None:
            raise KeyError(f"topic not found: {name}")
        out[name] = {
            "partitions": len(topic.partitions),
            "replication": len(next(iter(topic.partitions.values())).replicas)
            if topic.partitions
            else 0,
        }
    return out
