"""CDC transport and schema gate: topics, Avro schemas, Schema Registry, producer gate.

Wire contract for Postgres OLTP → Debezium → Kafka → Spark bronze:

- one topic per source table: ``<domain>.<entity>.cdc`` (default 3 partitions)
- message key = natural key columns (canonical JSON list, null-safe)
- Avro value (Debezium envelope) with a Confluent-compatible Schema Registry
  (Apicurio ccompat API), backward-compatible evolution
- the domain ODCS source contract is the source of truth for the row schema;
  the producer structural gate refuses to publish non-conforming payloads
"""

from data_platform.cdc.producer import (
    CdcProducer,
    CdcRecord,
    KafkaPublisher,
    StructuralGateError,
)
from data_platform.cdc.registry import (
    IncompatibleSchema,
    SchemaRegistryClient,
    SchemaRegistryError,
)
from data_platform.cdc.schema import (
    CompatibilityError,
    alignment_errors,
    avro_schema_from_odcs,
    compatibility_errors,
    debezium_envelope_schema,
    decode_confluent,
    decode_value,
    encode_confluent,
    encode_value,
    is_backward_compatible,
    row_avro_schema,
    row_fields_from_schema,
    validate_record,
)
from data_platform.cdc.topics import (
    DEFAULT_PARTITIONS,
    TopicSpec,
    ensure_topics,
    describe_topics,
    kafka_available,
    topic_catalog,
    topic_name,
)

__all__ = [
    "CdcProducer",
    "CdcRecord",
    "CompatibilityError",
    "DEFAULT_PARTITIONS",
    "IncompatibleSchema",
    "KafkaPublisher",
    "SchemaRegistryClient",
    "SchemaRegistryError",
    "StructuralGateError",
    "TopicSpec",
    "alignment_errors",
    "avro_schema_from_odcs",
    "compatibility_errors",
    "debezium_envelope_schema",
    "decode_confluent",
    "decode_value",
    "describe_topics",
    "encode_confluent",
    "encode_value",
    "ensure_topics",
    "is_backward_compatible",
    "kafka_available",
    "row_avro_schema",
    "row_fields_from_schema",
    "topic_catalog",
    "topic_name",
    "validate_record",
]
