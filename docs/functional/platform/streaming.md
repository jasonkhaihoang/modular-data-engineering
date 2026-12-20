# Platform — Streaming Spec

**Status:** draft · shared across domains

## 1. Goal

Deliver selective near-real-time products on Spark Structured Streaming from CDC (Postgres → Debezium → Kafka → Spark) and Delta Change Data Feed. Batch remains the default path; streaming writes only dedicated `*_rt` products.

## 2. Requirements

- **FR-14 CDC transport (Kafka):** Postgres OLTP per domain → Debezium/Kafka Connect → Kafka KRaft. One topic per source table `<domain>.<entity>.cdc`; message key = natural key; default 3 partitions per topic (configurable). Avro value with Schema Registry (Apicurio, Confluent-compatible API), backward compatibility; the domain ODCS source contract aligns with the registered Avro schema; the producer-side structural gate prevents non-conforming payloads from entering Kafka.
- **FR-15 Streaming bronze ingestion (Spark Structured Streaming):** micro-batch trigger 5 minutes reads Kafka (Avro), applies the contract gate as a safety net, appends valid records to bronze Delta with `delta.enableChangeDataFeed=true`; poison/deserialization/contract breaches go to bronze quarantine with a reason code; checkpoints give an exactly-once effect into Delta and replay from offsets is idempotent.
- **FR-16 Near-real-time products (Delta CDF → Spark Structured Streaming):** selected products read Delta CDF (`readChangeFeed=true`) from bronze/silver for the unprocessed version window, transform with SQL inside `foreachBatch`, and MERGE into dedicated **native Iceberg** `gold_*_rt` tables via the UC Iceberg REST catalog (default trigger 30 minutes, configurable per product 1–50 minutes) with idempotent natural-key MERGE — no UniForm async conversion lag. Streaming writes only `*_rt` tables (single-writer rule); standard silver/gold stay batch dbt (Delta, with UniForm on standard gold). Near-real-time candidates: `gold_port_performance_rt`, `gold_document_discrepancies_rt`.
- **Testing:** streaming transforms are pure `DataFrame → DataFrame` micro-batch functions tested with Delta CDF fixtures at fixed versions and temp Delta sinks (no Kafka needed); a live Kafka CDC smoke test skips when services are down; streaming fake-world is deterministic.

## 3. Acceptance

- **AC-21 CDC transport & schema gate:** one topic per source table (default 3 partitions, key = natural key), Avro + Schema Registry; ODCS ↔ Avro alignment test passes; structurally invalid or incompatible payloads are blocked at the producer and never published.
- **AC-22 Streaming bronze ingest:** Spark Structured Streaming micro-batch appends valid Kafka records to bronze with CDF enabled, quarantines poison/contract breaches with reason codes, and resumes idempotently from checkpoints.
- **AC-23 Near-real-time products & single writer:** Delta CDF micro-batch produces selected `gold_*_rt` products as **native Iceberg** tables via UC Iceberg REST (default 30-minute trigger, configurable 1–50 min) with idempotent natural-key MERGE; no UniForm lag; streaming never writes standard silver/gold tables.
- **AC-25 Streaming test harness:** streaming fake-world tests using Delta CDF fixtures at fixed versions are deterministic and need no external services; live Kafka CDC tests skip when services are down.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-56 | FR-14, AC-21 | ODCS source contract ↔ Avro schema alignment; incompatible schema evolution rejected; structural breach never published | alignment test passes; incompatible/breach rejected | `tests/contract/test_avro_contracts.py::test_odcs_avro_alignment`, `test_incompatible_schema_rejected` |
| TC-57 | FR-14, AC-21 | Kafka topic shape: one topic per source table, 3 partitions default, natural-key key ordering, Avro roundtrip; live smoke skips when Kafka absent | topic metadata and roundtrip as specified; skip cleanly | `tests/unit/test_kafka_cdc.py::test_topic_partitions_and_avro_roundtrip` |
| TC-58 | FR-15, AC-22 | streaming bronze micro-batch: valid records appended to bronze with CDF enabled; poison/contract breach quarantined; checkpoint replay idempotent | CDF enabled; quarantine reason codes; no duplicates on replay | `tests/unit/test_streaming_ingest.py::test_micro_batch_gate_and_quarantine`, `tests/pipeline/test_streaming_fake_world.py::test_bronze_cdf_replay_idempotent` |
| TC-59 | FR-16, AC-23 | RT micro-batch from Delta CDF: SQL transform in `foreachBatch`; native Iceberg sink via UC Iceberg REST; natural-key MERGE idempotent; only selected `*_rt` written; trigger bounds | expected rows; rerun no duplicates; standard gold untouched; 30 min default / 1–50 range enforced | `tests/unit/test_streaming_rt.py::test_cdf_micro_batch_transform`, `test_native_iceberg_sink`, `test_trigger_config`, `test_single_writer_ownership` |
| TC-60 | FR-16, AC-23 | RT candidates: `gold_port_performance_rt`, `gold_document_discrepancies_rt` native Iceberg from CDF fixtures | non-empty and sane bounds from fixture changes; Trino-readable via UC Iceberg REST | `tests/pipeline/test_streaming_fake_world.py::test_rt_examples` |
| TC-61 | FR-15, FR-16, AC-22, AC-23, AC-25 | streaming fake-world determinism: Delta CDF fixtures at fixed versions → equal outputs; no external services | deterministic frames; temp Delta only | `tests/pipeline/test_streaming_fake_world.py::test_streaming_fake_world_deterministic` |
