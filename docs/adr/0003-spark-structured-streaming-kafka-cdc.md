# 0003 — Spark Structured Streaming + Kafka CDC + Delta CDF (no Flink)

**Status:** accepted

**Context:** Near-real-time products need streaming while batch remains the default path. We want one compute engine (Spark) rather than introducing a second engine.

**Decision:**
- CDC: Postgres OLTP per domain → Debezium/Kafka Connect → Kafka KRaft (`<domain>.<entity>.cdc`, natural-key key, default 3 partitions), Avro + Schema Registry.
- Streaming bronze: Spark Structured Streaming micro-batch (5-minute default; independent `<domain>_stream_ingest` service) decodes Avro, applies the contract safety net, appends valid rows to bronze Delta with CDF, and quarantines rejects; checkpoints + Delta transaction ids give idempotent replay.
- RT products: Delta CDF → Spark Structured Streaming micro-batch (independent `<domain>_stream_transform` service; default 30 min, configurable 1–50) → `foreachBatch` SQL → idempotent natural-key MERGE into native Iceberg `gold_*_rt` tables via UC Iceberg REST. dbt owns standard silver/gold; streaming owns only `*_rt` tables (single writer per table).
- Non-CDC reference sources use watermark ingestion on `updated_at`; SCD2 via dbt snapshots.
- Batch and RT implementations stay separate; shared domain rule constants + deterministic parity fixtures prevent drift (AC-31).

**Considered options:** Apache Flink (dropped to keep one engine/test seam); Kafka Connect exactly-once source transactions (optional complexity on idempotent sinks).

**Consequences:** Kafka, Schema Registry, Debezium and Spark Structured Streaming enter the stack; checkpoints/CDF retention must be managed (local volume / MinIO / PVC); only selected products are streamed. Implementation details and validation evidence live in `docs/functional/platform/streaming/README.md` §4, `docs/functional/platform/ingestion/README.md` §4.1 and `docs/roadmap/roadmap.md`.
