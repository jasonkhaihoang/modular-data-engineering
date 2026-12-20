# 0003 — Spark Structured Streaming + Kafka CDC + Delta CDF (no Flink)

**Status:** accepted

Near-real-time products need streaming, while batch remains the default path. We want one compute engine (Spark) for both rather than introducing a second engine.

**Decision:** use Apache Spark Structured Streaming micro-batch, not Flink.
- CDC: Postgres OLTP per domain → Debezium/Kafka Connect → Kafka KRaft; one topic per source table (`<domain>.<entity>.cdc`), message key = natural key, default 3 partitions per topic, Avro with a Schema Registry (Apicurio, Confluent-compatible API).
- Kafka → bronze: Spark Structured Streaming micro-batch, 5-minute trigger, appends to bronze Delta append-only with `delta.enableChangeDataFeed=true`; reads are checkpointed.
- Streaming products: Delta CDF (`readChangeFeed=true`) from bronze/silver → Spark Structured Streaming micro-batch → selected `silver_*_rt` / `gold_*_rt` products, default 30-minute trigger configurable per product (1–50 min), `foreachBatch` with idempotent Delta MERGE. Batch dbt owns standard silver/gold; streaming owns only `*_rt` products; single writer per table.
- Non-CDC reference sources (e.g. CPPI CSV): PySpark/Python batch ingestion with watermarking on `updated_at`; SCD2 via dbt snapshots.
- Delivery semantics: Debezium/Kafka at-least-once; exactly-once effect into Delta via checkpointed Kafka offsets + Delta transactions + idempotent natural-key MERGE. Kafka EOS transactions are optional and not required.
- Contracts: Avro + Schema Registry gate structural contract at the producer (payloads that violate the schema are not published). Business-rule constraints on OLTP tables belong to the OLTP application; lakehouse business rules are enforced by dbt data tests and unit tests at silver/gold, with bronze quarantine as a safety net for non-CDC/poison/registry-miss records.

**Considered options:** Apache Flink — dropped to keep one engine (Spark) and one testability seam; Kafka Connect exactly-once source transactions — optional complexity on top of idempotent sinks, not adopted as the requirement.

**Consequences:** Kafka, Schema Registry, Debezium and a Spark Structured Streaming runtime enter the stack; CDF retention and checkpoint storage must be managed (local volume / MinIO / PVC); only selected products are streamed.
