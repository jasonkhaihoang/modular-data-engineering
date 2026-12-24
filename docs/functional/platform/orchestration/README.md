# Platform — Orchestration Spec

**Status:** draft · shared across domains

## 1. Goal

Run the domain pipelines reliably: one local pipeline command per domain and an Airflow DAG per domain that triggers ingestion, dbt batch models, streaming checks and verify.

## 2. Requirements

- **FR-7 Pipeline:** one command per domain (`make run-shipping` / `python -m shipping.pipeline`; `make run-finance` / `python -m finance.pipeline`) runs the domain batch pipeline end to end locally: seed/bronze ingest → dbt silver → dbt gold → verify. dbt reaches the Spark Thrift Server through `data_platform.batch` (auto-starts a local server or reuses the Compose `spark-thriftserver` service); `make thriftserver`, `make dbt-silver`, `make dbt-gold`, `make dbt-build`, `make dbt-test` expose the same shells for local dev.
- **FR-9 Orchestration (Airflow):** one DAG per domain (`shipping`, `finance`) with one task per stage (generate/ingest → dbt silver → dbt gold → verify → streaming health). Airflow triggers dbt (`dbt run`/`dbt test`) against the Spark Thrift Server and manages streaming jobs; it never executes Spark itself. Local deploy via Docker Compose (scheduler + webserver + metadata DB + `spark-thriftserver`), repo `src/`/dbt mounted so DAGs import domain packages directly.

## 3. Acceptance

- **AC-4 End-to-end run:** a domain pipeline command (`make run-shipping` for shipping, `make run-finance` for finance) completes generate/ingest → dbt silver → dbt gold locally and produces bronze/silver/gold Delta tables.
- **AC-10 Airflow DAG green:** `docker compose up` + triggered DAG run for a domain (`shipping` or `finance`) completes generate/ingest → dbt silver → dbt gold → verify with all tasks successful.
- **AC-11 DAG parity:** gold tables produced by a domain's DAG run match its local pipeline output (same seed, same row counts, same sanity bounds).
