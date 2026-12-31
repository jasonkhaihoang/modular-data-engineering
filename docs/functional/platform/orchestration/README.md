# Platform — Orchestration Spec

**Status:** draft · shared across domains

## 1. Goal

Run the domain pipelines reliably: one local pipeline command per domain and an Airflow DAG per domain that triggers ingestion, dbt batch models, streaming checks and verify.

## 2. Requirements

- **FR-7 Pipeline:** one command per domain (`make run-shipping` / `python -m shipping.pipeline`; `make run-finance` / `python -m finance.pipeline`) runs the production-shaped domain batch pipeline: batch reference ingest (where a domain has reference sources) → dbt silver → dbt gold → verify. Seeded local demos use explicit `make demo-shipping`/`make demo-finance` (or `--demo`) test/demo paths, never the production batch path. dbt reaches the Spark Thrift Server through `data_platform.batch` (auto-starts a local server or reuses the Compose `spark-thriftserver` service); `make thriftserver`, `make dbt-silver`, `make dbt-gold`, `make dbt-build`, `make dbt-test` expose the same shells for local dev.
- **FR-9 Orchestration (Airflow):** two batch DAGs per domain: `<domain>_batch_ingest` (batch reference/watermark ingestion only) and `<domain>_batch_transform` (dbt silver → dbt gold → verify). Streaming runs as independent `<domain>_stream_ingest` and `<domain>_stream_transform` services, not Airflow tasks; CDC bootstrap is one-time deployment/setup tooling, not a recurring DAG task. Airflow triggers dbt (`dbt run`/`dbt test`) against the Spark Thrift Server; it never executes Spark itself. Airflow DAG tasks use the env-configured lake root (`LAKE_ROOT`, Silo `s3a://lake` in dev/qa/prod) and the configured Unity Catalog serving path (`UNITY_CATALOG_URL`, `<domain>_<env>`), with no hardcoded local `data/lake` wiring in dev/qa/prod Compose config. Local deploy via Docker Compose (scheduler + webserver + metadata DB + `spark-thriftserver`), repo `src/`/dbt mounted so DAGs import domain packages directly.

## 3. Acceptance

- **AC-4 End-to-end run:** a production-shaped domain pipeline command (`make run-shipping` for shipping, `make run-finance` for finance) completes batch reference ingest (if applicable) → dbt silver → dbt gold locally; seeded demo runs use the explicit demo targets.
- **AC-10 DAG definition and callable binding:** each domain defines `dags/<domain>_batch_ingest.py` (`<domain>_batch_ingest`) and `dags/<domain>_batch_transform.py` (`<domain>_batch_transform`). The ingest DAG contains no seed, CDC-bronze, or streaming-health tasks; the transform DAG defines `silver → gold → verify` and binds to `run_silver`, `run_gold`, `run_verify`. DAG tasks use the configured Silo lake root and UC catalog path; Compose carries no local `data/lake` wiring. Live `docker compose up` + triggered Airflow DAG execution is a runbook/manual smoke (`docs/runbooks/orchestration-airflow-smoke.md`), with a skippable service-backed Airflow Silo runtime test.
- **AC-11 DAG output parity via shared callables:** DAG stage tasks call the same domain `pipeline.py` callables as the local batch pipeline, so a DAG run reuses the same batch-ingest/transform/verify contracts (`run_verify` reports row counts and sanity bounds and flags zero gold rows). Live DAG-run output parity against the local pipeline output is a runbook/manual smoke, not a pytest assertion.
- **AC-32 M5 minimal operations baseline:** streaming services expose heartbeat/checkpoint health status for Grafana monitoring; freshness/quarantine checks are available; `.env.example` contains secret names only with no committed values; retention/vacuum policy and the single-replica streaming restart runbook are documented. Full lineage, alert routing, backup/DR and maintenance automation remain M6.
