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

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-21 | FR-7, AC-4, AC-5 | full pipeline run through shared stage code path (shipping) | all 3 gold frames non-empty | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_end_to_end` |
| TC-22 | FR-9, AC-10 | DAG topology (shipping) | five tasks exist in order: generate → bronze → silver → gold → verify | `tests/unit/test_dag.py::test_dag_defines_five_ordered_tasks` |
| TC-23 | FR-9, AC-10 | DAG-to-pipeline binding (shipping) | every task maps to a matching `pipeline.py` callable | `tests/unit/test_dag.py::test_dag_tasks_map_to_pipeline_callables` |
| TC-24 | FR-7, AC-11 | `run_verify` parity/quality check (shipping) | reports row counts + sanity booleans; all ok | `tests/behavior/shell/test_verify.py::test_run_verify_all_ok` |
| TC-25 | FR-7, AC-11 | empty-gold edge (shipping) | `run_verify` flags zero gold rows | `tests/behavior/shell/test_verify.py::test_run_verify_flags_empty_gold` |
