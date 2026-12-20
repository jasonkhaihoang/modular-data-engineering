# Platform — Orchestration Spec

**Status:** draft · shared across domains

## 1. Goal

Run the ETL stages reliably: one pipeline command for local runs and an Airflow DAG per domain that calls the same stage callables.

## 2. Requirements

- **FR-7 Pipeline:** one command (`make run` / `python -m shipping_mart.pipeline`) runs generate → bronze → silver → gold end to end locally.
- **FR-9 Orchestration (Airflow):** one DAG (`shipping_mart`) with one task per stage (generate → bronze → silver → gold → verify). Each task invokes the corresponding `pipeline.py` stage callable against `DeltaStore` with local in-process Spark. Airflow handles scheduling and retries; it never executes Spark itself. Local deploy via Docker Compose (scheduler + webserver + metadata DB), repo `src/` mounted so DAGs import `shipping_mart` directly.

## 3. Acceptance

- **AC-4 End-to-end run:** `make run` completes `generate → bronze → silver → gold` locally and produces bronze/silver/gold Delta tables.
- **AC-10 Airflow DAG green:** `docker compose up` + triggered DAG run completes generate → bronze → silver → gold → verify with all tasks successful.
- **AC-11 DAG parity:** gold tables produced by the DAG run match `make run` output (same seed, same row counts, same sanity bounds).

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-21 | FR-7, AC-4, AC-5 | full pipeline run through shared stage code path | all 3 gold frames non-empty | `tests/pipeline/test_fake_world.py::test_fake_world_end_to_end` |
| TC-22 | FR-9, AC-10 | DAG topology | five tasks exist in order: generate → bronze → silver → gold → verify | `tests/unit/test_dag.py::test_dag_defines_five_ordered_tasks` |
| TC-23 | FR-9, AC-10 | DAG-to-pipeline binding | every task maps to a matching `pipeline.py` callable | `tests/unit/test_dag.py::test_dag_tasks_map_to_pipeline_callables` |
| TC-24 | FR-7, AC-11 | `run_verify` parity/quality check | reports row counts + sanity booleans; all ok | `tests/unit/test_verify.py::test_run_verify_all_ok` |
| TC-25 | FR-7, AC-11 | empty-gold edge | `run_verify` flags zero gold rows | `tests/unit/test_verify.py::test_run_verify_flags_empty_gold` |
