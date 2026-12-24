# Platform — Orchestration Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-21 | FR-7, AC-4, AC-5 | full pipeline run through shared stage code path (shipping) | all 3 gold frames non-empty | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_end_to_end` |
| TC-22 | FR-9, AC-10 | DAG topology (shipping) | five tasks exist in order: generate → bronze → silver → gold → verify | `tests/unit/test_dag.py::test_dag_defines_five_ordered_tasks` |
| TC-23 | FR-9, AC-10 | DAG-to-pipeline binding (shipping) | every task maps to a matching `pipeline.py` callable | `tests/unit/test_dag.py::test_dag_tasks_map_to_pipeline_callables` |
| TC-24 | FR-7, AC-11 | `run_verify` parity/quality check (shipping) | reports row counts + sanity booleans; all ok | `tests/behavior/shell/test_verify.py::test_run_verify_all_ok` |
| TC-25 | FR-7, AC-11 | empty-gold edge (shipping) | `run_verify` flags zero gold rows | `tests/behavior/shell/test_verify.py::test_run_verify_flags_empty_gold` |
