# Platform — Behavior Harness Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-31 | FH-1, AC-14 | MemoryStore namespace isolation + teardown | same table in another namespace invisible; `drop_namespace` clears state | `tests/behavior/seam/test_store.py::test_memory_roundtrip`, `test_memory_namespace_isolation` |
| TC-32 | FH-2, AC-14 | shell tests per shared shell assert routing | routing (tables, counts, quarantine) asserted for ingest + dbt silver/gold models | `tests/behavior/shell/test_bronze.py::test_ingest_routing_via_store`, `tests/behavior/dbt/test_shipping_silver.py::test_dbt_silver_routing_via_store`, `tests/behavior/dbt/test_shipping_gold.py::test_gold_models_sql` |
| TC-33 | FH-3, FH-4, AC-7, AC-15 | full `run_synthetic` e2e | 3 gold frames non-empty; invariants hold; zero production lake files touched | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_end_to_end`, `test_pipeline_gold_invariants` |
| TC-34 | FH-3, FH-4, AC-15 | stage wiring edge cases | bronze/silver/gold columns line up across stages | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_wiring_schemas_line_up` |
| TC-35 | FH-5, AC-16 | determinism edge: two runs with same seed | frames equal across both runs; production lake unchanged | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_deterministic` |
| TC-36 | FH-6, AC-17, AC-9 | suite budget + fixture isolation | session spark + temp Delta fixtures; unit/contract suite < 5 min; behavior may run longer | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_deterministic` |
