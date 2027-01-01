# Platform — Transformation Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-14 | FR-4, AC-1 | dbt silver/gold models: SQL executes on tiny Delta fixtures, materialized as Delta, dbt tests pass | silver/gold Delta tables materialized on fixtures; model rows match expectations; dbt schema/singular tests pass | `tests/behavior/dbt/test_shipping_silver.py::test_silver_models_sql`, `tests/behavior/dbt/test_shipping_gold.py::test_gold_models_sql`, `tests/behavior/dbt/test_finance_silver.py::test_finance_dbt_schema_tests_pass`, `tests/behavior/dbt/test_finance_gold.py::test_run_lc_exposure` |
| TC-15 | FR-8, AC-8 | parameterized SQL (`:arg`) binding | threshold filter returns expected rows | `tests/behavior/seam/test_io.py::test_parameterized_sql` |
| TC-16 | FR-8, AC-8 | Delta writer/reader roundtrip primitive | rows match after roundtrip | `tests/behavior/seam/test_io.py::test_delta_roundtrip` |
| TC-17 | FR-5, AC-3 | shipping's 5 ODCS contracts: apiVersion, required sections, unique IDs | 5 contracts pass; IDs unique | `tests/contract/test_contracts.py::test_contract_parses_with_required_sections`, `test_contract_ids_unique` |
| TC-18 | FR-5, AC-3 | product gate: valid passes; missing column, negative TEU, unknown contract raise; YAML mutation rejects without code change | `ContractBreach` / `ValueError` raised | `tests/contract/test_contracts.py::test_assert_product_ok_and_missing_column`, `test_assert_product_rejects_negative_teu`, `test_assert_product_unknown_contract`, `test_yaml_drives_product_gate_without_code_change` |
| TC-19 | FR-6, AC-1, AC-2 | reject paths asserted for every transform (reason codes + counts), not happy-path only | ingestion/streaming suites + dbt quarantine tests assert reject reasons | `tests/behavior/shell/test_bronze.py`, `tests/behavior/dbt/test_shipping_silver.py::test_quarantine_models`, `tests/behavior/shell/test_streaming_ingest.py` |
| TC-20 | FR-8, AC-8 | TableStore seam adapters: memory roundtrip, namespace isolation, append/overwrite, merge upsert, duplicate-key rejection; delta roundtrip/merge upsert; `register` on both adapters rejects a missing table and writes no data | adapter behaviour matches contract | `tests/behavior/seam/test_store.py` |
| TC-54 | FR-4, AC-1 | dbt incremental silver/gold model reads only the upstream Delta CDF version window; rerun is idempotent; full refresh rebuilds; additive model-schema changes rebuild from the full upstream snapshot | changed rows processed; no duplicate rows on rerun; full refresh matches; missing columns are rebuilt with current model schema/rows | `tests/behavior/dbt/test_delta_cdf_merge.py::test_incremental_cdf_window`, `test_rerun_idempotent`, `test_full_refresh`, `test_schema_change_rebuilds_destination` |
| TC-55 | FR-4, FR-6, AC-2 | dbt quarantine/reject models route bad rows with reason codes; dbt schema tests fail on breach | quarantine rows carry reason codes; dbt tests pass/fail appropriately | `tests/behavior/dbt/test_shipping_silver.py::test_quarantine_models`, `tests/behavior/dbt/test_shipping_gold.py::test_dbt_schema_tests_pass`, `test_dbt_schema_tests_fail_on_mutation` |
