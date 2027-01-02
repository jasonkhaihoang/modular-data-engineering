# Platform — Ingestion Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-8 | FR-2, AC-2 | ingest splits valid vs contract-breaching rows (null key) | bronze 1 row, quarantine 1 row with `null_key` | `tests/behavior/shell/test_bronze.py::test_ingest_splits_valid_and_quarantine` |
| TC-9 | FR-2, AC-1 | lineage columns on every bronze row | `_ingest_ts` and `_source_file` present; `_source_file` names source | `tests/behavior/shell/test_bronze.py::test_ingest_stamps_lineage` |
| TC-10 | FR-2, AC-1 | routing via TableStore | bronze + quarantine tables written; quarantine carries `source_table`, `rejected_at` | `tests/behavior/shell/test_bronze.py::test_ingest_routing_via_store` |
| TC-11 | FR-2, AC-1 | valid rows preserved (no silent coercion) | valid rows equal input values | `tests/behavior/shell/test_bronze.py::test_ingest_df_equality` |
| TC-12 | FR-5, AC-2 | source contract breach edge cases: invalid LOCODE, missing YAML column (schema drift), unknown contract | invalid LOCODE quarantined; missing column raises `ContractBreach`; unknown contract raises `ValueError` | `tests/contract/test_contracts.py::test_enforce_source_quarantines_bad_locode`, `test_enforce_source_missing_yaml_column_raises`, `test_enforce_source_unknown_contract` |
| TC-13 | FR-5, AC-3 | source gate is YAML-driven (mutation proof) | adding a required column to the contract rejects existing frame without code change | `tests/contract/test_contracts.py::test_yaml_drives_source_gate_without_code_change` |
| TC-62 | FR-17, AC-24 | watermark ingestion: first run ingests all rows; rerun with same source ingests none; rows with newer `updated_at` appended only; late/out-of-order rows handled; bronze append-only; `run_batch_ingest` ingests landed reference Parquet | counts and persisted watermark advance as expected | `tests/behavior/shell/test_watermark_ingest.py::test_watermark_incremental`, `test_late_rows`, `test_batch_ingest_reads_landed_reference` |
| TC-63 | FR-17, FR-4, AC-24 | SCD2 snapshot from watermark source: changed attribute creates a new version; unchanged rows create no new version | new version only for changed key | `tests/behavior/dbt/test_delta_cdf_merge.py::test_scd2_snapshot` |
| TC-100 | FR-17, AC-24 | watermark ingestion rerun after a crash between the bronze, quarantine and watermark commits; rerun with unchanged rejects | every row is in bronze once, each reject is quarantined once, and the watermark catches up | `tests/behavior/shell/test_watermark_ingest.py::test_rerun_after_crash_loads_each_row_once`, `test_rerun_does_not_quarantine_the_same_row_again`, `tests/unit/test_watermark_selection.py::test_split_gives_each_bad_row_one_reason`, `test_select_pending`, `test_rejects_are_compared_by_content_and_reason` |
| TC-102 | FR-5, AC-2 | null, invalid and good values in every shipping and finance source entity, including null `port`, `origin` and `dest`; a rule that evaluates to null | valid plus rejected rows equal the input; each reject carries the reason of its first failed rule; null ports are `invalid_locode` | `tests/unit/test_contract_gate.py::test_each_row_is_valid_or_rejected_once_with_its_first_failed_rule`, `tests/contract/test_contracts.py::test_every_shipping_row_is_valid_or_quarantined`, `tests/contract/test_finance_contracts.py::test_every_finance_row_is_valid_or_quarantined` |
