# Platform — Ingestion Spec

**Status:** draft · shared across domains

## 1. Goal

Move raw source data into bronze for every domain: batch shell, CDC streaming (see streaming spec), and watermark ingestion for non-CDC reference sources — contract gate, lineage stamps, immutable append, quarantine rejects.

## 2. Scope

In: raw Parquet/CSV → bronze Delta (batch); CDC Kafka → bronze streaming (FR-14/FR-15); watermark ingestion of non-CDC reference sources (FR-17); source contract enforcement; quarantine routing.
Out: business cleaning rules (owned by each domain spec, e.g. shipping FR-3).

## 3. Flow

```mermaid
flowchart LR
    RAW[raw_* DataFrame] --> ING[ingest shell]
    ING --> GATE{enforce_source<br/>ODCS contract}
    GATE -- valid --> BR[(bronze_* append<br/>+ _ingest_ts, _source_file)]
    GATE -- breach --> Q[(bronze_*_quarantine append<br/>reason_code)]
```

One shell per layer, never per entity: `ingest(store, name, read_fn, contract)`.

## 4. Requirements

- **FR-2 Bronze ingest (batch shell):** `read → validate presence/schema → write` Delta + `_ingest_ts`, `_source_file`. No business logic in bronze.
- **FR-17 Watermark ingestion (non-CDC reference sources):** sources without CDC (e.g. shipping CPPI CSV) carry an `updated_at` column and are ingested by a batch PySpark/Python job that appends only rows with `updated_at` newer than the persisted watermark into bronze append-only, then advances the watermark; reruns are idempotent; dbt SCD2 snapshots over the resulting snapshots still produce SCD2 dimensions (coarser than CDC).
- Source contracts (ODCS YAML, FR-5) drive the gate without code changes.

## 5. Acceptance

- **AC-24 Watermark ingestion:** non-CDC reference sources ingest only rows newer than the persisted `updated_at` watermark into bronze append-only; reruns with no new data append nothing; dbt SCD2 snapshots produce SCD2 dimensions from the snapshots.

## 4.1 Implementation notes (M3, ticket #30)

- **Watermark ingestion:** `data_platform.watermark.ingest_watermark` reads the domain source contract gate first, parses `updated_at` (invalid/null → quarantine `bad_watermark`), appends rows with `updated_at > watermark` to `bronze_<name>` append-only, also admits late rows whose natural key is not yet in bronze (idempotent: a rerun finds the key and appends nothing), and persists the high-water mark in `control.watermark_<name>` (`control_watermark_<name>` in the TableStore). A rerun with no new data appends nothing and leaves the watermark unchanged. Shipping's reference source (`source_cppi`) carries `updated_at`; `run_bronze` routes `cppi` through the watermark shell and `silver_port_reference_history` is a dbt SCD2 snapshot (`delta_scd2`) over `bronze.cppi`.
- **Bronze CDC:** see `streaming.md` §4 — streaming owns the CDC bronze tables; batch ingestion owns snapshot/reference bronze; no table has two writers.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-8 | FR-2, AC-2 | ingest splits valid vs contract-breaching rows (null key) | bronze 1 row, quarantine 1 row with `null_key` | `tests/behavior/shell/test_bronze.py::test_ingest_splits_valid_and_quarantine` |
| TC-9 | FR-2, AC-1 | lineage columns on every bronze row | `_ingest_ts` and `_source_file` present; `_source_file` names source | `tests/behavior/shell/test_bronze.py::test_ingest_stamps_lineage` |
| TC-10 | FR-2, AC-1 | routing via TableStore | bronze + quarantine tables written; quarantine carries `source_table`, `rejected_at` | `tests/behavior/shell/test_bronze.py::test_ingest_routing_via_store` |
| TC-11 | FR-2, AC-1 | valid rows preserved (no silent coercion) | valid rows equal input values | `tests/behavior/shell/test_bronze.py::test_ingest_df_equality` |
| TC-12 | FR-5, AC-2 | source contract breach edge cases: invalid LOCODE, missing YAML column (schema drift), unknown contract | invalid LOCODE quarantined; missing column raises `ContractBreach`; unknown contract raises `ValueError` | `tests/contract/test_contracts.py::test_enforce_source_quarantines_bad_locode`, `test_enforce_source_missing_yaml_column_raises`, `test_enforce_source_unknown_contract` |
| TC-13 | FR-5, AC-3 | source gate is YAML-driven (mutation proof) | adding a required column to the contract rejects existing frame without code change | `tests/contract/test_contracts.py::test_yaml_drives_source_gate_without_code_change` |
| TC-62 | FR-17, AC-24 | watermark ingestion: first run ingests all rows; rerun with same source ingests none; rows with newer `updated_at` appended only; late/out-of-order rows handled; bronze append-only | counts and persisted watermark advance as expected | `tests/behavior/shell/test_watermark_ingest.py::test_watermark_incremental`, `test_late_rows` |
| TC-63 | FR-17, FR-4, AC-24 | SCD2 snapshot from watermark source: changed attribute creates a new version; unchanged rows create no new version | new version only for changed key | `tests/behavior/dbt/test_delta_cdf_merge.py::test_scd2_snapshot` |
