# Platform — Ingestion Spec

**Status:** draft · shared across domains

## 1. Goal

Move raw source data into bronze for every domain through one shared shell: contract gate, lineage stamps, immutable append, quarantine rejects.

## 2. Scope

In: raw Parquet/CSV → bronze Delta; source contract enforcement; quarantine routing.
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

- **FR-2 Bronze ingest (Python):** `read → validate presence/schema → write` Delta + `_ingest_ts`, `_source_file`. No business logic in bronze.
- Source contracts (ODCS YAML, FR-5) drive the gate without code changes.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-8 | FR-2, AC-2 | ingest splits valid vs contract-breaching rows (null key) | bronze 1 row, quarantine 1 row with `null_key` | `tests/unit/test_bronze.py::test_ingest_splits_valid_and_quarantine` |
| TC-9 | FR-2, AC-1 | lineage columns on every bronze row | `_ingest_ts` and `_source_file` present; `_source_file` names source | `tests/unit/test_bronze.py::test_ingest_stamps_lineage` |
| TC-10 | FR-2, AC-1 | routing via TableStore | bronze + quarantine tables written; quarantine carries `source_table`, `rejected_at` | `tests/unit/test_bronze.py::test_ingest_routing_via_store` |
| TC-11 | FR-2, AC-1 | valid rows preserved (no silent coercion) | valid rows equal input values | `tests/unit/test_bronze.py::test_ingest_df_equality` |
| TC-12 | FR-5, AC-2 | source contract breach edge cases: invalid LOCODE, missing YAML column (schema drift), unknown contract | invalid LOCODE quarantined; missing column raises `ContractBreach`; unknown contract raises `ValueError` | `tests/contract/test_contracts.py::test_enforce_source_quarantines_bad_locode`, `test_enforce_source_missing_yaml_column_raises`, `test_enforce_source_unknown_contract` |
| TC-13 | FR-5, AC-3 | source gate is YAML-driven (mutation proof) | adding a required column to the contract rejects existing frame without code change | `tests/contract/test_contracts.py::test_yaml_drives_source_gate_without_code_change` |
