# Platform — Serving Spec

**Status:** draft · shared across domains

## 1. Goal

Expose every domain's medallion tables through one shared catalog and SQL query layer: Unity Catalog OSS for table metadata, Trino for SQL and DBeaver.

## 2. Requirements

- **FR-10 Shared catalog + query layer:** Unity Catalog OSS holds every domain's bronze/silver/gold tables as `<domain>_<env>.<layer>.<entity>` — catalog = domain × environment (`shipping_dev`, `shipping_test`, `shipping_prod`, `finance_dev`, `finance_test`, `finance_prod`; local dev = `*_dev`), schema = `bronze|silver|gold`, table = entity. Trino (Delta Lake connector on `localhost:8081`) exposes one catalog per `<domain>_<env>` and serves the domain gold Delta tables under the same `<domain>_<env>.gold.*` names for SQL and DBeaver.

## 3. Acceptance

- **AC-12 UC catalog:** every domain's pipeline (`make run`, `make run-finance`) registers all bronze/silver/gold tables in Unity Catalog under catalog `<domain>_dev` and schemas `bronze|silver|gold` with file locations; Spark reads every table back by three-part name.
- **AC-13 Trino query path:** `SELECT count(*) FROM shipping_dev.gold.port_performance` (and the finance products under `finance_dev.gold.*`) via Trino matches the pipeline gold row count; spot-checks return sane bounds (shipping: dwell ≥ 0, on-time % ∈ [0, 100], TEU > 0; finance: amounts ≥ 0, utilization %/discrepancy rate % ∈ [0, 100]).

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-26 | FR-10, AC-12 | logical name + column metadata mapping | `uc_name` maps to `<domain>_<env>.<layer>.<entity>`; column defs include position/type_json | `tests/unit/test_uc.py::test_uc_name_mapping`, `test_uc_column_defs_have_positions` |
| TC-27 | FR-10, AC-12 | write registers EXTERNAL DELTA table with file location | table listed in UC under `shipping_dev` with DELTA format + `file://` location | `tests/unit/test_uc.py::test_uc_tables_registered_with_managed_locations` |
| TC-28 | FR-10, AC-12 | Spark three-part read in UC-configured session | count returned by `shipping_dev.gold.uc_probe` | `tests/unit/test_uc.py::test_uc_spark_reads_three_part_name` |
| TC-29 | FR-10, AC-13 | Trino count parity across all 3 shipping gold products | Trino count == lake count for each product | `tests/unit/test_trino.py::test_trino_count_matches_lake` |
| TC-30 | FR-10, AC-13 | Trino gold bounds spot check | zero rows violate dwell ≥ 0, on-time ∈ [0,100], TEU > 0 | `tests/unit/test_trino.py::test_trino_gold_spot_checks` |
