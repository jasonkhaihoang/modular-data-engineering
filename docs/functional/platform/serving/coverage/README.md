# Platform — Serving Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-26 | FR-10, AC-12 | logical name + column metadata mapping | `uc_name` maps to `<domain>_<env>.<layer>.<entity>`; column defs include position/type_json | `tests/unit/test_uc.py::test_uc_name_mapping`, `test_uc_column_defs_have_positions` |
| TC-27 | FR-10, AC-12 | write registers table in UC; standard gold carries UniForm metadata; RT gold is native Iceberg | table listed under `<domain>_dev`; UniForm props present on gold; Iceberg RT listed | `tests/behavior/service/test_uc.py::test_uc_tables_registered_with_managed_locations`, `tests/unit/test_streaming_rt.py::test_native_iceberg_sink`, `test_rt_native_iceberg_no_uniform_lag` |
| TC-28 | FR-10, AC-12 | Spark three-part read in UC-configured session | count returned by `shipping_dev.gold.uc_probe` | `tests/behavior/service/test_uc.py::test_uc_spark_reads_three_part_name` |
| TC-29 | FR-10, AC-13 | Trino count parity across all 3 shipping gold products (+ finance, + `*_rt`) | Trino count == lake count for each product | `tests/behavior/service/test_trino.py::test_trino_count_matches_lake` |
| TC-30 | FR-10, AC-13 | Trino gold bounds spot check | zero rows violate dwell ≥ 0, on-time ∈ [0,100], TEU > 0 | `tests/behavior/service/test_trino.py::test_trino_gold_spot_checks` |
| TC-64 | FR-10, AC-26 | UC Iceberg REST lists UniForm standard gold (and native Iceberg `*_rt` when streaming lands); Trino reads via Iceberg REST, read-only, with no standing MinIO access keys | Trino config uses Iceberg REST (+ `vended-credentials-enabled` on MinIO/S3 target); no standing MinIO access keys in Trino config; counts match | `tests/unit/test_trino.py::test_trino_config_uses_uc_iceberg_rest`, `test_trino_config_has_no_static_s3_keys`, `tests/behavior/service/test_trino.py::test_trino_reads_via_uc_iceberg_rest` |
| TC-65 | FR-10, AC-26 | auth edge: unauthorized/absent token denied; read-only Trino rejects DDL/DML | unauthorized error; read-only error on CREATE/INSERT | `tests/unit/test_serving_auth.py::test_serving_catalogs_read_only_without_static_keys`, `tests/behavior/service/test_serving_auth.py::test_unauthenticated_denied`, `test_read_only_enforced` |
| TC-66 | FR-10, AC-26 | UniForm freshness: standard gold Trino read reflects latest Delta commit only after `converted_delta_version` catches up; `*_rt` native Iceberg has no UniForm conversion lag | freshness check reports lag; RT read reflects latest Iceberg snapshot | `tests/unit/test_trino.py::test_uniform_freshness_reports_sidecar_lag`, `tests/behavior/service/test_trino.py::test_uniform_conversion_freshness`, `tests/unit/test_streaming_rt.py::test_rt_native_iceberg_no_uniform_lag` |
