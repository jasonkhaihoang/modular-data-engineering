# Platform — Serving Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-26 | FR-10, AC-12 | logical name + column metadata mapping | `uc_name` maps to `<domain>_<env>.<layer>.<entity>`; column defs include position/type_json | `tests/unit/test_uc.py::test_uc_name_mapping`, `test_uc_column_defs_have_positions` |
| TC-27 | FR-10, AC-12 | write/MERGE registers table in UC; standard gold dbt projects carry UniForm metadata properties; RT gold sink is native Iceberg | probe tables listed under `<domain>_dev` as DELTA; standard-gold dbt projects set UniForm properties; RT sink config is native Iceberg without UniForm props | `tests/behavior/service/test_uc.py::test_uc_tables_registered_with_managed_locations`, `tests/behavior/seam/test_store.py::test_delta_store_merge_registers_in_catalog`, `tests/unit/test_streaming_rt.py::test_native_iceberg_sink`, `test_rt_native_iceberg_no_uniform_lag` |
| TC-28 | FR-10, AC-12 | Spark three-part read in UC-configured session | count returned by `shipping_dev.gold.uc_probe` | `tests/behavior/service/test_uc.py::test_uc_spark_reads_three_part_name` |
| TC-29 | FR-10, AC-13 | Trino count parity across the 3 shipping standard gold products | Trino count == lake count for each shipping gold product (finance count parity is covered in the finance domain coverage) | `tests/behavior/service/test_trino.py::test_trino_count_matches_lake` |
| TC-30 | FR-10, AC-13 | Trino gold bounds spot check | zero rows violate dwell ≥ 0, on-time ∈ [0,100], TEU > 0 | `tests/behavior/service/test_trino.py::test_trino_gold_spot_checks` |
| TC-64 | FR-10, AC-26 | Trino serving catalogs use read-only UC Iceberg REST with no standing object-store keys; UC Iceberg REST lists standard gold and Trino reads it | `iceberg.catalog.type=rest`, UC REST URI, `iceberg.security=read_only`, `fs.local.enabled=true`, no access/secret keys; `shipping_dev.gold.*` listed via UC Iceberg REST and readable by Trino | `tests/unit/test_trino.py::test_trino_config_uses_uc_iceberg_rest`, `test_trino_config_has_no_static_s3_keys`, `tests/unit/test_uniform_gate.py::test_uniform_gate_trino_config_has_no_standing_keys`, `tests/behavior/service/test_trino.py::test_trino_reads_via_uc_iceberg_rest` |
| TC-65 | FR-10, AC-26 | Entra ID auth env config is secret-free (OIDC server/Spark/Trino properties derived from env); serving catalog configs are read-only with no standing keys (live UC token denial / Trino write rejection are M5/ADR limitations) | env-derived OIDC config shapes match and carry no secrets; catalogs set `iceberg.security=read_only` and no access/secret keys | `tests/unit/test_auth.py::test_entra_endpoints`, `test_uc_server_env_has_oidc_without_secrets`, `test_spark_catalog_conf_m2m_oauth_exchange`, `test_trino_oidc_properties_placeholders`, `tests/unit/test_serving_auth.py::test_serving_catalogs_read_only_without_static_keys` |
| TC-66 | FR-10, AC-26 | freshness helper reports Delta-vs-sidecar lag for standard gold; `*_rt` gold is native Iceberg with no UniForm conversion step (live Trino conversion freshness is an M5/ADR limitation) | `uc.uniform_freshness` reports `delta_version`/`iceberg_delta_version`/`lag` from metadata; RT sink format is native Iceberg without UniForm props | `tests/unit/test_trino.py::test_uniform_freshness_reports_sidecar_lag`, `tests/unit/test_streaming_rt.py::test_rt_native_iceberg_no_uniform_lag` |
