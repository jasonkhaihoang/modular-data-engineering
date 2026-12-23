# Platform — Serving Spec

**Status:** draft · shared across domains

## 1. Goal

Expose every domain's gold tables through one governed catalog and read-only SQL query layer: Unity Catalog OSS is the governance/catalog plane (names, privileges, credential vending), Trino serves SQL to Cube/BI/DBeaver through UC's Iceberg REST catalog.

## 2. Requirements

- **FR-10 Shared catalog + query layer:** Unity Catalog OSS holds every domain's bronze/silver/gold tables as `<domain>_<env>.<layer>.<entity>` — catalog = domain × environment (`shipping_dev`, `shipping_test`, `shipping_prod`, `finance_dev`, `finance_test`, `finance_prod`; local dev = `*_dev`), schema = `bronze|silver|gold`, table = entity.
  - **Trino serving path:** Trino runs read-only (`iceberg.security=read_only`) with the Iceberg connector, one catalog per `<domain>_<env>` (`trino/catalog/<domain>_<env>.properties`), configured against UC's Iceberg REST catalog (`http://unitycatalog:8080/api/2.1/unity-catalog/iceberg`). On the MinIO/S3 target (M5) `iceberg.rest-catalog.vended-credentials-enabled=true` so Trino gets table metadata, privileges and short-lived MinIO/S3 credentials from UC; no standing MinIO keys in Trino. Local dev has no object-store credential vending — Trino reads the mounted `file://` lake with `fs.local.enabled=true` (limitation recorded in ADR 0008).
  - **Standard gold (`gold_*`)** stays Delta with **UniForm** metadata (Delta + Iceberg metadata) so Trino reads it as Iceberg; monitor `converted_delta_version` for async conversion freshness (external-Delta re-publish workaround: see ADR 0008).
  - **Near-real-time gold (`gold_*_rt`)** are **native Iceberg** tables written via UC Iceberg REST (no UniForm async conversion lag); Trino reads them through the same UC Iceberg REST catalog.
  - **Bronze/silver** stay plain Delta (CDF, dbt incremental, streaming sources).
  - **Auth:** Entra ID OIDC — U2M tokens for humans/BI and M2M service principals for Airflow, dbt/Spark, streaming, Trino/Cube; UC authorizes (OPA/Casbin) and vends credentials; Trino passes bearer tokens to UC. BI token propagation (user vs service token) is validated in the serving path.

## 3. Acceptance

- **AC-12 UC catalog:** every domain's pipeline (`make run-shipping`, `make run-finance`) registers all bronze/silver/gold tables in Unity Catalog under catalog `<domain>_dev` and schemas `bronze|silver|gold`; standard gold tables are Delta with UniForm metadata and `*_rt` gold tables are native Iceberg. Spark reads tables back by three-part name.
- **AC-13 Trino query path:** `SELECT count(*) FROM shipping_dev.gold.port_performance` (and finance products under `finance_dev.gold.*`, plus `*_rt` gold products) via Trino matches the pipeline gold row count; spot-checks return sane bounds (shipping: dwell ≥ 0, on-time % ∈ [0, 100], TEU > 0; finance: amounts ≥ 0, utilization %/discrepancy rate % ∈ [0, 100]).
- **AC-26 Trino governance via UC:** Trino queries gold only through UC's Iceberg REST catalog; on the MinIO target it uses vended credentials (no standing MinIO keys in Trino config); read-only enforced; UC authorization denies unauthorized/absent tokens; standard gold read as UniForm (with freshness check on `converted_delta_version`) and `*_rt` gold read as native Iceberg. Local dev reads the mounted local filesystem with `fs.local.enabled=true` (no credential vending locally — ADR 0008).

## 4. Implementation notes (M3, ticket #30)

- **Native Iceberg RT validated live:** `gold_port_performance_rt` (`shipping_dev`) and the finance RT table (M3 aggregate since replaced in M4 by `gold_document_late_presentation_ops_rt`) are created and MERGEd by Spark Structured Streaming through `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0` (`SparkCatalog` type `rest`, URI `/api/2.1/unity-catalog/iceberg`, warehouse `<domain>_dev`, no Delta/UniForm properties), listed in UC as `ICEBERG`/`MANAGED` and read by read-only Trino through the same catalog with matching counts/bounds. `UC_STORAGE_ROOT_TABLES=${PWD}/data/lake` (Compose `unitycatalog`) supplies the managed table storage root required by UC's Iceberg REST create (tables land under `data/lake/__unitystorage/tables/<id>` on the shared host path). Catalog managed locations cannot be patched after creation in UC 0.8, so the server property is the local workaround.
- **Standard gold** remains external Delta UniForm published through `uc.publish_uniform_table`; freshness is reported by `uc.uniform_freshness` (sidecar `delta-version` vs latest Delta commit; the stored `converted-delta-version` is capped at 0/1 by UC 0.8 per ADR 0008). `*_rt` tables have no UniForm conversion step.
- **Remaining limitations:** MinIO/S3 credential vending and Entra ID OIDC token propagation (serving auth) are not faked locally; they need the M5 MinIO target plus user-supplied tenant/UC S3 configuration (ADR 0008/0009). Read-only Trino and auth-denial checks are service-backed tests under `tests/behavior/service/`; pure catalog-config assertions live in `tests/unit/`.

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
