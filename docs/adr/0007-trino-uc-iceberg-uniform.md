# 0007 — Trino reads gold through Unity Catalog Iceberg REST (Delta UniForm + native Iceberg RT)

**Status:** accepted

Trino's Delta Lake connector cannot use OSS Unity Catalog as its metastore or credential vendor, so a pure-Delta serving path bypasses UC governance (Trino needs its own metastore and standing object-store keys). Unity Catalog's UC-compatible integration for Trino is the Iceberg REST catalog with privilege checks and short-lived vended credentials.

**Decision:**
- Trino runs **read-only** (`iceberg.security=read_only`) with the Iceberg connector, one catalog per `<domain>_<env>`, pointing at `http://unitycatalog:8080/api/2.1/unity-catalog/iceberg` (`iceberg.rest-catalog.vended-credentials-enabled=true`). Trino obtains metadata and vended MinIO/S3 credentials from UC; no standing MinIO keys in Trino.
- **Standard gold (`gold_*`)** stays Delta: dbt writes Delta tables with **UniForm** metadata (`delta.enableIcebergCompatV2=true`, `delta.universalFormat.enabledFormats=iceberg`, column mapping); Trino reads them as Iceberg via UC. Monitor `converted_delta_version` for async metadata freshness.
- **Near-real-time gold (`gold_*_rt`)** are **native Iceberg** tables written by Spark Structured Streaming through the UC Iceberg REST catalog — no UniForm async conversion lag for RT operational dashboards.
- **Bronze/silver** stay plain Delta (CDF, dbt incremental, streaming sources unchanged).
- **Auth:** Entra ID OIDC — U2M tokens for humans/BI and M2M service principals for Airflow, dbt/Spark, streaming, Trino/Cube; UC (OPA/Casbin) authorizes and vends credentials; Trino passes bearer tokens to UC.

**Considered options:** Trino Delta connector + own file/HMS metastore + MinIO keys (governance gap, rejected); waiting for Trino to support the UC Delta API (not available in Trino 484); Databricks/Starburst Enterprise (external dependency).

**Consequences:** Trino connector/catalog config changes from `delta_lake` to `iceberg`; gold tables get UniForm properties (column mapping/protocol constraints, no deletion vectors/UUID?); RT streaming sink is Iceberg (Spark Iceberg REST catalog) instead of Delta; token propagation from BI → Cube → Trino → UC (per-user vs service token) must be validated; UniForm conversion is async and may lag/coalesce rapid commits.

## M3 validation results — native Iceberg RT via UC Iceberg REST

Near-real-time gold `gold_*_rt` tables are now **native Iceberg** written by Spark Structured Streaming through UC's Iceberg REST catalog (`org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0`; Spark catalog `org.apache.iceberg.spark.SparkCatalog`, `type=rest`, URI `http://localhost:8082/api/2.1/unity-catalog/iceberg`, warehouse `<domain>_dev`, namespace `gold`). No Delta/UniForm metadata is involved for `*_rt`.

- **UC 0.8 managed location requirement:** UC's Iceberg REST `POST .../tables` rejects creates with `Malformed request: None of catalog, schema or storage-root.tables server property has managed location configured` when the UC catalog has no `storage_root`. Catalogs created earlier by the local pipelines have `storage_root=null`, and UC 0.8 ignores `PATCH` updates to `storage_root`. The local Compose service now sets the server property `UC_STORAGE_ROOT_TABLES=${PWD}/data/lake`; created tables land under `data/lake/__unitystorage/tables/<uuid>` on the shared host path (visible to host Spark, UC and Trino via the existing host-path `./data` mounts). This is a local-dev storage-root workaround; on MinIO/S3 the catalog storage root is the object-store location.
- **Live evidence:** `gold_port_performance_rt` (`shipping_dev.gold`, 2 rows) and `gold_document_discrepancies_rt` (`finance_dev.gold`, 3 rows) are reported by UC as `data_source_format=ICEBERG`, `table_type=MANAGED` and are readable by read-only Trino through the same `shipping_dev`/`finance_dev` UC Iceberg REST catalogs; Trino counts equal the streaming sink counts and bounds spot-checks have zero violations. Replaying the same CDF fixture window into the sink kept the natural-key row count unchanged (idempotent MERGE).
- **No UniForm lag:** standard gold remains external Delta UniForm (`uc.publish_uniform_table`); `uc.uniform_freshness` reports the sidecar `delta-version` vs latest Delta commit lag (the stored `converted-delta-version` remains capped at 0/1 per ADR 0008). `*_rt` tables have no conversion step.
- **Still not faked locally:** MinIO/S3 credential vending, UC authorization (token denial/expiry) and Entra ID OIDC token propagation (Trino bearer tokens → UC) remain M5/user-tenant work; local Trino continues to read the mounted `file://` lake with no standing keys. TC-65 covers secret-free auth env config and read-only catalog config; live token denial and Trino conversion freshness are M5/ADR limitations rather than service-test assertions (ADR 0008/0009).
