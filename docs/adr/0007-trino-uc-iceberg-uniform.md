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
