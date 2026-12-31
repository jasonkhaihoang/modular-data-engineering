# 0007 — Trino reads served tables through Unity Catalog Iceberg REST (Delta UniForm V3 + native Iceberg RT)

**Status:** accepted (amended for M5)

**Context:** Trino's Delta connector cannot use OSS Unity Catalog as its metastore/credential vendor, so a pure-Delta path bypasses UC governance. UC's supported Trino integration is the Iceberg REST catalog with privilege checks and vended credentials.

**Decision:**
- Trino runs read-only (`iceberg.security=read_only`) with the Iceberg connector, one catalog template per `<domain>_<env>` (`trino/catalog/<domain>_<env>.properties`, `s3.endpoint` rendered from `TRINO_S3_ENDPOINT` at startup), pointing at UC's Iceberg REST catalog; the S3-compatible target uses UC-vended short-lived credentials — no standing object-store keys in Trino.
- **Standard gold and clean standard silver** are **catalog-managed Delta UniForm V3** tables through UC (`IcebergCompatV3` + `universalFormat.enabledFormats=iceberg` + column mapping), preserving stable UC table identity and avoiding external delete/recreate registration. Bronze, bronze quarantine and silver quarantine stay internal plain Delta.
- **Near-real-time gold `gold_*_rt`** remains native Iceberg written by Spark Structured Streaming through UC Iceberg REST (no UniForm conversion lag).
- **Auth:** M5 prioritizes U2M user tokens through shared Cube → Trino JWT authenticator → UC authorization/vending; UC grants/OPA enforce domain and quarantine/bronze restrictions. Existing env-driven M2M service principals are limited to non-interactive platform workers (ADR 0009).

**Considered options:** Trino Delta connector + standing MinIO keys (governance gap); waiting for Trino UC Delta API support; Databricks/Starburst Enterprise (external dependency).

**Consequences:** Trino catalog config uses Iceberg REST; catalog-managed V3 is required for stable UC identity/grants/vending; temp-Delta tests keep an explicit external mode (V2) and the catalog-managed path is validated in an isolated UC service gate. Implementation notes and validation evidence live in `docs/functional/platform/serving/README.md` §4 and existing ADR 0008/verification/roadmap records.
