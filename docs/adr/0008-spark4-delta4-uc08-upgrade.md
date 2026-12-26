# 0008 — Spark 4.x / Delta 4.x / Unity Catalog 0.8 stack upgrade; no-HMS first

**Status:** accepted

**Context:** UC 0.8 Iceberg REST serving of UniForm tables, S3-compatible vending, OPA auth, and catalog-managed Delta tables require Spark 4.x/Delta 4.x/UC Spark connector 0.8. Delta 3.x UniForm metadata generation requires a Hive Metastore.

**Decision:**
- Pin Spark 4.0.5 + Delta 4.4.1 + Unity Catalog 0.8.0 + UC Spark connector 0.8.0 + dbt-spark 1.11.1 (newest mutually compatible pairing; Spark 4.1+ deferred due to parameter-binding incompatibility).
- Adopt the **no-HMS** path: catalog-managed Delta tables through the UC Delta API with UniForm `IcebergCompatV3` (V2 cannot satisfy catalog-managed constraints; V3 supports deletion vectors/row tracking/inCommitTimestamps). If the gate fails, add a small Postgres HMS as a fallback.
- M5 serving moves clean standard silver and standard gold to catalog-managed V3 (ADR 0007); temp-Delta behavior tests retain an explicit external V2 mode.
- MinIO is the S3-compatible storage target; local filesystem stays behind the storage-root abstraction.

**Consequences:** Spark/Delta/UC/dbt versions are pinned artifacts; MinIO vended credentials and Entra OIDC enter the stack; catalog-managed CDF compatibility and token propagation are explicit gates. Version pins, gate outcomes and remaining tenant/MinIO limitations are kept in `docs/functional/platform/serving/README.md` §4, `docs/roadmap/roadmap.md` and `docs/functional/platform/streaming/README.md` §4 rather than duplicated here.
