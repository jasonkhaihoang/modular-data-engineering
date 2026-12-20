# 0008 — Spark 4.x / Delta 4.x / Unity Catalog 0.8 stack upgrade; no-HMS first

**Status:** accepted

Option B (Trino read through UC Iceberg REST) needs UC 0.8 (Iceberg REST serving UniForm Delta tables, S3-compatible MinIO credential vending, OPA auth) and Delta 4.x/Spark 4.x for catalog-managed tables and UniForm metadata through UC's Delta API. Delta 3.x UniForm metadata generation requires a Hive Metastore.

**Decision:**
- Upgrade the stack in M2a/M2b to Spark 4.x + Delta 4.x + Unity Catalog 0.8 + UC Spark connector 0.8 (use the newest supported pairing; UC Spark connector artifacts currently target Spark 4.0–4.3) + a dbt-spark release with Spark 4 support (added Jan 2026).
- **Try the no-HMS path first:** Delta 4.1+ catalog-managed gold tables through the UC Delta API with UniForm metadata. Validation gate: create catalog-managed Delta gold table with UniForm properties → write/MERGE via Spark → confirm Delta CDF still works → confirm UC lists it via Iceberg REST → confirm Trino reads it with vended MinIO credentials.
- If the gate fails (typically UniForm metadata generation still invoking Iceberg Hive catalog operations), add a small Postgres-backed Hive Metastore in `platform-data` solely as the Iceberg metadata pointer/lock store for Delta's UniForm writer; UC remains the governance/catalog plane.
- Local dev Compose uses MinIO as the S3-compatible storage target (pinned working image) with UC S3 config + credential vending; local filesystem stays for unit/fake tests via the storage-root abstraction.

**Considered options:** keep Spark 3.5/Delta 3.2 + add HMS immediately (smaller upgrade, extra service); avoid UniForm by moving standard gold to native Iceberg (larger modeling change); stay on pure Delta with Trino governance gap (Option A, rejected).

**Consequences:** PySpark code, Delta CDF, UC registration, dbt-spark, Compose and K8s manifests target Spark 4.x/Delta 4.x/UC 0.8; MinIO vended credentials and Entra ID OIDC (U2M/M2M) enter the stack; version pinning is a release artifact; catalog-managed Delta + CDF compatibility and token propagation are explicit validation items.
