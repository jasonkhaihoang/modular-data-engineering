# 0008 — Spark 4.x / Delta 4.x / Unity Catalog 0.8 stack upgrade; no-HMS first

**Status:** accepted

Option B (Trino read through UC Iceberg REST) needs UC 0.8 (Iceberg REST serving UniForm Delta tables, S3-compatible MinIO credential vending, OPA auth) and Delta 4.x/Spark 4.x for catalog-managed tables and UniForm metadata through UC's Delta API. Delta 3.x UniForm metadata generation requires a Hive Metastore.

**Decision:**
- Upgrade the stack in M2a/M2b to Spark 4.x + Delta 4.x + Unity Catalog 0.8 + UC Spark connector 0.8 (use the newest supported pairing; UC Spark connector artifacts currently target Spark 4.0–4.3) + a dbt-spark release with Spark 4 support (added Jan 2026).
- **Try the no-HMS path first:** Delta 4.1+ catalog-managed gold tables through the UC Delta API with UniForm metadata. Validation gate: create catalog-managed Delta gold table with UniForm properties → write/MERGE via Spark → confirm Delta CDF still works → confirm UC lists it via Iceberg REST → confirm Trino reads it with vended MinIO credentials.
- If the gate fails (typically UniForm metadata generation still invoking Iceberg Hive catalog operations), add a small Postgres-backed Hive Metastore in `platform-data` solely as the Iceberg metadata pointer/lock store for Delta's UniForm writer; UC remains the governance/catalog plane.
- Local dev Compose uses MinIO as the S3-compatible storage target (pinned working image) with UC S3 config + credential vending; local filesystem stays for unit/behavior tests via the storage-root abstraction.

**Considered options:** keep Spark 3.5/Delta 3.2 + add HMS immediately (smaller upgrade, extra service); avoid UniForm by moving standard gold to native Iceberg (larger modeling change); stay on pure Delta with Trino governance gap (Option A, rejected).

**Consequences:** PySpark code, Delta CDF, UC registration, dbt-spark, Compose and K8s manifests target Spark 4.x/Delta 4.x/UC 0.8; MinIO vended credentials and Entra ID OIDC (U2M/M2M) enter the stack; version pinning is a release artifact; catalog-managed Delta + CDF compatibility and token propagation are explicit validation items.

## M2a version pin

Published, mutually compatible trio pinned in `pyproject.toml` / `docker-compose.yml` / `src/data_platform/io/spark.py`:

- **PySpark 4.0.5** (Spark 4.0.x) + **Delta Spark 4.4.1** (`io.delta:delta-spark_4.0_2.13:4.4.1`) — the UC 0.8 documented Spark 4.0.x row requires Delta 4.4.0+.
- **Unity Catalog 0.8.0** server (`unitycatalog/unitycatalog:v0.8.0`) + **UC Spark connector 0.8.0** (`io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0`).
- **dbt-spark 1.11.1** (Spark 4.x support landed in 1.11.0-b1) as the optional `dbt` extra; dbt models arrive in M2b.

Why not Spark 4.1+/4.2/4.3 in M2a: Spark 4.1.0 introduced [SPARK-59672](https://issues.apache.org/jira/browse/SPARK-59672) — `spark.sql(query, args=...)` named/positional parameter binding fails with `UNBOUND_SQL_PARAMETER` whenever any `spark.sql.extensions` entry (including Delta's) is configured. The repo's parameterized-SQL contract (TC-15) relies on it; Spark 4.0.x is unaffected. Revisit Spark 4.1+ once the fix ships in a Spark release (or accept the `spark.sql.legacy.parameterSubstitution.constantsOnly=true` workaround).

## M2b validation-gate results (no-HMS path)

The M2b gate ran against Spark 4.0.5 / Delta 4.4.1 / Unity Catalog 0.8.0 with **no Hive Metastore**:

- **Catalog-managed UniForm works with `IcebergCompatV3`, not V2.** A table created through the UC Delta API (Spark UC connector 0.8 `StagingTableCatalog` + Delta catalog; `io.delta:delta-iceberg_2.13:4.4.1` must be on the Spark classpath for Delta's Iceberg converter) with `delta.enableIcebergCompatV3=true`, `delta.universalFormat.enabledFormats=iceberg` and `delta.enableChangeDataFeed=true` is accepted by UC as a `MANAGED` Delta table with `delta.feature.catalogManaged=supported`. INSERT, natural-key MERGE and Delta CDF (`table_changes` over the commit window) all work; UC's Iceberg REST catalog lists the table and returns Iceberg v3 metadata; read-only Trino reads it through UC Iceberg REST (`uniform_gate.gold.gate_probe`). Reproduced by `tests/behavior/service/test_uniform_gate.py::test_catalog_managed_uniform_v3_gate` and `trino/catalog/uniform_gate.properties`. `IcebergCompatV2` catalog-managed tables remain rejected by UC 0.8 even with `UC_SERVER_MANAGED_TABLE_UNIFORM_ICEBERG_V2_ALLOW_MISSING_DV=true` (V2 requires deletion vectors off while catalog-managed Delta defaults them on; V3 supports deletion vectors/row tracking/inCommitTimestamps). **HMS fallback is not required for the local gate.**
- **Local dbt gold stays external Delta UniForm V2 for now.** dbt writes `gold_*` Delta with `IcebergCompatV2` + `universalFormat.enabledFormats=iceberg` + column mapping, then `uc.publish_uniform_table` registers the external Delta table with UniForm metadata pointing at the latest Iceberg metadata sidecar. Trino reads it via UC Iceberg REST (`shipping_dev.gold.*`). Moving standard gold to catalog-managed V3 is the follow-up once dbt writes through the UC connector.
- **External `converted-delta-version` workaround.** UC 0.8 persists `uniform` metadata only on creates through its Delta API (`POST /api/2.1/unity-catalog/delta/v1/catalogs/{catalog}/schemas/{schema}/tables`, with protocol + last-commit timestamp + `uniform.iceberg`), not on the standard tables API. That create only accepts `uniform.iceberg.converted-delta-version` 0 or 1 (and enforces that `metadata-location` is a subpath of the table location); there is no update path for external tables. `uc.publish_uniform_table` therefore deletes/recreates the UC table on each publish via the Delta API, pointing `metadata-location` at the latest `metadata/*.metadata.json` and pinning `converted-delta-version` to 0/1. Trino consequently sees the latest commit immediately, but the stored `converted-delta-version` does not reflect the real Delta version — freshness checks (TC-66) must compare metadata for now rather than trusting that field until gold moves to catalog-managed V3 or UC adds an external-table update API.
- **Local-filesystem credential-vending limitation.** With a `file://` storage root UC 0.8 returns no vended credentials, so local dev Trino reads the mounted lake with `fs.local.enabled=true` (`local.location=/`) and no standing keys; `iceberg.rest-catalog.vended-credentials-enabled=true` + S3 settings stay documented for the MinIO/S3 target (M5), where credential vending must be validated. Local config intentionally carries no access/secret keys (`tests/unit/test_trino.py::test_trino_config_has_no_static_s3_keys`).
- **Local thriftserver classpath note.** The driver classpath must include the Delta jars while excluding transitive jars Spark already bundles (notably Jackson 2.13 vs Spark 4's Jackson 2.18), otherwise Spark session extensions fail to initialize; `src/data_platform/io/thriftserver.py` filters Ivy jars accordingly and adds the Delta schemas on startup.

## M2c finance serving results

Finance reuses the same serving path with its own catalog: `finance_dev` is registered in Unity Catalog (bronze/silver/gold tables including `silver.applicants_history`), gold tables are Delta UniForm published through `uc.publish_uniform_table`, and `trino/catalog/finance_dev.properties` is a read-only UC Iceberg REST catalog with no standing access/secret keys. `make run-finance` and `make trino-register-finance` prove the path live (counts and bounds match the lake via `finance_dev.gold.*`).

The local-filesystem limitation is unchanged: UC 0.8 returns no vended credentials for `file://` tables, so local Trino uses `fs.local.enabled=true`. MinIO/S3 credential vending is **not faked**; enabling it requires the M5 MinIO target plus user-supplied UC server S3 config (`UC_S3_*` endpoint/bucket/credentials) and Trino catalog settings (`iceberg.rest-catalog.vended-credentials-enabled=true`, `fs.s3.enabled=true`, `s3.region=...`) instead of `fs.local.enabled`. Entra ID OIDC remains env-driven and disabled by default until a real tenant is supplied (ADR 0009).


## M3 streaming additions

- **Iceberg runtime for native RT gold:** Spark 4.0.5 classes resolve `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0` (added on demand by the streaming CLI; not on the default batch classpath) and `org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5` for the Kafka source.
- **UC managed table storage root:** UC 0.8 Iceberg REST table creation requires a managed location (catalog `storage_root`, schema, or server `storage-root.tables`). Compose sets `UC_STORAGE_ROOT_TABLES=${PWD}/data/lake`; local native Iceberg `*_rt` tables materialize under `data/lake/__unitystorage/tables/<id>` and Trino reads them through the same UC Iceberg REST catalog with `fs.local.enabled=true`. Update of an existing catalog's `storage_root` is not supported by UC 0.8, so the server property is required for locally created catalogs.
- **Streaming package compatibility:** Delta CDF streaming (`readChangeFeed=true`) works with Delta 4.4.1 in the same Spark 4.0.5 session as batch Delta tables; `foreachBatch` snapshots must be read in the batch DataFrame's SparkSession (the streaming batch session is isolated from the outer Python SparkSession, so registering snapshot temp views in the outer session does not resolve inside product SQL). This is handled in `data_platform.streaming.rt.stream_rt`.
- **Unchanged limits:** UniForm external-table `converted-delta-version` cap and local `file://` no-vending limitation remain as recorded in M2b; `uc.uniform_freshness` compares sidecar `delta-version` to the latest Delta commit. MinIO/S3 vending and Entra OIDC still require M5/user-provided configuration.
