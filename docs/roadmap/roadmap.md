# Roadmap — modular-data-engineering

Single place for module status, planned work and cross-cutting tracks. Update this file when a milestone starts or closes; tickets carry the AC/TC detail.

## Milestones

| Milestone | Status | Scope | Tickets |
|-----------|--------|-------|---------|
| M1 | done | Functional specs by domain/platform, normative TC traceability, coding standards, CI docs | #26 |
| M2a | done | Platform/domain split (`data_platform` + `shipping`), domain × env catalogs (`shipping_dev`), schema reset to `bronze|silver|gold`, shipping preserved; **stack upgrade**: Spark 4.x + Delta 4.x + Unity Catalog 0.8 + UC Spark connector 0.8 + dbt-spark Spark 4 support; Entra ID OIDC fixture (U2M/M2M) | #27 |
| M2b | done | dbt batch engine: Spark Thrift Server (`data_platform.batch`, Compose `spark-thriftserver`) + `dbt-spark`; shipping silver/gold migrated to dbt incremental models on Delta CDF with quarantine models + schema tests; standard gold Delta **UniForm** served through UC Iceberg REST to read-only Trino; **no-HMS validation gate passed** with catalog-managed Delta UniForm via `IcebergCompatV3` (ADR 0008); HMS fallback not needed for local validation | #28 |
| M2c | done | Finance trade-finance mart on dbt (generator, `source_trade_finance` + 3 gold ODCS contracts, dbt silver/gold/quarantine/SCD2 models, pipeline/DAG, tests) + finance serving via UC Iceberg REST (`finance_dev` Trino read-only catalog) + two-domain isolation; local serving reads `file://` lake, MinIO vending + Entra OIDC wiring env-driven (ADR 0007/0008/0009) | #29 |
| M3 | done | CDC + streaming (#30): Postgres OLTP per domain → Debezium → Kafka KRaft (`<domain>.<entity>.cdc`, natural-key key, 3 partitions), Avro + Apicurio Schema Registry (ccompat alignment; producer structural gate), Spark Structured Streaming Kafka→bronze Delta (5 min trigger, CDF, quarantine, checkpoint/txn idempotent replay), Delta CDF→`gold_*_rt` **native Iceberg** via UC Iceberg REST (default 30 min, 1–50 configurable; `gold_port_performance_rt`, `gold_document_discrepancies_rt`), `updated_at` watermark ingestion for CPPI + dbt SCD2 snapshot, streaming behavior CDF fixtures (no Kafka). Live-validated Debezium→Kafka→Spark→bronze and Spark→UC Iceberg REST→native Iceberg→Trino; serving-auth service-backed tests (TC-65/AC-26) landed under `tests/behavior/service/`; MinIO vending + Entra OIDC token propagation remain M5/user-tenant items | #30 |
| M4 | planned | Ossie canonical semantic models per domain → Cube (pushdown to Trino, no cache), KPI cubes, Superset (Metabase fallback) + Grafana | — |
| M5 | planned | Kubernetes namespace topology (`platform-*`, `domain-shipping`, `domain-finance`), MinIO lakehouse storage target, Compose → K8s migration | — |
| Later | planned | dbt Mesh / dbt Loom cross-domain; additional domains; Power BI/Fabric via Ossie converter | — |

## Cross-cutting tracks

### CI/CD — test suite integration
Status: planned (local-only today; integrate later).

- Wire pytest **unit + contract** suites, **behavior** suites (real temp Delta),
  and the **pipeline** behavior/streaming suites into CI/CD (GitHub Actions)
  on PRs and merges.
- Keep the unit + contract suite < 5 min; behavior/pipeline suites may run
  longer (separate job/cache Spark).
- Keep contract validation (ODCS YAML vs JSON schema, ODCS ↔ Avro schema alignment) in CI.
- Service-backed behavior tests (UC, Trino, UniForm gate, Kafka, Debezium,
  Entra/Docker) are opt-in under `tests/behavior/service/` with the `service`
  marker (default `pytest` excludes only `live` via `-m "not live"`, so
  service tests are included and skip when services are down); run them with
  `pytest tests/behavior/service -m service` (the `live` marker is reserved for
  real external/production services). Tests skip cleanly when services are
  absent.
- Keep the local `pre-push` guardrail (direct pushes to `main` blocked) until CI covers the same gates.

### Storage tiering — hot / cold
Status: planned (after MinIO target storage, M5+).

- **Hot tier:** frequently accessed data — recent gold/silver partitions, near-real-time `*_rt` tables, recent bronze — on fast local SSD / MinIO hot bucket.
- **Cold tier:** less frequently accessed older partitions/archives moved to a cold storage tier (MinIO cold bucket/lifecycle policy locally; cloud object storage archive later).
- Policy-driven by partition age and access pattern (Delta retention/vacuum aware), with the configurable storage root (ADR 0006) letting hot and cold roots/buckets differ.
- Local laptop has SSD only; tiers are simulated with separate roots/buckets and lifecycle rules, same layout as production.

### Data quality / contracts
- ODCS source + product contracts per domain; Avro + Schema Registry structural gate on CDC topics; lakehouse business rules via dbt data tests and unit tests at silver/gold; bronze quarantine safety net.
- Future: contract conformance reporting and alerting on quarantine trends.

## Working agreements

- Spec → design → tickets → plan → implement per `docs/design/standard/plans.md` and the AC-driven pipeline; AC/TC IDs are stable and append-only.
- One writer per table; single-writer rule across batch dbt and streaming.
- Update this roadmap and the master architecture when scope or sequence changes.
