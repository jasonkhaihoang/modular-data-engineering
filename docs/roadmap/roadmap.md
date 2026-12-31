# Roadmap — modular-data-engineering

Single place for module status, planned work and cross-cutting tracks. Update this file when a milestone starts or closes; tickets carry the AC/TC detail.

## Milestones

| Milestone | Status | Scope | Tickets |
|-----------|--------|-------|---------|
| M1 | done | Functional specs by domain/platform, normative TC traceability, coding standards, CI docs | #26 |
| M2a | done | Platform/domain split (`data_platform` + `shipping`), domain × env catalogs (`shipping_dev`), schema reset to `bronze|silver|gold`, shipping preserved; **stack upgrade**: Spark 4.x + Delta 4.x + Unity Catalog 0.8 + UC Spark connector 0.8 + dbt-spark Spark 4 support; Entra ID OIDC fixture (U2M/M2M) | #27 |
| M2b | done | dbt batch engine: Spark Thrift Server (`data_platform.batch`, Compose `spark-thriftserver`) + `dbt-spark`; shipping silver/gold migrated to dbt incremental models on Delta CDF with quarantine models + schema tests; standard gold Delta **UniForm** served through UC Iceberg REST to read-only Trino; **no-HMS validation gate passed** with catalog-managed Delta UniForm via `IcebergCompatV3` (ADR 0008); HMS fallback not needed for local validation | #28 |
| M2c | done | Finance trade-finance mart on dbt (generator, `source_trade_finance` + 3 gold ODCS contracts, dbt silver/gold/quarantine/SCD2 models, pipeline/DAG, tests) + finance serving via UC Iceberg REST (`finance_dev` Trino read-only catalog) + two-domain isolation; local serving reads `file://` lake, S3-compatible vending + Entra OIDC wiring env-driven (ADR 0007/0008/0009) | #29 |
| M3 | done | CDC + streaming (#30): Postgres OLTP per domain → Debezium → Kafka KRaft (`<domain>.<entity>.cdc`, natural-key key, 3 partitions), Avro + Apicurio Schema Registry (ccompat alignment; producer structural gate), Spark Structured Streaming Kafka→bronze Delta (5 min trigger, CDF, quarantine, checkpoint/txn idempotent replay), Delta CDF→`gold_*_rt` **native Iceberg** via UC Iceberg REST (default 30 min, 1–50 configurable; `gold_port_performance_rt`, `gold_document_discrepancies_rt`), `updated_at` watermark ingestion for CPPI + dbt SCD2 snapshot, streaming behavior CDF fixtures (no Kafka). Live-validated Debezium→Kafka→Spark→bronze and Spark→UC Iceberg REST→native Iceberg→Trino; serving auth/catalog config (TC-65/AC-26) is covered by unit tests (`tests/unit/test_auth.py`, `test_serving_auth.py`) and pure catalog config; live UC token denial/Trino write rejection + S3-compatible vending + Entra OIDC token propagation remain M5/user-tenant items | #30 |
| M4 | done | Ossie canonical semantic models per domain → Cube (pushdown to Trino, no cache), KPI cubes, governed Superset KPI dashboards (#45) + Grafana RT operations dashboards (#46), Superset-vs-Metabase visual gate (#44), local semantic-stack runbook and end-to-end verification (#47); functional spec: `docs/functional/platform/semantic-layer/README.md`; runbook: `docs/runbooks/m4-semantic-stack.md` | #37–#47 |
| M5 | active | S3-compatible lakehouse storage target on pinned Silo for dev/prod ([#84](https://github.com/jasonkhaihoang/modular-data-engineering/issues/84)) + UC STS short-lived credential vending ([#70](https://github.com/jasonkhaihoang/modular-data-engineering/issues/70)); production STS deployment/live validation ([#87](https://github.com/jasonkhaihoang/modular-data-engineering/issues/87)); Airflow/streaming Silo migration ([#88](https://github.com/jasonkhaihoang/modular-data-engineering/issues/88)); env-parameterized Silo endpoints + STS-only dev/qa/prod ([#89](https://github.com/jasonkhaihoang/modular-data-engineering/issues/89)); Entra ID U2M governance/token propagation; catalog-managed UniForm V3 clean silver/gold serving; per-domain batch-ingest/transform DAGs + independent streaming services; minimal ops baseline; batch/RT parity contracts; docs/ADR cleanup — Docker Compose (no Kubernetes). Prior tickets #67/#68 and Silo fixture [#71](https://github.com/jasonkhaihoang/modular-data-engineering/issues/71). | #67, #68, #70, #71, #84, #87, #88, #89 |
| M6 | planned | Kubernetes namespace topology (`platform-*`, `domain-shipping`, `domain-finance`), Compose → Kubernetes migration for dev/QA/prod; full observability/lineage/DR/maintenance automation; GitHub CI/service-backed tests remain Docker Compose | — |
| Later | planned | dbt Mesh / dbt Loom cross-domain; additional domains; Power BI/Fabric via Ossie converter | — |

M5 and M6 are intentionally split: M5 delivers S3-compatible lakehouse storage (local/CI Silo fixture), credential vending and Entra ID governance on Docker Compose; M6 delivers the Kubernetes namespace topology and environment deployment. GitHub-hosted CI and service-backed tests stay on Docker Compose and do not run Kubernetes.

- **M5 dev/prod Silo storage ([#84](https://github.com/jasonkhaihoang/modular-data-engineering/issues/84)):** delivered in PR #85 — dev batch + serving lake runs on pinned Silo (`s3://lake`); unit and non-service behavior tests keep local temp Delta roots; service-backed UC/Trino/governance tests run on Silo.
- **M5 STS vending ([#70](https://github.com/jasonkhaihoang/modular-data-engineering/issues/70)):** delivered in PR #85 — UC AssumeRole (`sts_endpoint` + `role_arn`) short-lived credentials validated against Silo; production uses the same env contract with a deployed STS role.
- **M5 production STS validation ([#87](https://github.com/jasonkhaihoang/modular-data-engineering/issues/87)):** deploy the real production STS role/endpoint and record live UC/Trino vending evidence; blocked on operator-supplied role/endpoint/secrets. Config side is STS-only and secret-free; the production live verification command/response stays pending under `docs/verification/m5/README.md` and is not marked passed.
- **M5 Airflow + streaming Silo migration ([#88](https://github.com/jasonkhaihoang/modular-data-engineering/issues/88)):** implemented in PR #95 (CI all 35 checks passed) — Airflow DAG tasks use `LAKE_ROOT`/`UNITY_CATALOG_URL`; streaming ingest/transform services, checkpoints and health artefacts use the env-configured Silo root (no local `data/lake` Compose wiring); skippable service-backed Silo streaming/Airflow tests added; specs/architecture/runbooks updated.
- **M5 environment parameterization ([#89](https://github.com/jasonkhaihoang/modular-data-engineering/issues/89)):** implemented in PR #95 (CI all 35 checks passed) — stable dev `silo.localhost` DNS mapping with Compose `extra_hosts` host-gateway and no LAN-IP detection; one Trino catalog template rendered from `TRINO_S3_ENDPOINT`; STS-only UC bootstrap (required `S3_STS_ENDPOINT` + `S3_STS_ROLE_ARN`, no static-key vending mode); qa/prod override hostname/TLS via env.
- **M5 governance gate — Silo fixture from Docker Hub ([#71](https://github.com/jasonkhaihoang/modular-data-engineering/issues/71)):** use the public `docker.io/pgsty/silo` image pinned by immutable tag/digest in dev/governance Compose/CI, pull directly from Docker Hub (no GHCR mirror workflow), preserve MinIO-compatible S3/STS vending semantics, and record MinIO CE's archived/unavailable status in the architecture/ADR.

## Cross-cutting tracks

### CI/CD — test suite integration
Status: active (GitHub Actions merged in PR #35); service-backed tests grouped by profile and governance selected in its dedicated job (#90); next optimization: reduce seed runtime (#91).

- GitHub Actions runs on pull requests and manual `workflow_dispatch` (no push-to-`main` runs): `select-tests` resolves changed paths
  through `test-map.json`; `unit-contract` is explicit; `test-behavior` and
  `test-pipeline` are dynamic matrices over selected test files. Non-service
  behavior files get one matrix entry per file; service-backed files share one
  runner/stack/seed per profile (`serving`, `streaming`, `silo-streaming`,
  `airflow-silo`, `semantic`);
  `test_governance_service.py` runs only in the selected dedicated
  `test-governance-service` job. New service files must be mapped to a profile
  (no `services=all` fallback).
- Behavioral matrices run in parallel; service profiles start the needed
  Compose services (UC/Trino + seed, semantic stack, streaming, Silo +
  Kafka/Apicurio for `silo-streaming`, or Silo + Airflow for `airflow-silo`)
  once per profile. Shared setup caches the virtualenv via
  `.github/actions/setup-python-env`.
  `cancel-in-progress` cancels superseded PR runs.
- Keep the unit + contract suite < 5 min; behavior/pipeline suites may run
  longer and stay split across matrix runners.
- Keep contract validation (ODCS YAML vs JSON schema, ODCS ↔ Avro schema alignment) in CI.
- Service-backed behavior tests live under `tests/behavior/service/` with the
  `service` marker; default `pytest` excludes only `live` (`-m "not live"`), so
  they are included and skip when services are down; run explicitly with
  `pytest tests/behavior/service -m service`.
- Next CI optimization: profile service-backed tests onto shared seeded stacks and remove the duplicate governance matrix entry ([#90](https://github.com/jasonkhaihoang/modular-data-engineering/issues/90)); optimize repeated demo/streaming seed runtime separately ([#91](https://github.com/jasonkhaihoang/modular-data-engineering/issues/91)).
- Keep the local `pre-push` guardrail (direct pushes to `main` blocked) until CI covers the same gates.

### Storage tiering — hot / cold
Status: planned (after Silo S3-compatible target storage, M5+).

- **Hot tier:** frequently accessed data — recent gold/silver partitions, near-real-time `*_rt` tables, recent bronze — on fast local SSD / Silo hot bucket.
- **Cold tier:** less frequently accessed older partitions/archives moved to a cold storage tier (Silo/MinIO-compatible cold bucket/lifecycle policy locally; cloud object storage archive later).
- Policy-driven by partition age and access pattern (Delta retention/vacuum aware), with the configurable storage root (ADR 0006) letting hot and cold roots/buckets differ.
- Local laptop has SSD only; tiers are simulated with separate roots/buckets and lifecycle rules, same layout as production.

### Data quality / contracts
- ODCS source + product contracts per domain; Avro + Schema Registry structural gate on CDC topics; lakehouse business rules via dbt data tests and unit tests at silver/gold; bronze quarantine safety net.
- Future: contract conformance reporting and alerting on quarantine trends.

## Working agreements

- Spec → design → tickets → plan → implement per `docs/design/standard/plans.md` and the AC-driven pipeline; AC/TC IDs are stable and append-only.
- One writer per table; single-writer rule across batch dbt and streaming.
- Update this roadmap and the master architecture when scope or sequence changes.
