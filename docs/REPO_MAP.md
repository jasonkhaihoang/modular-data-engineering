# Repo map — modular-data-engineering

Where things live and which doc to read first.

## Layout

```
src/data_platform/      shared platform
  batch.py              dbt shell: Spark Thrift Server lifecycle + dbt CLI (run/build/test, lake-root catalog branding)
  io/                   TableStore seam: DeltaStore (real) + MemoryStore (fake); spark.py Spark/UC session
                        (delta-spark + unitycatalog-spark + delta-iceberg), uc.py UC client, trino.py Trino HTTP helper,
                        thriftserver.py local/Compose server launcher, readers.py/writers.py/paths.py
  quarantine.py         shared reject schema (reason_code, rejected_at, source_table)
  auth.py               Entra ID OIDC fixture (U2M/M2M, env-driven, disabled by default)
domains: src/shipping/  shipping domain
  generate/             synthetic sources + dirty-data injector (seeded)
  bronze/ingest.py      shared shell: read raw → enforce_source → append bronze + quarantine
  contracts/            check.py (enforce/assert gates) + specs/*.yaml (ODCS)
  pipeline.py           orchestrator: seed/run_bronze/run_silver/run_gold/run_verify/run_fake/run_real
dbt/shipping/           shipping dbt project (dbt-spark)
  dbt_project.yml       silver/gold config (+schema, tags, CDF/UniForm table properties, on-run-start prep)
  profiles.yml          dbt-spark thrift profile (DBT_THRIFT_HOST/PORT)
  macros/control.sql    lake path macros, control table, CDF helpers, on-run-start lake prep
  macros/materializations/delta_cdf_merge.sql   incremental Delta CDF MERGE/append/full-refresh materialization
  models/silver/        vessels, voyages, container_events + *_quarantine SQL + schema.yml tests
  models/gold/          port_performance, voyage_economics, container_journeys SQL + schema.yml tests
  tests/                generic (positive, valid_locode) + singular gold bounds/unique tests
conf/spark-thriftserver.conf   Spark Thrift Server config (Delta extensions, local[2], single session)
scripts/start_thriftserver.sh  starts the Thrift Server locally or inside the Compose image
trino/catalog/          shipping_dev.properties (read-only UC Iceberg REST catalog, local fs) + uniform_gate.properties
                        (ADR 0008 no-HMS validation gate) + gitignored metastore/
dags/shipping.py        Airflow DAG: generate → bronze → silver (dbt) → gold (dbt) → verify
tests/
  unit/                 thin-interface/shell tests (MemoryStore), test_dbt_batch.py (dbt models/CDF/quarantine),
                        test_uniform_gate.py (catalog-managed UniForm V3 gate), test_trino.py (live serving),
                        test_uc.py, traceability
  contract/             ODCS YAML validity
  pipeline/             fake-world e2e (run_fake) + determinism
data/lake/              Delta lake (raw/bronze/silver/gold + control) — written by make run only
data/reference/         vendored CPPI csv
docs/functional/
  domains/              shipping.md, finance.md (domain FR/AC/TC)
  platform/             ingestion.md, transformation.md, orchestration.md, serving.md, fake-world-harness.md
docs/design/
  master/architecture.md   platform practice (system-level master)
  domains/                 shipping.md, finance.md (business semantics: ubiquitous language, semantic layer, business logic, data model)
docs/adr/                architecture decision records (0001 catalog = domain × env … 0009 Entra ID OIDC fixture)
docs/roadmap/roadmap.md  milestones, tickets, CI/CD test integration, storage tiering
```

## Which doc first

| Question | Read |
|---|---|
| What are the rules? | `AGENTS.md` (pointers, 30 lines) |
| What do words mean here? | `CONTEXT.md` (module, seam, core, shell, ETL) |
| How does the system fit together? | `docs/design/master/architecture.md` (platform practice, living architecture) + `docs/design/domains/` (shipping, finance) |
| What's the delivery plan? | `docs/roadmap/roadmap.md` |
| Why these decisions? | `docs/adr/` (0001 catalog = domain × env … 0009 Entra ID OIDC fixture) |
| What should the system do? | `docs/functional/domains/` (domain FR/AC + `TC-N` test cases) + `docs/functional/platform/` (shared specs) |
| How do we test? | `docs/design/standard/testing.md` (4 altitudes, TC rules, fixtures) |
| How do we plan/land work? | `docs/design/standard/plans.md` (build plan, tickets, slices) |
| How do we ship / CI? | `docs/design/standard/cicd.md` |
| What are the review standards? | `CODING_STANDARDS.md` |

## Commands

- `.venv/bin/python -m pytest tests/` — full suite (needs `JAVA_HOME` → Java 17)
- `make run` — real run (`python -m shipping.pipeline --scale tiny`); bronze ingest → dbt silver → dbt gold → verify; registers UC tables under catalog `<domain>_<env>` (default `shipping_dev`) at `UNITY_CATALOG_URL` (default `http://localhost:8082` — start `docker compose up -d unitycatalog` first, or set `UNITY_CATALOG_URL=` to skip) and publishes gold UniForm metadata for Trino
- `make thriftserver` — foreground local Spark Thrift Server on `localhost:10000` (Compose also provides `spark-thriftserver`; `make run`/dbt auto-starts one locally if absent)
- `make dbt-build` / `make dbt-silver` / `make dbt-gold` / `make dbt-test` — run dbt (`build`/`run`/`test`) against the Thrift Server for `data/lake` (`lake-root` override: `LAKE_ROOT=...`)
- `make trino-register` — after `make run`, re-publishes UC UniForm gold pointers and verifies `shipping_dev.gold.*` counts through Trino
- `make test` / `make clean` — suite / cleanup

## Query with Trino / DBeaver

- Trino HTTP: `http://localhost:8081` (catalog `shipping_dev`, schema `gold`, read-only UC Iceberg REST catalog).
- `docker compose up -d unitycatalog trino`, `make run`, then:
  `SELECT count(*) FROM shipping_dev.gold.port_performance;`
  (Trino reads directly from UC's Iceberg REST catalog; no `register_table` step exists.)
- DBeaver: new **Trino** connection, driver `io.trino:trino-jdbc`, URL
  `jdbc:trino://localhost:8081/shipping_dev/gold`, user `shipping-mart`, password empty.
  Three-part names: `shipping_dev.gold.port_performance`, `shipping_dev.gold.voyage_economics`,
  `shipping_dev.gold.container_journeys`.

## Environment

- Python 3.11 (`requires-python = ">=3.11,<3.12"`), Spark 4.0.5 + Delta 4.4.1 + Unity Catalog 0.8.0 (UC Spark connector `io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0`, UniForm converter `io.delta:delta-iceberg_2.13:4.4.1`), local pip + Java 17
- dbt: optional `dbt` extra (`dbt-spark[pyhive]==1.11.1`, dbt-core 1.10+ — Spark 4 support); project in `dbt/shipping/`
- Spark Thrift Server: `conf/spark-thriftserver.conf`; Compose service `spark-thriftserver` (`apache/spark:4.0.5-scala2.13-java17-python3-ubuntu`, port 10000); jars resolved into `.dbt_deps/ivy`
- Auth: Entra ID OIDC fixture is env-driven and disabled by default; names in `.env.example`, contract in `docs/adr/0009-entra-id-oidc-fixture.md` (no secrets in the repo)
- Java: `/opt/homebrew/opt/openjdk@17` (`export JAVA_HOME=...`)
- Colima `fakeworld-pool-0` VM exists but has no Java/py3.11 — local run is the path
