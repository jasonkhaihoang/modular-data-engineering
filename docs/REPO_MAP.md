# Repo map — modular-data-engineering

Where things live and which doc to read first.

## Layout

```
src/data_platform/      shared platform
  batch.py              dbt shell: Spark Thrift Server lifecycle + dbt CLI (per-domain project, run/build/test, lake-root branding)
  io/                   TableStore seam: DeltaStore (real) + MemoryStore (fake); spark.py Spark/UC session
                        (delta-spark + unitycatalog-spark + delta-iceberg), uc.py UC client, trino.py Trino HTTP helper,
                        thriftserver.py local/Compose server launcher, readers.py/writers.py/paths.py
  quarantine.py         shared reject schema (reason_code, rejected_at, source_table)
  auth.py               Entra ID OIDC fixture (U2M/M2M, env-driven, disabled by default)
domains:
  src/shipping/         shipping domain
    generate/           synthetic sources + dirty-data injector (seeded)
    bronze/ingest.py    shared shell: read raw → enforce_source → append bronze + quarantine
    contracts/          check.py (enforce/assert gates) + specs/*.yaml (ODCS)
    pipeline.py         orchestrator: seed/run_bronze/run_silver/run_gold/run_verify/run_fake/run_real
  src/finance/          finance (trade-finance) domain — same platform seams, no shipping imports
    generate/           applicants, letters_of_credit, presentations generator + dirty-data manifest
    bronze/ingest.py    finance ingest shell (source_trade_finance contract gate → bronze + quarantine)
    contracts/          check.py + specs/ (source_trade_finance + 3 gold ODCS contracts)
    pipeline.py         orchestrator: seed/run_bronze/run_silver/run_gold/run_verify/run_fake/run_real
dbt/shared/macros/      shared dbt macros: lake paths, control table, delta_cdf_merge + delta_scd2 materializations
dbt/shipping/           shipping dbt project (dbt-spark)
  dbt_project.yml       silver/gold config (+schema, tags, CDF/UniForm table properties, vars)
  profiles.yml          dbt-spark thrift profile (DBT_THRIFT_HOST/PORT)
  macros/               shipping-only values (locode_list)
  models/silver/        vessels, voyages, container_events + *_quarantine SQL + schema.yml tests
  models/gold/          port_performance, voyage_economics, container_journeys SQL + schema.yml tests
  tests/                generic (positive, valid_locode) + singular gold bounds/unique tests
dbt/finance/            finance dbt project (dbt-spark)
  dbt_project.yml       silver/gold config (finance vars, prepare_tables, control_table, CDF/UniForm properties)
  profiles.yml          dbt-spark thrift profile
  macros/               finance value lists (currencies, ratings, doc types, discrepancy codes)
  models/silver/        applicants, letters_of_credit, presentations + *_quarantine + applicants_history SCD2 SQL
  models/gold/          lc_exposure, portfolio_summary, document_discrepancies SQL + schema.yml tests
  tests/                generic (positive) + singular gold bounds/unique-key tests
conf/spark-thriftserver.conf   Spark Thrift Server config (Delta extensions, local[2], single session)
scripts/start_thriftserver.sh  starts the Thrift Server locally or inside the Compose image
trino/catalog/          shipping_dev.properties + finance_dev.properties (read-only UC Iceberg REST catalogs, local fs)
                        + uniform_gate.properties (ADR 0008 no-HMS validation gate) + gitignored metastore/
dags/shipping.py        Airflow DAG: generate → bronze → silver (dbt) → gold (dbt) → verify
dags/finance.py         Airflow DAG: generate → bronze → silver (dbt) → gold (dbt) → verify
tests/
  unit/                 thin-interface/shell tests (MemoryStore), finance generator/contracts/silver/gold/verify,
                        test_dbt_batch.py (shipping dbt models/CDF/quarantine), test_finance_silver.py / test_finance_gold.py,
                        test_domain_isolation.py, test_uniform_gate.py (catalog-managed UniForm V3 gate),
                        test_trino.py (live serving), test_uc.py, traceability
  contract/             ODCS YAML validity (shipping + finance)
  pipeline/             fake-world e2e (run_fake) + determinism (shipping + finance)
data/lake/              Delta lake (raw/bronze/silver/gold + control) — written by make run / make run-finance only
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
- `make run` — shipping real run (`python -m shipping.pipeline --scale tiny`); bronze ingest → dbt silver → dbt gold → verify; registers UC tables under catalog `<domain>_<env>` (default `shipping_dev`) at `UNITY_CATALOG_URL` (default `http://localhost:8082` — start `docker compose up -d unitycatalog` first, or set `UNITY_CATALOG_URL=` to skip) and publishes gold UniForm metadata for Trino
- `make run-finance` — finance real run (`python -m finance.pipeline --scale tiny`); same stages and serving path under `finance_dev` / `data/lake/finance/`
- `make thriftserver` — foreground local Spark Thrift Server on `localhost:10000` (Compose also provides `spark-thriftserver`; `make run`/`run-finance`/dbt auto-starts one locally if absent)
- `make dbt-build` / `make dbt-silver` / `make dbt-gold` / `make dbt-test` — run dbt (`build`/`run`/`test`) against the Thrift Server for `data/lake` (`DOMAIN=finance` selects the finance project; `lake-root` override: `LAKE_ROOT=...`)
- `make trino-register` / `make trino-register-finance` — after a run, re-publish UC UniForm gold pointers and verify `shipping_dev.gold.*` / `finance_dev.gold.*` counts through Trino
- `make test` / `make clean` — suite / cleanup

## Query with Trino / DBeaver

- Trino HTTP: `http://localhost:8081` (catalogs `shipping_dev` and `finance_dev`, schema `gold`, read-only UC Iceberg REST catalogs).
- `docker compose up -d unitycatalog trino`, `make run` / `make run-finance`, then:
  `SELECT count(*) FROM shipping_dev.gold.port_performance;`
  `SELECT count(*) FROM finance_dev.gold.lc_exposure;`
  (Trino reads directly from UC's Iceberg REST catalog; no `register_table` step exists.)
- DBeaver: new **Trino** connection, driver `io.trino:trino-jdbc`, URL
  `jdbc:trino://localhost:8081/shipping_dev/gold` (or `/finance_dev/gold`), user `shipping-mart`, password empty.
  Three-part names: `shipping_dev.gold.port_performance`, `shipping_dev.gold.voyage_economics`,
  `shipping_dev.gold.container_journeys`; `finance_dev.gold.lc_exposure`,
  `finance_dev.gold.portfolio_summary`, `finance_dev.gold.document_discrepancies`.
- Serving scope (ADR 0007/0008/0009): local dev Trino reads the mounted `file://` lake with no standing keys.
  Vended MinIO/S3 credentials and Entra ID OIDC (U2M/M2M) require the M5 MinIO target and a real Entra tenant
  supplied via environment (`.env.example`; never committed) — no vending/auth is faked locally.

## Environment

- Python 3.11 (`requires-python = ">=3.11,<3.12"`), Spark 4.0.5 + Delta 4.4.1 + Unity Catalog 0.8.0 (UC Spark connector `io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0`, UniForm converter `io.delta:delta-iceberg_2.13:4.4.1`), local pip + Java 17
- dbt: optional `dbt` extra (`dbt-spark[pyhive]==1.11.1`, dbt-core 1.10+ — Spark 4 support); projects in `dbt/shipping/` and `dbt/finance/` (shared macros in `dbt/shared/macros/`)
- Airflow (Compose): image carries Spark 4.0.5 + Delta 4.4.1 + dbt (`requirements-airflow.txt`) and mounts `dags/`, `src/`, `dbt/`, `conf/`, `.dbt_deps/ivy` and `./data` at the same host path so `dags/finance.py` and `dags/shipping.py` run the shared pipeline/dbt shells; on a memory-constrained Docker Desktop VM (≈4 GB) stop `trino`/`unitycatalog` while the batch DAG runs or raise VM memory
- Spark Thrift Server: `conf/spark-thriftserver.conf`; Compose service `spark-thriftserver` (`apache/spark:4.0.5-scala2.13-java17-python3-ubuntu`, port 10000); jars resolved into `.dbt_deps/ivy`
- Auth: Entra ID OIDC fixture is env-driven and disabled by default; names in `.env.example`, contract in `docs/adr/0009-entra-id-oidc-fixture.md` (no secrets in the repo)
- Java: `/opt/homebrew/opt/openjdk@17` (`export JAVA_HOME=...`)
- Colima `fakeworld-pool-0` VM exists but has no Java/py3.11 — local run is the path
