# Repo map — modular-data-engineering

Where things live and which doc to read first.

## Layout

```
src/data_platform/      shared platform: io (TableStore seam, Spark/UC/Trino, storage root), quarantine, auth (Entra ID OIDC fixture)
domains: src/shipping/  shipping domain: generator, contracts, bronze/silver/gold, pipeline
  generate/            synthetic sources + dirty-data injector (seeded)
  bronze/ingest.py     shared shell: read raw → enforce_source → append bronze + quarantine
  silver/stage.py      shared shell: clean → audit_silver → MERGE silver + append quarantine
  silver/clean.py      pure cores: dedupe, UTC-normalize, locode/TEU/time checks
  gold/runner.py       shared shell: views → spark.sql → assert_product → MERGE on keys
  gold/queries/*.sql   the real gold logic (3 products), reviewable as SQL
  contracts/           check.py (enforce/assert/audit gates) + specs/*.yaml (ODCS)
  io/                  TableStore seam: DeltaStore (real) + MemoryStore (fake); uc.py UC client; trino.py Trino HTTP client
  pipeline.py          orchestrator: seed/run_bronze/run_silver/run_gold/run_verify/run_fake/run_real
  quarantine.py        shared reject schema (reason_code, rejected_at, source_table)
trino/                 catalog/shipping_dev.properties (Delta Lake connector, file metastore) + gitignored metastore/
dags/shipping.py       Airflow DAG: generate → bronze → silver → gold → verify
tests/
  unit/                thin-interface + imperative-shell tests (MemoryStore) + live UC/Trino checks
  contract/            ODCS YAML validity
  pipeline/            fake-world e2e (run_fake) + determinism
data/lake/             Delta lake (raw/bronze/silver/gold) — written by make run only
data/reference/        vendored CPPI csv
docs/functional/
  domains/             shipping.md, finance.md (domain FR/AC/TC)
  platform/            ingestion.md, transformation.md, orchestration.md, serving.md, fake-world-harness.md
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
- `make run` — real run (`python -m shipping.pipeline --scale tiny`); registers UC tables under catalog `<domain>_<env>` (default `shipping_dev`) at `UNITY_CATALOG_URL` (default `http://localhost:8082` — start `docker compose up -d unitycatalog` first, or set `UNITY_CATALOG_URL=` to skip)
- `make test` / `make clean` — suite / cleanup
- `make trino-register` — after `make run` + `docker compose up -d trino`, registers `shipping_dev.gold.*` in Trino

## Query with Trino / DBeaver

- Trino HTTP: `http://localhost:8081` (catalog `shipping_dev`, schema `gold`).
- `docker compose up -d unitycatalog trino`, `make run`, `make trino-register`, then:
  `SELECT count(*) FROM shipping_dev.gold.port_performance;`
- DBeaver: new **Trino** connection, driver `io.trino:trino-jdbc`, URL
  `jdbc:trino://localhost:8081/shipping_dev/gold`, user `shipping-mart`, password empty.
  Three-part names: `shipping_dev.gold.port_performance`, `shipping_dev.gold.voyage_economics`,
  `shipping_dev.gold.container_journeys`.

## Environment

- Python 3.11 (`requires-python = ">=3.11,<3.12"`), Spark 4.0.5 + Delta 4.4.1 + Unity Catalog 0.8.0 (UC Spark connector `io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0`), local pip + Java 17
- dbt deps: optional `dbt` extra (`dbt-spark[pyhive]==1.11.1`, dbt-core 1.10+ — Spark 4 support; M2b uses it)
- Auth: Entra ID OIDC fixture is env-driven and disabled by default; names in `.env.example`, contract in `docs/adr/0009-entra-id-oidc-fixture.md` (no secrets in the repo)
- Java: `/opt/homebrew/opt/openjdk@17` (`export JAVA_HOME=...`)
- Colima `fakeworld-pool-0` VM exists but has no Java/py3.11 — local run is the path
