# Repo map — modular-data-engineering

Where things live and which doc to read first.

## Layout

```
src/data_platform/      shared platform
  batch.py              dbt shell: Spark Thrift Server lifecycle + dbt CLI (per-domain project, run/build/test, lake-root branding)
  io/                   TableStore seam: DeltaStore (real/temp lakes with lake_root override) + MemoryStore (explicit seam adapter test only); spark.py Spark/UC session
                        (delta-spark + unitycatalog-spark + delta-iceberg + optional Iceberg REST runtime), uc.py UC client
                        (+ UniForm freshness), trino.py Trino HTTP helper, thriftserver.py local/Compose server launcher,
                        readers.py/writers.py (Delta append/options/txn), paths.py
  quarantine.py         shared reject schema (reason_code, rejected_at, source_table)
  auth.py               Entra ID OIDC fixture (U2M/M2M, env-driven, disabled by default)
  cdc/                  CDC transport + schema gate (AC-21): topics.py (<domain>.<entity>.cdc, natural-key key,
                        3 partitions default), schema.py (ODCS→Avro envelope, Debezium 2.x wire schema,
                        structural validation, backward-compatibility check, ODCS↔registered alignment),
                        registry.py (Apicurio Confluent-compatible ccompat client), producer.py (structural
                        gate before publish), setup.py (topics + schema alignment + Debezium connector CLI)
  streaming/            Spark Structured Streaming (AC-22/AC-23, AC-25):
                        ingest.py (Kafka Avro → contract-gate safety net → bronze Delta CDF + quarantine,
                        Confluent 5-byte + Apicurio/Debezium 9-byte framing, checkpoint/Delta txn idempotent),
                        rt.py (Delta CDF → SQL in foreachBatch → natural-key MERGE and optional
                        retraction; trigger 30 min default 1–50 configurable; single-writer *_rt;
                        DeltaRtSink + IcebergRtSink),
                        iceberg.py (native Iceberg via UC Iceberg REST, no Delta/UniForm),
                        cli.py (bronze / rt jobs with --available-now)
  watermark.py          updated_at watermark ingestion for non-CDC reference sources (bronze append-only)
  semantic/             platform semantic layer (M4, AC-27/AC-28): validation.py (pure canonical Ossie contract +
                        domain coverage validation), inputs.py (strict YAML load of semantic/<domain>/), generation.py
                        (resolve <domain>_<env> → pinned apache-ossie-cube → verify → atomic Cube build artifact),
                        cube.py (Cube REST/GraphQL + SQL Postgres-wire client, local JWT placeholder token, health)
domains:
  semantic/shipping/    domain-owned Ossie models (<view>.ossie.yaml, env-agnostic) + contract.yaml coverage contract
  semantic/finance/     finance domain-owned Ossie models (<view>.ossie.yaml, env-agnostic) + contract.yaml coverage contract
  src/shipping/         shipping domain
    generate/           synthetic sources + dirty-data injector (seeded); CPPI reference carries updated_at
    bronze/ingest.py    shared shell: read raw → enforce_source → append bronze + quarantine
    contracts/          check.py (enforce/assert gates) + specs/*.yaml (ODCS)
    streaming/          gold_port_performance_rt RtProduct (Delta CDF SQL + native Iceberg sink schema)
    pipeline.py         orchestrator: seed_store/run_bronze (demo/test)/run_batch_ingest/run_silver/run_gold/run_verify/run_synthetic/run_real
  src/finance/          finance (trade-finance) domain — same platform seams, no shipping imports
    generate/           applicants, letters_of_credit, presentations generator + dirty-data manifest
    bronze/ingest.py    finance ingest shell (source_trade_finance contract gate → bronze + quarantine)
    contracts/          check.py + specs/ (source_trade_finance + 3 gold ODCS contracts)
    streaming/          gold_document_late_presentation_ops_rt RtProduct
    pipeline.py         orchestrator: seed_store/run_bronze (demo/test)/run_batch_ingest/run_silver/run_gold/run_verify/run_synthetic/run_real
cdc/oltp/               Postgres OLTP DDL per domain (shipping_schema.sql, finance_schema.sql; wal_level=logical)
cdc/debezium/           Debezium Postgres connector configs per domain (topic routing <domain>.<entity>.cdc,
                        Avro + Apicurio converter, natural-key key)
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
  models/gold/          lc_exposure, portfolio_summary, document_discrepancies_and_causes SQL + schema.yml tests
  tests/                generic (positive) + singular gold bounds/unique-key tests
conf/spark-thriftserver.conf   Spark Thrift Server config (Delta extensions, local[2], single session)
conf/cube.js                   Cube serving config: forces cache=no-cache query rewrite (no caching/pre-aggregations)
scripts/start_thriftserver.sh  starts the Thrift Server locally or inside the Compose image
scripts/start_cube.sh          generates both domains' Cube models and starts UC + read-only Trino + shared Cube
scripts/worktree-setup.sh      links a linked worktree to the main .venv and documents PYTHONPATH
scripts/worktree-compose.sh    canonical Compose wrapper: isolated project/ports in worktrees + single-stack guard
docker-compose.worktree.yml    isolated host-port override for ticket worktrees
scripts/static_check.py        mechanical CODING_STANDARDS checks (import boundaries, AGENTS pointer, secret hygiene)
scripts/select_tests.py        resolves changed paths via test-map.json to targeted CI jobs/pytest targets
scripts/run_selected_tests.py  runs one CI job's selected test targets from TEST_TARGETS JSON
test-map.json                  changed-path -> targeted job/test map (first-match rules; trivial docs select none)
trino/catalog/          shipping_dev.properties + finance_dev.properties (read-only UC Iceberg REST catalogs, local fs)
                        + uniform_gate.properties (ADR 0008 no-HMS validation gate) + gitignored metastore/
dags/shipping_batch_ingest.py   Airflow DAG: shipping_batch_ingest (reference/watermark bronze only)
dags/shipping_batch_transform.py Airflow DAG: shipping_batch_transform (dbt silver → gold → verify)
dags/finance_batch_ingest.py    Airflow DAG: finance_batch_ingest (CDC-only preflight guard)
dags/finance_batch_transform.py Airflow DAG: finance_batch_transform (dbt silver → gold → verify)
tests/
  unit/                 pure Python/SQL logic + static checks (fast, no Delta I/O):
                        test_auth.py, test_dag.py, test_domain_isolation.py, test_paths.py,
                        test_generate.py / test_finance_generate.py (generator determinism/faults),
                        test_cdc_schema.py, test_kafka_cdc.py (topic/connector config),
                        test_trino.py / test_uniform_gate.py / test_serving_auth.py (catalog config,
                        UniForm freshness metadata), test_uc.py (naming/ensure idempotency),
                        test_streaming_rt.py (trigger/native Iceberg/single-writer config),
                        test_rt_sql.py (RT product SQL via Spark temp views),
                        test_semantic_generation.py (Ossie→Cube determinism/env/metric mapping/no preagg),
                        test_semantic_runtime.py (Cube Compose wiring: pinned 1.7 image, ports, read-only model
                        mount, one read-only Trino connection, no-cache/preagg config, combined domain output),
                        test_traceability.py, test_docs_references.py
  contract/             ODCS YAML validity (shipping + finance) + ODCS↔Avro alignment/evolution (test_avro_contracts.py)
                        + canonical Ossie models/coverage/converter pin (test_semantic_models.py)
  behavior/
    seam/               test_store.py (TableStore adapters; MemoryStore only here for TC-20/TC-31),
                        test_io.py (Delta roundtrip, parameterized SQL)
    shell/              test_bronze.py, test_watermark_ingest.py, test_verify.py,
                        test_finance_verify.py, test_streaming_ingest.py,
                        test_generate.py, test_finance_generate.py (CLI/seed artifacts) — all temp Delta
    streaming/          test_streaming_rt.py (CDF micro-batch SQL/MERGE on temp Delta),
                        test_streaming_rt_job.py (real stream_rt job: seeded CDF snapshots,
                        checkpoint restart, idempotent replay; no Kafka/UC/Iceberg)
    dbt/                conftest.py (session fixtures, no multiplied dbt runs) + helpers.py;
                        test_shipping_silver.py, test_shipping_gold.py,
                        test_finance_silver.py, test_finance_gold.py,
                        test_delta_cdf_merge.py (CDF window/rerun/full-refresh/SCD2)
  pipeline/             pipeline behavior e2e on explicit temp lake roots (run_synthetic) + determinism
                        (shipping + finance, zero production data/lake changes) + streaming behavior
                        (Delta CDF fixtures, temp Delta sinks, no Kafka: test_streaming_pipeline.py)
    service/            service-backed behavior tests (marker `service`): UC registration/three-part
                        read, Trino reads/bounds, Kafka/Apicurio roundtrip, Schema Registry
                        alignment, Cube semantic-layer model load/SQL-REST-GraphQL KPI parity/
                        pushdown-no-cache freshness/read-only snapshots/finance view edge
                        queries, Superset/Grafana provisioning and local stack startup; included
                        in default pytest and skip cleanly when services or seeded tables are down
  live/                 reserved for future external SaaS/production live tests (marker `live`, excluded by default)
data/lake/              Delta lake (raw/bronze/silver/gold + control) — written by make run-shipping / make run-finance only
build/cube/             generated Cube model (build/start artifact from semantic/<domain>/; gitignored, never committed)
data/reference/         vendored CPPI csv
docs/business/
  vesper-business-context.md  business strategy/context and ontology (upstream input to functional specs)
docs/functional/
  domains/<spec>/       shipping, finance: README.md (domain FR/AC) + coverage/ (TC-N + other verification)
  platform/<spec>/      ingestion, transformation, orchestration, serving, streaming, semantic-layer, behavior-harness: README.md + coverage/
  skill/<spec>/         conducting-ac-driven-dev: README.md + coverage/ (eval-driven verification)
docs/design/
  master/architecture.md   platform practice (system-level master)
  domains/                 shipping.md, finance.md (business semantics: ubiquitous language, semantic layer, business logic, data model)
  standard/                testing.md, cicd.md, plans.md (durable engineering practice)
docs/adr/                architecture decision records (0001 catalog = domain × env … 0009 Entra ID OIDC fixture)
docs/verification/      durable per-milestone verification evidence logs (commands, service state, observed results)
docs/runbooks/          durable runbooks: m4-semantic-stack.md (local semantic stack + dashboards),
                        orchestration-airflow-smoke.md (manual Airflow DAG smoke, not pytest)
docs/roadmap/roadmap.md  milestones, tickets, CI/CD test integration, storage tiering
```

## Platform vs domain

- **Platform / infrastructure** — shared lakehouse mechanics, service wiring,
  semantic-layer runtime, contracts/Avro mechanics, test harness, CI and local
  Compose: `src/data_platform/`, `dbt/shared/`, `scripts/`, `.github/`,
  `docs/functional/platform/`, `docs/design/master/`.
- **Domain functionality** — business rules, contracts specs, models, products,
  KPIs and dashboard content: `src/<domain>/`, `dbt/<domain>/`,
  `semantic/<domain>/` (M4), `docs/functional/domains/`,
  `docs/design/domains/`.
- Business context/strategy (`docs/business/`) is upstream of both. Platform
  holds no domain logic; domains do not import each other.

## Which doc first

| Question | Read |
|---|---|
| What are the rules? | `AGENTS.md` (pointers, ≤100 lines) |
| Why does Vesper exist / what is the business context? | `docs/business/vesper-business-context.md` |
| What do words mean here? | `CONTEXT.md` (module, seam, core, shell, ETL) |
| How does the system fit together? | `docs/design/master/architecture.md` (platform practice, living architecture) + `docs/design/domains/` (shipping, finance) |
| What's the delivery plan? | `docs/roadmap/roadmap.md` |
| Why these decisions? | `docs/adr/` (0001 catalog = domain × env … 0009 Entra ID OIDC fixture) |
| What should the system do? | `docs/functional/domains/<spec>/README.md` (FR/AC) + `coverage/` (tests and other verification) and `docs/functional/platform/<spec>/` |
| How do we test? | `docs/design/standard/testing.md` (layout, altitudes, real-temp-Delta rule, boundary, verification coverage/TC rules, fixtures, targeted selection) |
| How do I run/verify the M4 semantic stack and dashboards? | `docs/runbooks/m4-semantic-stack.md` |
| How do I manually smoke the Airflow DAGs? | `docs/runbooks/orchestration-airflow-smoke.md` |
| How do we plan/land work? | `docs/design/standard/plans.md` (build plan, tickets, slices) |
| How do we ship / CI? | `docs/design/standard/cicd.md` |
| What are the review standards? | `CODING_STANDARDS.md` |

## Commands

- `.venv/bin/python -m pytest tests/ -q` — default suite (excludes only `live` via `-m "not live"`; service tests included and skip when services are down; needs `JAVA_HOME` → Java 17)
- `make static-check` — `scripts/static_check.py` (mechanical coding standards) + `ruff check src scripts tests`; same gate as CI `static-check`
- `.venv/bin/python -m pytest tests/unit tests/contract -q` — fast logic/static/contract suite
- `.venv/bin/python -m pytest tests/behavior -q` / `pytest tests/pipeline -q` — real temp Delta behavior / composed e2e
- `.venv/bin/python -m pytest tests/behavior/service -m service -q` (`make test-service`) — service-backed checks (UC/Trino/UniForm gate/Kafka/Apicurio/Entra-Docker); services must be up/seeded
- `make run-shipping` — production-shaped batch run (`python -m shipping.pipeline --env <env>`); batch reference ingest (CPPI) → dbt silver → dbt gold → verify; no synthetic seed/CDC batch ingest.
- `make run-finance` — production-shaped finance batch run (`python -m finance.pipeline --env <env>`); finance is CDC-only today, so no batch reference ingest.
- `make demo-shipping` / `make demo-finance` — explicit test/demo seeded paths (`--demo --scale tiny`) for local UI/service smoke; never production ingestion.
- `make thriftserver` — foreground local Spark Thrift Server on `localhost:10000` (Compose also provides `spark-thriftserver`; `make run-shipping`/`run-finance`/dbt auto-starts one locally if absent)
- `make dbt-build` / `make dbt-silver` / `make dbt-gold` / `make dbt-test` — run dbt (`build`/`run`/`test`) against the Thrift Server for `data/lake` (`DOMAIN=finance` selects the finance project; `lake-root` override: `LAKE_ROOT=...`)
- `make trino-register` / `make trino-register-finance` — after a run, re-publish UC UniForm gold pointers and verify `shipping_dev.gold.*` / `finance_dev.gold.*` counts through Trino
- `make streaming-up` / `make streaming-down` — opt-in CDC stack (`docker compose --profile streaming`): Kafka KRaft, Apicurio, Debezium Connect, shipping/finance OLTP Postgres
- `make semantic-models` — generate both domains' Cube models from `semantic/<domain>/` Ossie inputs into gitignored `build/cube/model` (build/start artifacts; never committed)
- `make semantic-up` / `make semantic-down` — generate Cube models + Grafana dashboard JSON then start UC + read-only Trino + shared pinned Cube (`cubejs/cube:v1.7.0`; REST/GraphQL `http://localhost:4000`, SQL Postgres wire `localhost:15432`) + Superset (`http://localhost:18088`) + one-shot governed provisioning + Grafana (`http://localhost:3000`); stop Cube/Superset/Grafana
- `make semantic-test` — offline Ossie/Cube generation/runtime/dashboard config tests; `make semantic-service-test` — semantic service-backed suite (`test_cube_semantic.py`, `test_superset_governed_dashboards.py`, `test_grafana_rt_dashboards.py`, `test_semantic_stack.py` with `-m service`; also included in `make test-service`); `make bi-governed-provision` re-runs Superset dashboard provisioning; full local flow in `docs/runbooks/m4-semantic-stack.md`
- `make cdc-setup` (`DOMAIN=shipping|finance`) — create/verify topics (3 partitions), align ODCS↔registered Avro schema, register the Debezium connector
- `make streaming-bronze` (`ENTITY=container_events`), `make streaming-rt` (`DOMAIN=shipping|finance`, `PRODUCT=gold_port_performance_rt|gold_document_late_presentation_ops_rt`) — one available-now micro-batch through the streaming CLI; default triggers are 5 min (bronze) and 30 min (RT)
- `make test-streaming` — streaming subset (unit/contract/behavior streaming + streaming behavior; service-backed Kafka tests live under `tests/behavior/service`)
- `make test` / `make test-service` / `make test-live` / `make clean` — default suite / service-backed suite / reserved external live suite / cleanup
- `make test-container` — build `Dockerfile.test` and run the default non-service suite in a plain Linux container (Docker Desktop/Linux; no DinD/Docker socket)
- `make install-hooks` — install the pre-commit hygiene hook (`git diff --cached --check`) at `.git/hooks/pre-commit`
- `make worktree-setup` / `scripts/worktree-setup.sh` — link a fresh ticket worktree to the main checkout's `.venv` (see `docs/design/standard/plans.md` for `PYTHONPATH` and the single-stack resource policy); `scripts/worktree-compose.sh` is the canonical Compose entrypoint in worktrees (unique project + `docker-compose.worktree.yml` alternate ports)
- `.venv/bin/python scripts/select_tests.py --files <path>...` — inspect which jobs/tests a change selects (use `--all` for everything, `--base/--head` for a git diff)
- `.github/workflows/ci.yml` — Linux GitHub Actions: `select-tests` gates targeted jobs; `test-behavior` and `test-pipeline` are dynamic matrices (one runner per selected test file; new test files auto-added; service-backed behavior entries start UC/Trino or Kafka/Apicurio as needed); `unit-contract` is explicit; `static-check` always runs `scripts/static_check.py` + `ruff`; `cancel-in-progress` cancels superseded PR runs

## Query with Trino / DBeaver

- Trino HTTP: `http://localhost:8081` (catalogs `shipping_dev` and `finance_dev`, schema `gold`, read-only UC Iceberg REST catalogs).
- `docker compose up -d unitycatalog trino`, `make run-shipping` / `make run-finance`, then:
  `SELECT count(*) FROM shipping_dev.gold.port_performance;`
  `SELECT count(*) FROM finance_dev.gold.lc_exposure;`
  (Trino reads directly from UC's Iceberg REST catalog; no `register_table` step exists.)
- DBeaver: new **Trino** connection, driver `io.trino:trino-jdbc`, URL
  `jdbc:trino://localhost:8081/shipping_dev/gold` (or `/finance_dev/gold`), user `shipping-mart`, password empty.
  Three-part names: `shipping_dev.gold.port_performance`, `shipping_dev.gold.voyage_economics`,
  `shipping_dev.gold.container_journeys`; `finance_dev.gold.lc_exposure`,
  `finance_dev.gold.portfolio_summary`, `finance_dev.gold.document_discrepancies_and_causes`.
- Serving scope (ADR 0007/0008/0009): local dev Trino reads the mounted `file://` lake with no standing keys.
  Vended MinIO/S3 credentials and Entra ID OIDC (U2M/M2M) require the M5 MinIO target and a real Entra tenant
  supplied via environment (`.env.example`; never committed) — no vending/auth is faked locally.
- Streaming (M3): `gold_port_performance_rt` / `gold_document_late_presentation_ops_rt` are native Iceberg tables written
  by Spark through UC's Iceberg REST catalog (`UC_STORAGE_ROOT_TABLES=${PWD}/data/lake` on the local UC
  service; tables materialize under `data/lake/__unitystorage/tables/...` as `ICEBERG`/`MANAGED` in UC) and
  read by Trino through the same `shipping_dev`/`finance_dev` catalog — no Delta/UniForm step for `*_rt`.
  Debezium/Apicurio use the native Apicurio API and Apicurio's Confluent-compatible `ccompat/v7` API serves
  schema registration/alignment; checkpoints live under `data/lake/<domain>/_streaming/checkpoints` (or `--checkpoint`).
- Semantic layer (M4): `make semantic-models` / `make semantic-up` generates and mounts both domains' Cube
  models and starts Cube + Superset + Grafana (governed KPI and RT operations dashboards); full local flow and
  M5/M6 limits live in `docs/runbooks/m4-semantic-stack.md`. Cube REST/GraphQL at `http://localhost:4000/cubejs-api/...` (local placeholder Bearer JWT signed
  with `CUBEJS_API_SECRET`, default `local_cube_dev_secret`) and SQL API (Postgres wire) at `localhost:15432`
  (user/password `cube`/`cube`). Queries push down to read-only Trino with `cache=no-cache` (`conf/cube.js`)
  and no pre-aggregations; Cube writes nothing to Trino, UC or the lake.

## Environment

- Python 3.11 (`requires-python = ">=3.11,<3.12"`), Spark 4.0.5 + Delta 4.4.1 + Unity Catalog 0.8.0 (UC Spark connector `io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0`, UniForm converter `io.delta:delta-iceberg_2.13:4.4.1`), local pip + Java 17
- dbt: optional `dbt` extra (`dbt-spark[pyhive]==1.11.1`, dbt-core 1.10+ — Spark 4 support); projects in `dbt/shipping/` and `dbt/finance/` (shared macros in `dbt/shared/macros/`)
- Airflow (Compose): image carries Spark 4.0.5 + Delta 4.4.1 + dbt (`requirements-airflow.txt`) and mounts `dags/`, `src/`, `dbt/`, `conf/`, `.dbt_deps/ivy` and `./data` at the same host path so `dags/<domain>_batch_ingest.py` and `dags/<domain>_batch_transform.py` run the shared pipeline/dbt shells; on a memory-constrained Docker Desktop VM (≈4 GB) stop `trino`/`unitycatalog`/streaming services while the batch DAG or streaming Spark jobs run, or raise VM memory. Live DAG runs are a manual smoke documented in `docs/runbooks/orchestration-airflow-smoke.md`; pytest only checks our DAG definition/callable bindings (`tests/unit/test_dag.py`).
- Spark streaming extra packages: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5` (Kafka source, resolved by the streaming CLI) and `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0` (native Iceberg REST sink for `*_rt`); both are fetched from Maven via `spark.jars.packages` on first use
- Streaming stack (Compose profile `streaming`): `kafka` (`apache/kafka:3.9.0` KRaft, port 9092), `apicurio` (`apicurio/apicurio-registry-mem:2.6.2.Final`, port 8088 → ccompat `/apis/ccompat/v7`), `debezium` (`debezium/connect:2.7.3.Final`, port 8083), `oltp-shipping` (5433), `oltp-finance` (5434); connector configs in `cdc/debezium/`, DDL in `cdc/oltp/`
- Spark Thrift Server: `conf/spark-thriftserver.conf`; Compose service `spark-thriftserver` (`apache/spark:4.0.5-scala2.13-java17-python3-ubuntu`, port 10000); jars resolved into `.dbt_deps/ivy`
- Auth: Entra ID OIDC fixture is env-driven and disabled by default; names in `.env.example`, contract in `docs/adr/0009-entra-id-oidc-fixture.md` (no secrets in the repo)
- Java: `/opt/homebrew/opt/openjdk@17` (`export JAVA_HOME=...`)
- Colima `fakeworld-pool-0` VM exists but has no Java/py3.11 — local run is the path
