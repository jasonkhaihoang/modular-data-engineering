# Master Architecture — modular-data-engineering

**Status:** accepted · living system-level platform architecture (current target M2–M6). Domain designs: [shipping](../domains/shipping.md), [finance](../domains/finance.md). Functional specs: [domains](../../functional/domains/), [platform](../../functional/platform/). Decisions: [ADR 0001](../../adr/0001-catalog-domain-env.md) … [ADR 0010](../../adr/0010-pipeline-framework-boundary.md). Roadmap: [`docs/roadmap/roadmap.md`](../../roadmap/roadmap.md).

Domain designs carry business semantics only — ubiquitous language, semantic layer and KPIs, business logic, conceptual data modeling. All engineering, coding and testing practice lives here in the master architecture.

## Platform vs domain boundary

The repository separates shared platform/infrastructure functionality from
domain business logic so a change can be classified before it is made.

| Layer | Owns | Lives in | Must not |
|---|---|---|---|
| **Platform / infrastructure** | Lakehouse seams, shared ingestion/transformation/streaming shells, dbt batch engine, orchestration, catalog/serving, semantic-layer runtime (Ossie validation/transpilation, Cube), contract/Avro mechanics, behavior-test harness, CI and local service wiring | `src/data_platform/`, `dbt/shared/`, `scripts/`, `.github/`, Compose and runtime config, `docs/functional/platform/`, `docs/design/master/` | Contain domain business rules or import `shipping` / `finance` |
| **Domain functionality** | Domain language and business rules, contracts/specs, generators, dbt models, streaming products, domain pipelines/DAG bindings, semantic models, KPIs and dashboard content | `src/<domain>/`, `dbt/<domain>/`, `semantic/<domain>/` (M4), `docs/functional/domains/<domain>/README.md`, `docs/design/domains/<domain>.md` | Import another domain or duplicate platform mechanics |

**Change classification:** if a change alters a shared mechanism every domain
uses, it is platform/infrastructure; if it changes what one domain means,
calculates or exposes, it is domain functionality. A change that does both is
split into a platform change plus domain wiring. `test_domain_isolation.py`
enforces that platform imports neither domain and domains never import each
other.

## 1. Principles

1. Application code follows **Data → Calculation → Shell → Seam → Adapter** (§1.1): calculations are pure and unit-tested; shells own workflow and effects; seams are I/O interfaces and adapters perform I/O. Batch silver/gold transformations are **dbt SQL models**; ingestion and streaming shells call pure PySpark micro-batch calculations.
2. One shared platform (`data_platform`); domains (`shipping`, `finance`) own their data models, contracts, SQL, streaming jobs, dbt projects and semantic models. Platform holds no domain logic; domains do not import each other.
3. **One writer per table:** streaming owns bronze CDC tables and `*_rt` products; dbt owns standard silver/gold; batch ingestion owns snapshot/reference bronze.
4. Contracts are code: ODCS source and product contracts per domain; Avro + Schema Registry are the wire form of CDC source contracts; structural gate at the producer; lakehouse business rules enforced by dbt data tests and unit tests at silver/gold; bronze quarantine is the safety net.
5. Store injection seam: shells and the orchestrator receive a `TableStore` seam (`DeltaStore` for real and temporary Delta lakes; `MemoryStore` only as the explicit seam adapter test for TC-20/TC-31); entrypoints and test harnesses wire concrete adapters.
6. Airflow orchestrates batch, never executes Spark: per domain `*_batch_ingest` (reference/watermark only) and `*_batch_transform` (dbt silver → gold → verify) DAGs; independent `<domain>_stream_ingest` / `<domain>_stream_transform` services own streaming. Airflow DAG tasks and streaming mains are entrypoints that wire adapters and invoke the domain orchestrator; schedules live on DAG entrypoints, not in the domain binding. CDC bootstrap is one-time deployment tooling. BI/user queries use U2M; existing service principals are limited to non-interactive platform workers.
7. Batch is the default path; streaming is selective for near-real-time products; `dev | test | prod` separated at catalog level (`<domain>_<env>`, schemas `bronze|silver|gold`); Ossie is the canonical semantic model executed by Cube.
8. The semantic layer is platform runtime over domain-owned Ossie inputs: one shared Cube deployment, domain-prefixed cubes/views, build-time generation with the pinned Apache Ossie Cube converter, and Trino pushdown with no cache/pre-aggregations.

### 1.1 Code architecture — Data, Calculations, Shells, Seams, Adapters

An application is **Data, Calculations, Shells, Seams, and Adapters**. Calculations are pure and unit-tested; shells orchestrate workflow and side effects; the **orchestrator** is the top-level application shell; **seams** are interfaces at the I/O edge and **adapters** implement them and perform I/O. Entrypoints and test harnesses wire concrete adapters and invoke the orchestrator; shells and calculations depend only on seams/calculations, never on concrete adapters. Deep modules apply to all kinds — calculations, shells, seams, adapters — and shallow pass-throughs fail the deletion test.

| Kind | Rule | Repo examples |
|---|---|---|
| **Data** | Inert facts and declarations; no behaviour, ordering or I/O | domain rule constants/tables, ODCS specs, `DomainBinding` values, resolved addresses |
| **Calculation** | Pure logic: explicit inputs and returns, no side effects; unit-tested; may be a deep module composed of smaller calculations | contract gates/product invariants, logical table layout resolution, watermark selection core, dbt SQL models |
| **Shell** | Imperative code owning workflow, ordering and side effects; may call other shells; collaborates via calculations and seams, never concrete adapters | ingestion, transformation, streaming and verification shells |
| **Orchestrator** | Top-level application shell that sequences the other shells | domain pipeline/orchestration shell |
| **Entrypoint** | Outer trigger shell and composition root for one execution context: wires concrete adapters, invokes the orchestrator/shell, owns delivery concerns (schedule, exit code) | CLI `main`, Airflow DAG task, streaming service main, test harness |
| **Seam** | Interface at the I/O edge that shells depend on | `TableStore` Protocol |
| **Adapter** | Concrete implementation of a seam that performs the I/O | `DeltaStore`, `MemoryStore`, Unity Catalog and Trino adapters |

```text
entrypoint / test harness (wires concrete adapters)
  └─▶ orchestrator (top-level application shell)
        ├─▶ sub-shells (ingestion / transformation / streaming / verify)
        │     ├─▶ calculations (pure, deep modules; unit-tested)
        │     └─▶ seam (interface) ──implements──▶ adapter (I/O)
        └─▶ ...
```

- **One `DomainBinding` per domain.** The binding is declarative data; a domain may expose multiple pipeline entrypoints/DAGs for its use cases.
- **Dependency direction.** Calculations import no seams or adapters; shells import calculations and seams, never concrete adapters; only entrypoints and test harnesses construct concrete adapters.
- **Seams and adapters are separate modules.** A seam contains the interface only; adapters contain the I/O implementation. Pure address resolution and metadata parsing are calculations, not seams or adapters.
- **Deep modules only.** Apply the deletion test to every kind: a module that only re-exports or forwards calls is a shallow pass-through and should be folded into its caller until it hides a real decision.
- **Testing follows the vocabulary.** Calculations get unit/contract tests; seams/adapters get behavior—seam tests; shells get behavior—shell/streaming/dbt tests on real temporary Delta; orchestrators get pipeline e2e tests; entrypoints/DAG definitions get static/binding tests; service/live tests cover only external service boundaries.

**Deep-module vocabulary:**

- **Module**: anything with an interface and an implementation — a function, class, package, or tier-spanning slice. _Avoid_: component, service, unit.
- **Interface**: everything a caller must know to use a module correctly — type signature, invariants, ordering constraints, error modes, required configuration and performance characteristics. _Avoid_: API, signature.
- **Depth**: leverage at the interface — a deep module hides a large amount of behaviour behind a small interface; a shallow module's interface is nearly as complex as its implementation. _Avoid_: abstraction, encapsulation.
- **Leverage**: what callers get from depth — one implementation pays back across N call sites and M tests.
- **Locality**: what maintainers get from depth — change, bugs and verification concentrate in one place.
- **ETL**: Extract (seam/adapter) + Transform (calculation) + Load (seam/adapter), wrapped in a shell (orchestrator).

Seam definitions live in `data_platform/io/table_store.py`; adapters live in `data_platform/io/delta_store.py` and `data_platform/io/memory_store.py`; pure logical-table address resolution lives in `data_platform/io/layout.py`. Shells import seams; entrypoints and test harnesses wire adapters. Shells call only what `TableStore` declares (`read`, `write`, `merge`, `exists`, `register`) and never reach an adapter's Spark session; source readers outside the seam are passed in as functions (`run_batch_ingest(store, read_fn=...)`). `tests/unit/test_io_boundaries.py` enforces this.

## 2. System view

```mermaid
flowchart TB
    subgraph SRC[Sources]
        PG1[(shipping OLTP<br/>Postgres)]
        PG2[(finance OLTP<br/>Postgres)]
        REF[(batch reference<br/>e.g. CPPI CSV<br/>watermark on updated_at)]
    end
    subgraph CDC[CDC + Kafka]
        DBZ[Debezium / Kafka Connect]
        K["Kafka (KRaft)<br/>topic per source table<br/>key = natural key · Avro + SR"]
    end
    subgraph LAKE["Delta lake — Silo S3 (dev/prod) — s3://lake/domain/"]
        BRZ[(bronze<br/>append-only + CDF)]
        SLV[(silver<br/>standard)]
        GLD[(gold<br/>standard)]
        RT[(gold *_rt<br/>streaming-owned)]
    end
    subgraph BATCH[Batch — Airflow -> dbt -> Spark]
        AF[Airflow DAG per domain]
        DBT["dbt project per domain<br/>dbt-spark -> domain Spark Thrift Server<br/>incremental via Delta CDF"]
    end
    subgraph STRM[Streaming — Spark Structured Streaming]
        ING[Kafka -> bronze<br/>micro-batch · 5 min]
        RTS[Delta CDF -> selected silver_rt / gold_rt<br/>micro-batch · 30 min default per product]
    end
    subgraph SERVE[Serving]
        UC[Unity Catalog<br/>domain_env catalogs]
        TR["Trino read-only<br/>Iceberg REST via UC"]
        OSSIE[semantic/<domain><br/>domain-owned Ossie]
        GEN[platform semantic generator<br/>pinned Ossie→Cube]
        CUBE[Cube semantic layer<br/>shared · domain-prefixed views<br/>pushdown · no cache]
        BI[Superset · Grafana · DBeaver]
    end
    PG1 --> DBZ
    PG2 --> DBZ
    DBZ --> K
    K --> ING --> BRZ
    REF --> BRZ
    BRZ --> DBT
    DBT --> SLV --> GLD
    BRZ -. CDF .-> DBT
    SLV -. CDF .-> DBT
    BRZ -. CDF .-> RTS
    SLV -. CDF .-> RTS
    RTS --> RT
    AF --> DBT
    BRZ -. registers .-> UC
    SLV -. registers .-> UC
    GLD -. registers .-> UC
    RT -. registers .-> UC
    TR -->|Iceberg REST: metadata + vended creds| UC
    TR -->|reads gold files with vended creds| GLD
    TR -->|reads gold files with vended creds| RT
    OSSIE --> GEN --> CUBE
    CUBE -->|pushdown SQL| TR
    BI -->|Cube SQL API| CUBE
    BI -->|ad hoc SQL| TR
```

_Diagram source: [`diagrams/system-overview.mmd`](diagrams/system-overview.mmd)_

- **Batch (default):** Airflow → **dbt** (`dbt-spark` against a Spark Thrift Server) → incremental silver + gold Delta models driven by Delta CDF.
- **Streaming (selective):** Postgres OLTP → **Debezium** → **Kafka** (Avro + Schema Registry, one topic per table, partitions by key) → **Spark Structured Streaming** micro-batch → bronze append-only (CDF) → Delta CDF → selected near-real-time silver/gold `*_rt` products.
- **Serving:** Unity Catalog (catalog + governance + credential vending; Entra ID OIDC U2M/M2M) → **Trino** (read-only Iceberg REST catalog: standard gold read as Iceberg over Delta **UniForm**, `*_rt` gold as **native Iceberg**) → **Cube** semantic layer (shared, domain-prefixed views, pushdown, no caching) → **Superset** / **Grafana** / **DBeaver**. Domain-owned Ossie models generate Cube models at build/start through the pinned Apache Ossie Cube converter.
- **Deployment:** Docker Compose now and for M5; Kubernetes with namespace topology moves to M6 for dev/QA/prod environment deployment. S3-compatible object storage on pinned Silo is the dev/prod lakehouse target; unit and non-service behavior tests keep temporary local Delta roots, while service-backed tests use Silo. MinIO Community Edition is archived/unavailable. GitHub-hosted CI and service-backed tests stay on Docker Compose. Stack target: Spark 4.x + Delta 4.x + Unity Catalog 0.8 + UC Spark connector 0.8 + dbt-spark with Spark 4 support.

## 3. Sources and CDC (Kafka)

- **OLTP source per domain:** Postgres (logical replication), seeded with synthetic shipping / trade-finance data so the stack looks production-like. Batch reference data (e.g., shipping CPPI CSV, static dimensions) lands via a batch ingest shell.
- **Debezium** Postgres connectors capture initial snapshot + INSERT/UPDATE/DELETE and publish to Kafka.
- **Non-CDC sources (reference data such as the shipping CPPI CSV):** these do not go through Debezium, Kafka or Spark Structured Streaming. A PySpark/Python batch ingestion job ingests them with **watermarking on an `updated_at` column** (assumed present on such source tables) into bronze append-only; dbt SCD2 snapshots over successive snapshots still produce SCD2 dimensions — coarser granularity than CDC, acceptable for reference data.
- **Kafka:** KRaft mode. **One topic per source table** — `<domain>.<entity>.cdc` (e.g. `shipping.container_events.cdc`, `finance.letters_of_credit.cdc`). Message key = natural key of the row.
- **Partitions:** partitions live *inside* a topic; they set consumer parallelism. Kafka preserves order only within a partition, so hashing the key to a partition keeps all changes for one entity/key in order while letting consumers scale. Default **3 partitions per topic** (configurable per topic): one partition gives total order but serial consumption; three gives parallelism with per-key ordering intact. This is a setting per topic, not one partition per table.
- **Schema format:** **Avro**, enforced by a Schema Registry (Apicurio, Confluent-compatible API). Compatibility: backward by default; schema changes are governed alongside the domain's ODCS source contract.
- **Delivery semantics:** Debezium/Kafka deliver at-least-once — Kafka Connect exactly-once source transactions are optional and add operational complexity (initial snapshots and connector restarts can replay). End-to-end **exactly-once effect** into Delta comes from Spark Structured Streaming checkpointed Kafka offsets + Delta transactional writes/append replay safety, and idempotent **MERGE on natural keys** for silver/gold. Replay is by offset reset from the checkpoint/earliest.

### Contract enforcement at the edge

- **ODCS source contract ↔ Avro schema:** the domain's ODCS source contract defines the logical source guarantee; the registered Avro schema is its wire representation. CI checks they agree (columns/types/nullability) and Schema Registry compatibility mode rejects incompatible schema evolution.
- **Producer gate:** Debezium serializes with the registered Avro schema; payloads that do not match the schema fail at the serializer and are **not published to Kafka**. Structural breaches therefore never reach bronze from the CDC path.
- **Business rules are enforced in the lakehouse, not at the registry:** schema validation is structural only — a row with an unseen LOCODE, TEU ≤ 0, or expiry before issue is still schema-valid. Hard business-rule constraints on OLTP tables are owned by the OLTP application, outside this platform. Lakehouse business rules are enforced by **dbt data tests and unit tests at silver/gold** (and streaming micro-batch transforms); the bronze contract gate + quarantine remains the safety net for non-CDC/batch sources (e.g. CPPI CSV), poison/deserialization failures, registry misses, and anything the source application did not block. Consumers route unreadable messages to quarantine instead of crashing the stream.

```mermaid
sequenceDiagram
    participant PG as Postgres OLTP
    participant DBZ as Debezium
    participant SR as Schema Registry
    participant K as Kafka topic
    participant SS as Spark Structured Streaming
    participant D as Delta bronze
    PG->>DBZ: WAL change (INSERT/UPDATE/DELETE)
    DBZ->>SR: Avro schema id
    DBZ->>K: CDC event (key = PK, partition by key)
    K->>SS: micro-batch pull
    SS->>SS: decode Avro, contract gate (quarantine on breach)
    SS->>D: append valid rows (CDF enabled)
```

_Diagram source: [`diagrams/cdc-sequence.mmd`](diagrams/cdc-sequence.mmd)_

## 4. Batch transformation layer (dbt + Spark)

- **dbt project per domain** (`dbt/<domain>/`, shipping first), future-ready for dbt Mesh/Loom cross-domain work. `dbt-spark` connects to a **Spark Thrift Server** configured with Delta extensions (`conf/spark-thriftserver.conf`; local auto-start or Compose `spark-thriftserver` via `data_platform.batch` and `data_platform.io.thriftserver`). `data_platform.dbt_plan` holds the pure run planning, `DbtRunner` in `data_platform.batch` is the shell, and `data_platform.io.thrift_process` is the server adapter. Disposable lakes share one server catalog, so each dbt invocation on one rebinds the tables it uses.
- **Airflow** triggers dbt per domain/layer (`dbt run`, `dbt test`); Spark executes the SQL. Airflow never executes Spark itself.
- **Scope:** dbt owns batch **silver and gold** models (`models/silver`, `models/gold`). Standard clean silver and gold are **catalog-managed Delta UniForm V3** tables through UC (`IcebergCompatV3` + `universalFormat.enabledFormats=iceberg` + column mapping; stable UC table identity; no external delete/recreate publish workaround); bronze, bronze quarantine and silver quarantine stay internal plain Delta (CDF enabled where needed). Temp-Delta behavior tests retain an explicit external Delta mode (V2) so dbt behavior tests do not require UC; the catalog-managed mode is validated by an isolated UC service gate. Bronze ingestion stays in the Spark ingestion shells (batch reference/watermark and streaming CDC), with contract gates and quarantine. See AC-12/AC-26 for the serving contract and AC-1/FR-2 for bronze single-writer ownership.
- **Incremental via Delta CDF (mandatory for scheduled runs):** every incremental silver/gold model uses the `delta_cdf_merge` materialization to read **only** the changed rows of its upstream Delta table for the unprocessed version window (`table_changes` on the CDF) — no full-table rescan on scheduled runs; full refresh is an explicit maintenance/rebuild operation. The model runs its transformation SQL on that change window, applies data tests, routes bad rows to the quarantine model, and **MERGEs** the change into the destination silver or gold table on natural keys. The `control.dbt_model_versions` table records the last processed Delta version per model/upstream so reruns are idempotent and CDF ranges resume after failure.
- **Modeling patterns:** dbt snapshots for SCD2 dimensions (CDF makes change capture cheap), incremental facts/aggregates, periodic snapshots and accumulated fact snapshots for gold.
- **Tests:** dbt schema tests (`unique`, `not_null`, `relationships`, `accepted_values`, custom singular tests) + dbt unit tests; AC/TC traceability cites dbt tests alongside Python tests.
- **Future:** dbt Mesh / dbt Loom across shipping and finance when the domains are split into projects/repos.

```text
Airflow domain DAG
  → dbt run --select silver
      read bronze Delta CDF window
      → SQL clean/validate (silver SQL model)
      → dbt tests + quarantine reject model
      → MERGE into silver Delta
  → dbt run --select gold
      read silver Delta CDF window
      → SQL aggregate (gold SQL model)
      → dbt tests + product contract checks
      → MERGE into gold Delta
  → dbt test
```

## 5. Streaming layer (Spark Structured Streaming + Delta CDF)

Two independent micro-batch speeds:

1. **CDC → bronze (5-minute SLA):** Spark Structured Streaming reads Kafka (Avro), applies the contract gate, appends valid rows to bronze Delta (with `delta.enableChangeDataFeed=true`), and writes rejects to the bronze quarantine table. Trigger: processing time **5 minutes**; checkpointed; no business transformation in this job.
2. **Delta CDF → selected near-real-time products (default 30-minute SLA, configurable per product 1–50 min):** for selected use cases only, Spark Structured Streaming reads Delta CDF (`readChangeFeed=true`) from bronze and/or silver, runs the micro-batch transformation (SQL syntax, same business rules as the batch model) inside `foreachBatch`, and MERGEs into the dedicated **native Iceberg** `gold_*_rt` table via the UC Iceberg REST catalog (no UniForm conversion lag). Bronze/silver CDF is the intra-lake change stream; Kafka is only the ingestion backbone.

- **Streaming products** live in the `gold` schema with an `_rt` suffix as **native Iceberg** tables written through UC Iceberg REST; any internal `silver_*_rt` staging stays Delta. They feed operational near-real-time dashboards; standard `silver`/`gold` remain batch (catalog-managed Delta UniForm V3 for Trino). Streaming RT resolves catalog-managed silver through UC table names (`source_catalog` mode) and keeps a path-mode seam for temp-Delta tests. Services are named `<domain>_stream_ingest`/`<domain>_stream_transform`, single active replica with durable checkpoints and heartbeat status; batch dbt and Spark RT stay separate implementations with shared domain rule constants and parity fixtures (AC-23, AC-25, AC-31). Domain-specific RT inventories live in the domain designs (`domains/shipping.md`, `domains/finance.md`).
- **Single writer per table:** streaming owns bronze CDC tables and `*_rt` products; dbt owns standard silver/gold; batch ingestion owns snapshot/reference bronze. No table has two writers.
- **Semantics:** event-time watermarks per stream; idempotent `foreachBatch` MERGE on natural keys; checkpoints in durable shared storage (local volume in Compose, MinIO/PVC in K8s); Delta CDF retention configured per table (e.g. 7 days local).
- **Why CDF:** incremental dbt batch models, RT micro-batches, SCD2 dimensions, and accumulated/periodic snapshots all consume the same change feed.

### 5.1 M3 implementation (ticket #30)

- **CDC transport + schema gate:** `data_platform.cdc` owns topic layout (`<domain>.<entity>.cdc`, natural-key key, 3 partitions default), ODCS→Avro derivation (row + Debezium 2.x envelope wire schema), structural validation and backward-compatibility checks, the Apicurio/Confluent-compatible registry client, the producer structural gate, and `setup.py` (topics + schema alignment + Debezium connector registration). `cdc/debezium/*.json` configures Debezium Postgres per domain; `cdc/oltp/*.sql` defines the OLTP tables. `setup.py` registers ODCS-derived envelopes for new subjects and otherwise aligns the registered schema's `after` row fields with ODCS (Debezium auto-registers its own `Envelope`), refusing misaligned schemas.
- **Streaming bronze:** `data_platform.streaming.ingest` decodes both Confluent (5-byte) and Apicurio/Debezium legacy (9-byte) Avro framing, applies the domain contract gate as a safety net, quarantines poison/contract breaches with reason codes, and appends to bronze Delta with CDF enabled using per-`batch_id` Delta `txnAppId`/`txnVersion` for idempotent checkpoint replay. `streaming.cli` runs Kafka → bronze (5 min default, `--available-now` for smoke).
- **RT products:** `data_platform.streaming.rt` + `iceberg.py` implement `RtProduct` (default 30 min, 1–50 configurable), `foreachBatch` SQL over `rt_changes` + snapshot views, idempotent natural-key MERGE, optional `retract_sql` retraction of rows leaving a product filter (same delete-then-upsert lifecycle in `DeltaRtSink` and `IcebergRtSink`), and native Iceberg sinks through UC Iceberg REST (`org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0`, catalog `uc_iceberg`, warehouse `<domain>_dev`); `DeltaRtSink` covers behavior temp sinks. Domain-owned RT products are listed in the domain designs.
- **Watermark reference ingestion:** `data_platform.watermark.ingest_watermark` appends rows newer than the persisted `updated_at` watermark (plus late new keys), quarantines bad watermarks, and leaves reruns idempotent, including after a crash between its commits; `shipping` routes `cppi` through it and dbt `silver_port_reference_history` is an SCD2 snapshot over the snapshots.
- **Live validation (local Compose):** Debezium Postgres → Kafka KRaft → Spark Structured Streaming bronze (CDF enabled; checkpoint resumed after an OLTP update) and Spark → UC Iceberg REST → native Iceberg RT products (UC `ICEBERG`/`MANAGED`) → Trino `shipping_dev`/`finance_dev` (counts/bounds match; no UniForm). Replaying the CDF window into the Iceberg sink kept the natural-key count unchanged. M5 live validation originally used a local filesystem root; the dev/prod target is now pinned Silo S3 (`s3://lake`, AC-34) with STS credential vending (AC-35). Finance Debezium connector config exists but only shipping was exercised against live Debezium; finance RT was validated from CDF fixtures against `finance_dev`.

## 6. Medallion architecture and layer responsibilities

### 6.1 Medallion layers

Platform governance owns the shared layer contract: write mode, table format,
contract placement and catalog/serving boundary. Domain designs own the
domain-specific table and semantic-view inventory per layer.

| Layer | Platform write/format rule | Contract and quality boundary | Domain ownership |
|---|---|---|---|
| **Bronze** | Append-only immutable batch history on Delta; CDF enabled where required; batch snapshots, reference/watermark ingestion and CDC streaming append valid rows; quarantine tables hold rejected rows | Source ODCS gate + quarantine schema (`reason_code`, `rejected_at`, `source_table`); no dedupe or business rules in bronze | Domain source specs, entity names and contract gates |
| **Silver** | Cleaned/conformed Delta tables via dbt incremental models; merge-after-audit; quarantine models preserve reject reasons; SCD2 snapshots where required | Domain validation rules, dbt data tests, quarantine reason codes | Domain business rules and silver models |
| **Gold (batch)** | Business products at documented grain via dbt merge-on-keys; Delta with UniForm metadata for Trino serving; product contract checks | Product ODCS contracts, domain invariants, `run_verify` checks | Domain product definitions, grains and KPIs |
| **Gold (RT)** | Streaming-owned native Iceberg `*_rt` products through UC Iceberg REST; idempotent natural-key MERGE from Delta CDF; no UniForm lag; one writer per table | Domain operational semantics and RT SQL tests; catalog serving via Trino | Domain RT product definitions and queues |

Domain-specific table names, views and product-to-layer mappings live in
`docs/design/domains/shipping.md` and `docs/design/domains/finance.md`.

### 6.2 Pipeline responsibilities

| Layer | Code | Allowed to do | Forbidden |
|-------|------|---------------|-----------|
| generate | per-domain generator | emit raw Parquet / OLTP seed data + dirty manifest | read lake, clean |
| bronze ingest | platform shells + domain contract gate | read raw/Kafka/watermark source, enforce source contract, stamp `_ingest_ts`/`_source_file`, append bronze + quarantine (immutable batch history) | dedupe, business rules |
| silver/gold batch | per-domain dbt project | incremental CDF read → SQL transform → dbt tests/quarantine → MERGE on natural keys; SCD2 snapshots | Python row logic outside dbt |
| streaming | per-domain Spark Structured Streaming jobs | Kafka → bronze append-only; CDF → selected `*_rt` silver/gold with `foreachBatch` MERGE | writing standard gold |
| contracts | platform ODCS primitives + domain specs/rules; Avro + Schema Registry | source/product gates, YAML-driven enforcement, wire-schema compatibility | transforms, I/O |
| contract gate | platform `contract_gate.py` (`ContractBreach`, `split_by_rules`) | split rows by a domain's ordered rules; the first failed rule gives the reason code, and a rule that evaluates to null rejects the row | domain rules, I/O |
| quarantine | platform `quarantine.py` + dbt reject models | single reject schema (`reason_code, rejected_at, source_table`) | layer-specific logic |
| io | platform `io/` (`TableStore` seam, UC, Trino, naming, storage root) | all Spark/Trino read/write behind logical names and configurable storage URIs | transforms |
| semantic | domain-owned `semantic/<domain>/` Ossie → platform generator → shared Cube; dashboard configs per domain | canonical metric definitions, generation-time env resolution, domain-prefixed views, pushdown to Trino, no caching | domain business logic in platform generator, duplicated metric definitions |
| orchestration | per-domain `pipeline.py` (steps), `__main__.py` and DAG (entrypoints), shared `data_platform.batch_main` CLI, `streaming.cli` entrypoint over `streaming.jobs` | sequence ingestion, dbt, streaming, verify; entrypoints build Spark, stores and sinks and read the environment | business logic; adapter construction outside entrypoints (`tests/unit/test_io_boundaries.py`) |

## 7. Module map (repo layout)

Repository layout, module responsibilities, doc routing, and local commands live in [`docs/REPO_MAP.md`](../../REPO_MAP.md).

Platform shells hold mechanics parameterized by domain rules; domain bindings inject contract gates, SQL transforms, keys, and assertions. `paths.py` and `uc.py` centralize `<domain>_<env>` naming and the configurable storage root.

## 8. Serving, semantic layer, contracts and visualization

- **Catalog + query:** Unity Catalog `<domain>_<env>` catalogs (`bronze|silver|gold` schemas, including `*_rt` tables) are the governance/catalog plane: table identity, privileges, and short-lived credential vending. Spark/dbt write clean silver and standard gold as catalog-managed Delta **UniForm V3** through UC; bronze, bronze quarantine and silver quarantine stay internal plain Delta; streaming writes `gold_*_rt` as **native Iceberg** through UC Iceberg REST (AC-12).
- **Trino serving path:** Trino runs read-only (`iceberg.security=read_only`) with the Iceberg connector, one catalog per `<domain>_<env>` (`trino/catalog/<domain>_<env>.properties`), against UC's Iceberg REST catalog (`/api/2.1/unity-catalog/iceberg`). Dev/prod uses the Silo S3 catalog (`s3://lake/...`) with `iceberg.rest-catalog.vended-credentials-enabled=true` and no static keys; UC assumes the configured STS role (`sts_endpoint` + `role_arn`) and vends short-lived credentials (AC-35). Unit and non-service behavior tests keep explicit temporary local Delta roots; service-backed UC/Trino tests use Silo. Trino reads catalog-managed UniForm V3 standard gold/clean silver and `*_rt` native Iceberg files — **no standing object-store keys in Trino** and no external publish delete/recreate for served tables (AC-12, AC-26). DBeaver/Cube/BI query Trino.
- **Auth & governance:** Entra ID OIDC is the IdP. M5 prioritizes **U2M** end-to-end for BI/users: user token → Superset/Grafana → shared Cube security context → Trino JWT authenticator → UC authorization/vending (AC-33). Existing env-driven M2M service principals remain limited to non-interactive platform workers (Airflow, dbt/Spark Thrift Server, streaming); no elevated shared principal for user queries. UC grants/OPA enforce domain access and deny bronze/quarantine to analyst roles; the live U2M/UC/vending gate and real-tenant token exchange are recorded in [`docs/verification/m5/README.md`](../../verification/m5/README.md) (ADR 0009).
- **Contracts & quality:** ODCS per domain for source tables and products; the Avro registry schema is the wire form of the CDC source contract (producer-side structural gate + Schema Registry compatibility). Lakehouse business rules are enforced by dbt data tests and unit tests at silver/gold; runtime fail-safes: bronze contract gate + quarantine, dbt tests/quarantine models, and product asserts. Bad records are quarantined with reason codes, never silently dropped.

### 8.1 M4 semantic layer and visualization design

**Build/run flow:**

```text
semantic/<domain>/*.ossie.yaml (domain-owned, environment-agnostic)
  -> data_platform.semantic validation (pure; rejects unknown fields/metrics/relationships)
  -> data_platform.semantic generation (resolve <domain>_<env>; pinned Apache Ossie Cube converter)
  -> generated Cube model (build/start artifact; never committed; domain-prefixed cubes/views)
  -> shared Cube in platform-serving -> read-only Trino catalogs -> Unity Catalog
  -> Superset governed dashboards + Grafana RT ops dashboards via Cube SQL API
```

- **Semantic view:** a named Cube view in the semantic layer that exposes domain dimensions and metrics over underlying datasets; queries compile to SQL pushed down to Trino. It is logical — no storage, cache or pre-aggregation — not a database `CREATE VIEW`.
- **Modules and ownership:**
  - Domain input: `semantic/shipping/` and `semantic/finance/` own the Ossie model contents: datasets, fields, dimensions, relationships, metrics and AI context. Models are environment-agnostic; no domain business rules move into the platform.
  - Platform module `data_platform.semantic`: pure validation core (canonical Ossie contract + domain coverage contract — required views, gold datasets, dimensions, metrics and AI context; rejects malformed/unknown/duplicate references) + imperative generation shell (`python -m data_platform.semantic generate --domain <domain> --env <env>`: resolve `<domain>_<env>`, invoke the pinned `apache-ossie-cube` converter from `apache/ossie-converters/cube`, verify domain-prefixed views/cubes, metric provenance and absence of pre-aggregations/caching, write build/start output atomically). The converter is a pinned Git dependency at `apache/ossie-converters` commit `fb84844e4a24c2db009b94573c3584e628661fc1` (`cube/`); the generated model is written under the gitignored `build/cube/model` directory, so generated Cube files are build artifacts, not committed and there is no committed generated-file drift.
  - Serving/BI wiring: one shared Cube deployment in `platform-serving` (Cube 1.7+); domain-prefixed generated cubes/views; one Trino read-only connection able to query both domain catalogs. Superset (`platform-bi`) and Grafana query Cube's SQL API; `dashboards/<domain>/` holds versioned dashboard content, imported at startup by a platform provisioning script. M5 U2M token propagation is Cube → Trino (JWT) → UC with per-user security context; local auth-disabled fallback is explicit dev-only, and no shared elevated principal is used for user queries (AC-33).
- **Domain semantic inventories:** Ossie dataset inventories, Cube view names and domain-specific semantic decisions live in the domain designs (`domains/shipping.md`, `domains/finance.md`). The platform enforces domain-prefixed views, generation-time environment resolution, no pre-aggregations/caching and the Ossie model contract.
- **Execution rules:** Cube exposes SQL (Postgres wire), REST and GraphQL; every query pushes down to read-only Trino; **no pre-aggregations or caching**; Cube writes nothing to Trino/UC/lake. Domain-prefixed cubes/views prevent collisions in the shared deployment. Environment is selected at generation time, so one generated model serves the selected `<domain>_<env>` catalogs.
- **Dashboard and visual gate:** Superset is the governed KPI surface for both domains; Grafana is the RT operations surface, querying Cube's SQL API (not direct Trino). Before full dashboard work, one thin dashboard per domain (representative KPI content identified in the domain designs) is built in Superset and Metabase for a visual comparison; the priority is balanced clarity and readability. The chosen tool is recorded before full M4 dashboards.
  - **Visual-gate outcome (M4 #44, recorded in [`docs/verification/m4/visual-gate.md`](../../verification/m4/visual-gate.md)):** thin shipping (`shipping_port_performance`) and finance (`finance_document_discrepancies` / `finance_discrepancy_causes`) prototypes ran in both Superset and Metabase over Cube's SQL API with no duplicated metric formulas. After reviewing the captured surfaces for balanced clarity and readability, **Superset remains the governed KPI tool** and **Metabase stays prototype-only as the fallback** (not a permanent stack dependency). The report records the evaluation evidence, KPI parity, runbook and cleanup; this is the implementer decision from the visual review, and no separate user approval is claimed.
  - **Governed Superset implementation (M4 #45):** `dashboards/<domain>/governed.yaml` is the versioned source for full KPI dashboards covering every semantic view in each domain contract; the permanent `superset` service plus one-shot `superset-provision` service (lightweight pinned provisioning image) import them idempotently at startup over Cube's SQL API.
  - **Grafana RT operations implementation (M4 #46):** `dashboards/<domain>/operations_rt.yaml` is the versioned source for the near-real-time operational dashboards; `render-grafana` emits deterministic JSON into `build/grafana/dashboards`, loaded by Grafana file provisioning at startup through the versioned `conf/grafana/provisioning/` datasource (`cube:15432`, Postgres wire) and provider. No Grafana dashboard connects directly to Trino.
- **Testing/CI strategy:** offline unit/contract tests validate Ossie model contracts, env resolution, domain-prefixed generation, deterministic output, rejection of malformed inputs and absence of pre-aggregations/caching. Service-backed behavior tests (marker `service`, Compose UC/Trino/Cube/Superset/Grafana; new `semantic` service kind in the targeted-test selector, skipping cleanly when services or seeded tables are down) verify model load, Cube SQL/REST/GraphQL queries, pushdown/no-cache freshness, parity with gold/Trino, read-only snapshots and provisioned dashboards; they never create synthetic tables.
- **AC mapping:** AC-27 → domain Ossie model contract + platform validation/generation with domain-prefixed deterministic output; AC-28 → Cube/Trino pushdown, no cache and KPI parity; AC-29 → Superset/Grafana governed dashboards, versioned provisioning and visual-gate decision; AC-30 → offline + service-backed semantic test harness and [M4 semantic stack runbook](../../runbooks/m4-semantic-stack.md).

### 8.2 M5 governance and credential-vending implementation

- **Compose governance overlay:** `docker-compose.governance.yml` adds a local OIDC fixture (`conf/oidc/server.js`), reuses the base pinned Silo S3-compatible store, auth-enabled Unity Catalog (OIDC issuer/audience allowlist, encryption key, STS-only credential vending), Trino with OIDC/JWT authentication (`trino/config-jwt.properties`), Cube U2M (`CUBE_U2M_ENABLED=true`, JWKS verification, per-user security context, per-user Trino driver), and OIDC login configuration for Superset/Grafana. The default local stack runs auth-disabled but uses Silo for batch, serving, Airflow and streaming storage at the stable `silo.localhost` DNS endpoint (`extra_hosts: silo.localhost:host-gateway` for containers; no host LAN-IP detection). Trino keeps one catalog template per domain and renders `s3.endpoint` from `TRINO_S3_ENDPOINT` at startup. Local unit/non-service tests remain on temp filesystem Delta and service-backed tests use Silo.
- **Identity path:** U2M users authenticate via Entra/local OIDC. Superset/Grafana initiate OIDC login; Cube SQL `checkSqlAuth` verifies the JWT against JWKS, emits a per-user `securityContext` containing the bearer token, and `driverFactory` creates a Trino client with that token and user; Trino authenticates the JWT and forwards the per-user principal to UC authorization. UC exchanges the upstream OIDC access token at `/api/1.0/unity-control/auth/tokens` for a UC internal token; UC users/grants decide catalog/schema/table access (gold/clean silver allowed for own domain; bronze/quarantine/other-domain denied). A real Entra app/service principal (`mde-governance-u2m`) and delegated token exchange were verified; credentials remain env-driven.
- **Credential vending:** UC stores an S3-compatible access-key credential encrypted with `UC_SERVER_CREDENTIAL_ENCRYPTION_KEY` and an external location with endpoint/path-style settings. `S3_STS_ENDPOINT` and `S3_STS_ROLE_ARN` are required in dev/qa/prod; the credential carries `role_arn`/`sts_endpoint`, and `POST /api/2.1/unity-catalog/temporary-path-credentials` signs STS `AssumeRole` against Silo and vends short-lived, path/privilege-scoped session credentials. Trino's S3 catalog config sets `iceberg.rest-catalog.vended-credentials-enabled=true` and contains no static object-store keys. Static-key vending mode is removed from dev/qa/prod; root/bootstrap S3 credentials remain env values (local dev fixture defaults in Makefile/Compose, overridden in qa/prod); production requires a deployed S3-compatible STS role via env.
- **Service-backed verification:** `tests/behavior/service/test_governance_service.py` runs the gate (OIDC exchange, UC grants/denial, Trino JWT, Cube U2M→Trino `current_user`, Superset/Grafana OIDC redirects, STS-backed UC credential vending); CI job `test-governance-service` executes it on the governance overlay. Service-backed UC/Trino tests use Silo storage rather than local files; `test_streaming_silo.py` covers Silo shipping/finance RT transform/checkpoint/health/Trino read, `test_streaming_silo_kafka.py` covers Kafka→bronze checkpoint restart on Silo, and `test_airflow_silo.py` covers the Airflow runtime's Silo/UC wiring (all skip cleanly when services are down). Real-tenant secrets are not committed; local CI uses the local OIDC fixture and the pinned Silo MinIO-compatible fixture. The separate real Entra tenant check is an opt-in live check.

## 9. Testing strategy

Tests are organised by altitude (layout, boundary and real-temp-Delta rules in
`docs/design/standard/testing.md`): unit/contract (pure logic, static checks,
contracts) → behavior (one job at a time on real temporary Delta: seam, shell,
streaming, dbt) → pipeline (composed pipeline behavior e2e on temp Delta) → live
(opt-in external services). Test our Python logic, shells, dbt model SQL,
macros, materializations, contracts, configuration and table/control/checkpoint
semantics — never dbt Core CLI stdout/log formatting, dbt-spark adapter
internals, or Spark/Delta/UC/Trino/Kafka internals beyond ADR/TC requirements.

- **Unit + contract (fast logic/static):** `tests/unit/` covers pure Python
  logic (generators, CDC schema/topics, trigger bounds, catalog/path config,
  RT product SQL via Spark temp views, docs/test-reference checks);
  `tests/contract/` covers ODCS YAML validity, YAML-driven gates, ODCS↔Avro
  alignment/evolution and the producer structural gate (Spark frames only, no
  lake writes). Defends AC-1, AC-2, AC-3, AC-8, AC-9.
- **Behavior — seam / shell / streaming / dbt (real temporary Delta):**
  `tests/behavior/seam/` covers TableStore adapters (`MemoryStore` only as the
  explicit seam adapter for TC-20/TC-31) and Delta/parameterized-SQL
  primitives; `tests/behavior/shell/` covers one Python job at a time (bronze,
  watermark, verify, generator CLI/seed, streaming bronze micro-batch) on temp
  Delta; `tests/behavior/streaming/` covers RT SQL/MERGE and the real
  `stream_rt` job on temp Delta CDF fixtures/snapshots with checkpoint restart
  and idempotent replay; `tests/behavior/dbt/` splits shipping/finance
  silver/gold plus CDF-window/rerun/full-refresh/SCD2 materialization against
  tiny temp Delta fixtures through the Spark Thrift Server, with session
  fixtures in `tests/behavior/dbt/conftest.py` so splitting files does not
  multiply dbt runs. No production `data/lake/` writes; `MemoryStore` is not
  used in behavior/pipeline paths. Defends AC-1, AC-2, AC-14.
- **Pipeline — composed behavior (real temporary Delta):**
  `tests/pipeline/test_shipping_pipeline.py` and
  `tests/pipeline/test_finance_pipeline.py` run `run_synthetic(... lake_root=...)`
  for generate → bronze → dbt silver → dbt gold; `run_verify` tests read the
  same temp lake via `DeltaStore`; determinism asserts equal frames and zero
  production lake changes; `tests/pipeline/test_streaming_pipeline.py` covers
  fixed-version CDF fixtures, temp Delta sinks and deterministic streaming
  behavior runs. Defends AC-5, AC-6, AC-7, AC-15, AC-16, AC-17, AC-18,
  AC-19, AC-25.
- **DAG definition + real smoke e2e:** `tests/unit/test_dag.py` asserts each
  domain's Airflow DAG defines the five ordered batch stage tasks and binds them
  to the domain `pipeline.py` callables. Defends AC-10, AC-11. Live
  `docker compose up` + triggered Airflow DAG runs are a runbook/manual smoke
  (`docs/runbooks/orchestration-airflow-smoke.md`), not pytest. The local
  pipeline smoke is `make run-shipping` / `make run-finance` (AC-4); the Compose
  stack runs Postgres → Debezium → Kafka → Spark Structured Streaming → bronze
  → dbt → silver/gold → UC/Trino/Cube.
- **Service-backed (marker `service`, default-included, skip when services are down):** `tests/behavior/service/test_uc.py`
  covers UC registration + three-part Spark reads; `tests/behavior/service/test_trino.py`
  covers Trino-via-UC-Iceberg-REST count parity and bounds;
  `tests/behavior/service/test_streaming_silo.py` covers Silo RT transform checkpoints/health and Trino read;
  `tests/behavior/service/test_streaming_silo_kafka.py` covers Kafka→bronze checkpoint restart on Silo;
  `tests/behavior/service/test_streaming_container.py` covers block and recovery of the real ingest container;
  `tests/behavior/service/test_airflow_silo.py` covers the Airflow runtime's Silo/UC wiring;
  `tests/behavior/service/test_kafka_cdc.py` covers topic partitions/Avro roundtrip;
  `tests/behavior/service/test_avro_registry.py` covers registered-schema alignment;
  `tests/behavior/service/test_cube_semantic.py`, `test_superset_governed_dashboards.py`,
  `test_grafana_rt_dashboards.py` and `test_semantic_stack.py` cover the local
  semantic stack (startup provisioning, KPI parity, pushdown/no-cache, read-only
  snapshots). Service tests assert only our observable integration contracts and
  require seeded pipeline/RT tables (never creating synthetic tables); pure
  catalog/auth config assertions stay in unit tests. Defends AC-12, AC-13, AC-21,
  AC-22, AC-23, AC-26, AC-28, AC-29, AC-30, AC-34.
- **Serving governance:** `tests/unit/test_trino.py`,
  `tests/unit/test_uniform_gate.py`, `tests/unit/test_serving_auth.py` and
  `tests/unit/test_auth.py` cover UC Iceberg REST catalog config/read-only/no
  static S3 keys, UniForm freshness metadata logic and secret-free auth env
  config; `tests/behavior/service/test_trino.py` covers the UC Iceberg REST
  listing and Trino read; `tests/behavior/service/test_governance_service.py`
  covers the service-backed OIDC/U2M, UC grants/denial, Cube/Trino JWT and
  S3-compatible credential-vending gate. TC-64/TC-65/TC-66/TC-86/AC-26/AC-33 are covered;
  the dev/prod Silo storage configuration and STS vending contract are covered by
  `tests/unit/test_storage.py`, TC-87/TC-88/TC-89 and the service-backed
  `tests/behavior/service/test_uc.py`/`test_trino.py`/`test_governance_service.py`
  on Silo (TC-90/TC-91, AC-34/AC-35); non-service unit/behavior tests keep local
  temporary Delta roots. Defends AC-26, AC-33, AC-34 and AC-35.
- **Domain isolation:** `tests/unit/test_domain_isolation.py` asserts each
  domain's catalog/path names and that domains do not share or collide
  namespaces. Defends AC-20.
- **CDC transport + streaming ingest:** `tests/contract/test_avro_contracts.py`
  checks ODCS ↔ Avro alignment (including `after` row fields),
  incompatible-schema rejection and the producer structural gate;
  `tests/unit/test_kafka_cdc.py` covers topic shape/natural-key ordering and
  connector routing; `tests/behavior/shell/test_streaming_ingest.py` covers
  micro-batch gate/quarantine/checkpoint replay for both wire framings;
  `tests/behavior/service/test_kafka_cdc.py` + `tests/behavior/service/test_avro_registry.py` cover
  live Kafka/Apicurio outcomes. Defends AC-21, AC-22.
- **Blocked streaming services:** `streaming.jobs.supervise` separates configuration
  mistakes (`ConfigurationError`: report `blocked`, wait for an operator) from outages and
  crashes (exit, Compose restarts). Compose cannot tell them apart by exit code under
  `restart: unless-stopped`, so a blocked service stays up. A gate error inside a micro-batch is recorded
  by the ingest shell, because Spark only keeps its text. Defends AC-36, AC-37.
- **Near-real-time products:** `tests/unit/test_streaming_rt.py` covers trigger
  bounds, native Iceberg sink config, single-writer ownership and no UniForm
  lag; `tests/unit/test_rt_sql.py` covers RT product SQL logic on temp views;
  `tests/behavior/streaming/test_streaming_rt.py` covers CDF micro-batch
  SQL/MERGE on temp Delta fixtures;
  `tests/behavior/streaming/test_streaming_rt_job.py` covers the real
  `stream_rt` job with seeded CDF snapshots, checkpoint restart and replay;
  `tests/pipeline/test_streaming_pipeline.py` covers RT examples, bronze CDF
  replay and deterministic CDF fixtures without external services. Defends
  AC-23, AC-25.
- **Watermark ingestion:** `tests/behavior/shell/test_watermark_ingest.py`
  covers `updated_at` watermark incrementality/late rows on temp Delta;
  `tests/behavior/dbt/test_delta_cdf_merge.py::test_scd2_snapshot` covers SCD2
  version creation from watermark snapshots. Defends AC-24.
- **Live M3 validation:** Compose profile `streaming` (Kafka KRaft, Apicurio,
  Debezium Connect, OLTP Postgres) exercised Debezium → Kafka → Spark
  Structured Streaming bronze (CDF + checkpoint resume) and Spark → UC Iceberg
  REST → native Iceberg RT → Trino reads (`shipping_dev.gold.port_performance_rt`,
  and the finance RT table since replaced in M4 by
  `gold_document_late_presentation_ops_rt`), with replay idempotency
  checked against the Iceberg sink. Live Kafka/registry tests live under
  `tests/behavior/service/` and skip cleanly when services are stopped; the
  governance overlay/live gate covers OIDC/U2M token propagation and
  S3-compatible credential vending; live Trino conversion freshness remains an
  ADR/M5 limitation.
- **I/O discipline:** ingestion/streaming cores take DataFrames and never
  import `io` (verified by grep in review). Defends AC-8.
- **Suite budget:** unit + contract suite < 5 min, observed as a CI job-duration
  check (`.github/workflows/ci.yml` `unit-contract` job) rather than a pytest
  assertion; the behavior/pipeline suite may run longer — both run locally now
  and join CI/CD later (see roadmap). Defends AC-9, AC-17.
- **Semantic layer (M4):** offline unit/contract checks cover Ossie validation,
  env-catalog resolution, domain-prefixed Cube generation, deterministic output
  and no pre-aggregations/caching; service-backed semantic behavior tests run
  against real Compose UC/Trino/Cube/Superset/Grafana with the `semantic`
  service metadata and skip when services are down. Defends AC-27, AC-28,
  AC-29, AC-30.
- **Traceability and docs references:** `tests/unit/test_traceability.py`
  enforces AC→design, AC→test, AC→TC, TC→test, unique TC IDs, and each
  functional spec's `coverage/README.md` `## Test cases` section; TC→test
  coverage is derived from `@pytest.mark.tc("TC-N", ...)` metadata on test
  functions across unit, contract, behavior and pipeline suites (pending TCs
  are the remaining uncovered set). Functional specs live at
  `docs/functional/<area>/<spec>/README.md`; their `coverage/` also records
  non-test verification mechanisms (smoke commands, snapshots, mutation proofs),
  checked at the evidence walk. `tests/unit/test_docs_references.py` checks
  documented test file/function references resolve. Canonical design docs =
  master architecture + domain designs.

## 10. Deployment and storage

**Storage:** dev/qa/prod batch, serving, Airflow and streaming use the pinned **Silo** S3-compatible store behind the logical root `s3://lake/<domain>/<layer>/<entity>` (Spark uses `s3a://`; UC/Trino use `s3://`). Dev uses the stable DNS endpoint `silo.localhost` (host loopback + Compose `extra_hosts: silo.localhost:host-gateway`); qa/prod override the hostname/TLS through the same env contract. Trino catalog templates render `s3.endpoint` from `TRINO_S3_ENDPOINT` at startup. Unit and non-service behavior tests keep explicit temporary local Delta roots; service-backed UC/Trino/streaming/Airflow tests use Silo. Env names are `LAKE_ROOT`, `S3_ENDPOINT_URL`, `S3_UC_ENDPOINT_URL`, `TRINO_S3_ENDPOINT`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`, `S3_REGION`, `S3_PATH_STYLE_ACCESS`, plus required `S3_STS_ENDPOINT`/`S3_STS_ROLE_ARN` for UC STS vending (static-key vending mode removed from dev/qa/prod); production uses the same contract with a managed S3-compatible service and its own STS role/endpoint. Streaming checkpoints live under `<lake_root>/<domain>/_streaming/checkpoints` and health status under `<lake_root>/_ops/streaming` (or `STREAMING_HEALTH_DIR`). Hot/cold data tiering is planned in the [roadmap](../../roadmap/roadmap.md).

**Acceptance mapping:** AC-34 covers the Silo dev/qa/prod batch+serving/Airflow/streaming lake, stable DNS/env-rendered endpoints, local-temp-vs-Silo test boundary and service-backed Silo gates; AC-35 covers STS-only UC credential vending with required env-driven `sts_endpoint`/`role_arn`, secret-free configuration and no static Trino keys, with production live validation pending operator-supplied STS secrets.

**Now (local-first):** Docker Compose brings up Postgres (OLTP + Airflow metadata), Kafka KRaft, Schema Registry, Debezium/Kafka Connect, one Spark Thrift Server per domain (`spark-thriftserver` for shipping, `spark-thriftserver-finance` for finance), each bound to its domain's UC catalog, pinned Silo storage with `lake` bucket bootstrap at `silo.localhost`, Airflow, Unity Catalog, Trino, Cube, Superset, Grafana; streaming jobs and dbt run locally or as containers with checkpoints/health on the Silo lake root. The `docker-compose.governance.yml` overlay adds the local OIDC fixture, auth-enabled UC/Trino/Cube and Superset/Grafana OIDC login for the service-backed governance gate.

**Target (M6):** Kubernetes (Docker Desktop Kubernetes locally; cluster/kind/k3s only for environment deployment, not GitHub-hosted CI or service-backed tests). M5 remains Docker Compose while adding S3-compatible storage (Silo local/CI fixture; MinIO CE archived/unavailable), credential vending and Entra ID governance. Environments are namespace suffixes on a cluster (or separate clusters for test/prod):

```mermaid
flowchart TB
    subgraph DATA["platform-data"]
        K[Kafka KRaft]
        SR[Schema Registry]
        DBZ[Debezium / Kafka Connect]
        MINIO[(Silo S3<br/>Delta lake + checkpoints)]
    end
    subgraph ORCH["platform-orchestration"]
        AF[Airflow scheduler/webserver + metadata DB]
    end
    subgraph SERVE["platform-serving"]
        UC[Unity Catalog<br/>Iceberg REST + auth]
        TR[Trino read-only]
        CUBE[Cube]
    end
    subgraph BI["platform-bi"]
        SUP[Superset]
        GRF[Grafana]
    end
    subgraph SHIP["domain-shipping"]
        PGS[(shipping OLTP Postgres)]
        SJS[shipping streaming Spark jobs]
        STDBS[shipping Spark Thrift Server]
        DBS[shipping dbt runner/project]
    end
    subgraph FIN["domain-finance"]
        PGF[(finance OLTP Postgres)]
        SJF[finance streaming Spark jobs]
        STDBF[finance Spark Thrift Server]
        DBF[finance dbt runner/project]
    end
    IDP[(Entra ID OIDC<br/>U2M + M2M)]
    PGS -->|WAL| DBZ
    PGF -->|WAL| DBZ
    DBZ --> K
    K -->|Avro CDC| SJS
    K -->|Avro CDC| SJF
    SJS -->|writes Delta bronze/silver| MINIO
    SJF -->|writes Delta bronze/silver| MINIO
    SJS -->|native Iceberg RT via Iceberg REST| UC
    SJF -->|native Iceberg RT via Iceberg REST| UC
    STDBS -->|writes Delta UniForm gold| MINIO
    STDBF -->|writes Delta UniForm gold| MINIO
    STDBS -. catalog-managed via UC Delta API .-> UC
    STDBF -. catalog-managed via UC Delta API .-> UC
    AF -->|triggers| DBS
    AF -->|triggers| DBF
    DBS -->|SQL via dbt-spark| STDBS
    DBF -->|SQL via dbt-spark| STDBF
    TR -->|Iceberg REST: metadata + vended creds| UC
    TR -->|reads gold files with vended creds| MINIO
    CUBE -->|pushdown SQL| TR
    SUP -->|SQL API| CUBE
    GRF -->|SQL API| CUBE
    UC -. validates JWT / JWKS .-> IDP
    TR -. OIDC token .-> IDP
```

_Diagram source: [`diagrams/k8s-namespaces.mmd`](diagrams/k8s-namespaces.mmd)_

- Domain namespaces own the domain's OLTP database, its Spark Structured Streaming jobs, its **per-domain Spark Thrift Server** (Spark execution stays inside the domain namespace, alongside dbt), and the dbt runner/project. Platform namespaces own shared Kafka/Schema Registry/Debezium/Silo, Airflow, serving and BI. Cross-namespace traffic is explicit (network policies/ingress); secrets stay namespace-local.
- **Metadata vs data path:** UC is the single governance/catalog plane: Spark/dbt use UC (Delta API; standard clean silver and gold are catalog-managed Delta UniForm V3; bronze/silver quarantine external plain Delta), Trino uses UC Iceberg REST (metadata + vended S3-compatible credentials on target, including dev Silo), and BI/Cube forward the user's U2M token per request (AC-33). The ADR 0008 no-HMS gate passed with catalog-managed Delta UniForm `IcebergCompatV3`; the small Postgres-backed HMS fallback remains unnecessary for local validation. Airflow runs per-domain batch ingest/transform DAGs on the configured Silo root and UC catalog; streaming services run independently with single-replica heartbeat health on the configured lake/health roots; M5 minimal operations baseline (health, freshness/quarantine checks, secret hygiene, retention/vacuum policy, restart runbook) is required before M6 Kubernetes/full-observability automation (AC-32).
- Future repo split: each domain repo carries its namespace manifests, dbt project, streaming jobs, semantic model and domain design; platform manifests stay shared (same practice, no platform repo split).

## 11. Decisions

| Decision | Choice | Why |
|----------|--------|-----|
| Catalog naming | `<domain>_<env>`, schema `bronze|silver|gold` ([ADR 0001](../../adr/0001-catalog-domain-env.md)) | domain × env isolation for the mesh and future repo split |
| Code architecture | **Data → Calculation → Shell → Seam → Adapter**; orchestrator is the top-level shell; entrypoints/tests wire adapters (§1.1) | pure calculations unit-tested; seams separated from adapters; deep modules reject shallow wrappers |
| Pipeline framework boundary | Keep Spark-native ingestion/transform core + `dbt` for batch SQL; defer `dlt` (data load tool) and Spark Declarative Pipelines (SDP) ([ADR 0010](../../adr/0010-pipeline-framework-boundary.md)) | reuse generic mechanics without a second runtime/storage/catalog/state model; revisit triggers recorded |
| Batch transforms | dbt per domain on `dbt-spark` + Spark Thrift Server; incremental on Delta CDF ([ADR 0002](../../adr/0002-dbt-batch-spark.md)) | declarative SQL, lineage, tests, CDF-optimized incremental loads |
| Streaming | Spark Structured Streaming + Kafka CDC (Postgres/Debezium, Avro + Registry) + Delta CDF; RT gold native Iceberg via UC Iceberg REST; no Flink ([ADR 0003](../../adr/0003-spark-structured-streaming-kafka-cdc.md)) | one engine (Spark), selective `*_rt` products, single writer per table; validated live in M3 |
| Semantics | Ossie canonical model → Cube execution; Trino pushdown; Superset/Grafana ([ADR 0004](../../adr/0004-ossie-first-cube-semantic-layer.md)) | vendor-neutral single source of truth for metrics; BI flexibility |
| Deployment | Compose (M5) → Kubernetes namespaces (M6, [ADR 0005](../../adr/0005-kubernetes-namespaces.md)) | domain/platform isolation; matches data mesh and repo split; CI/tests remain Compose |
| Storage | Silo S3-compatible dev/prod lake (MinIO API; local temp FS for unit/non-service tests, Silo for service-backed tests) ([ADR 0006](../../adr/0006-minio-object-storage.md)) | same lake for Spark/dbt/UC/Trino; STS vending; tiering planned |
| Serving governance | Trino read-only Iceberg REST via UC; standard gold Delta UniForm, `*_rt` native Iceberg ([ADR 0007](../../adr/0007-trino-uc-iceberg-uniform.md)) | UC governs Trino metadata/privileges/credentials; no UniForm lag for RT |
| Stack upgrade | Spark 4.x + Delta 4.x + UC 0.8 + UC Spark connector 0.8 + `delta-iceberg`; no-HMS gate **passed with catalog-managed UniForm `IcebergCompatV3`** (V2 catalog-managed blocked), HMS fallback not needed locally ([ADR 0008](../../adr/0008-spark4-delta4-uc08-upgrade.md)) | catalog-managed UniForm drops HMS; newest supported pairing |
| Auth | Entra ID OIDC, U2M + M2M, env-driven fixture ([ADR 0009](../../adr/0009-entra-id-oidc-fixture.md)) | one IdP for humans and service principals; no secrets in the repo |
| Spark runtime | local pip + Java 17 | zero infra, fast tests |
| Format | raw Parquet → Delta bronze/silver/gold | Parquet landing; Delta time-travel + schema enforcement |
| Generator | seeded, in-repo, per domain | reproducible dirty data, no credentials |
| Semantic topology | one shared Cube; domain-prefixed cubes/views; env resolved at generation time; one Trino connection over `<domain>_<env>` catalogs | simplest shared serving; no member collisions; environment-neutral Ossie models |
| Ossie conversion | pinned `apache-ossie-cube` Git dependency (`apache/ossie-converters` commit); build/start generation; generated Cube files not committed; CI verifies behavior | upstream Apache converter; no drift from committed generated artifacts; deterministic |
| BI visual gate | Superset KPI + Grafana RT via Cube SQL API; versioned configs imported at startup; thin Superset vs Metabase prototype before full dashboards | single metric definition path; repeatable provisioning; visual fit decided before full build; M4 #44 recorded Superset as governed KPI tool with Metabase prototype-only fallback (`docs/verification/m4/visual-gate.md`) |
| M5 serving format | Catalog-managed Delta UniForm V3 for standard clean silver/gold; bronze + quarantine internal plain Delta; RT native Iceberg | stable UC table identity, reliable UC metadata/auth/vending; temp-Delta tests keep explicit external mode (AC-12/AC-26) |
| M5 identity/access | U2M user path BI → shared Cube → Trino JWT → UC; platform worker principals limited to non-interactive services; UC grants/OPA deny bronze/quarantine | user-level authorization without elevated shared principal; domain/quarantine isolation (AC-33) |
| M5 orchestration/ops | Per-domain batch ingest/transform DAGs; independent streaming services; single-replica heartbeat health, freshness/quarantine checks, secret hygiene, retention/vacuum and restart runbook | clean failure/SLA boundaries; minimal M5 operational baseline before M6 automation (AC-32) |
| M5 batch/RT consistency | Separate dbt/Spark implementations; shared domain rule constants + deterministic parity fixtures | drift detection without shared runtime coupling (AC-31) |

## 12. Roadmap

See [`docs/roadmap/roadmap.md`](../../roadmap/roadmap.md) for milestone status, tickets, CI/CD test integration and hot/cold storage tiering. Milestones: M1 docs/traceability (done) → M2a–M3 CDC/streaming → M4 semantic layer + visualization → M5 S3-compatible credential vending, Entra U2M governance, catalog-managed V3 clean silver/gold serving, batch-ingest/transform DAGs, independent streaming services, minimal ops baseline and batch/RT parity (Docker Compose) → M6 Kubernetes namespaces + migration/full observability/automation → later dbt Mesh/Loom and additional domains. Evidence for M5 ACs (AC-12, AC-26, AC-31, AC-32, AC-33) is recorded under `docs/verification/m5/README.md`; the service-backed governance gate (local OIDC/U2M + S3-compatible credential vending) runs locally and in CI, with real-tenant live check credentials supplied via environment only.
