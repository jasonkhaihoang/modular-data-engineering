# Master Architecture — modular-data-engineering

**Status:** draft · complements [`docs/functional/domains/shipping.md`](../functional/domains/shipping.md) + [`docs/functional/platform/`](../functional/platform/) specs

## 1. Principles

1. Cores are pure: `DataFrame in → DataFrame out`. Shells move DataFrames; only shells touch the store.
2. One shared shell per layer → one shell-routing test per shell; one pure core per transform → one unit test per core.
3. Python for bronze/silver mechanics, SQL for gold business logic.
4. Contracts are code: ODCS YAML validated in CI, versioned with the tables they describe; enforced at runtime by `contracts/check.py`.
5. Pipeline and shells take a `store`, never concrete readers/writers — `DeltaStore` for the lake, `MemoryStore` for fake-world tests.
6. Airflow orchestrates, never executes: one DAG, one task per stage; each task invokes a `pipeline.py` stage callable with local in-process Spark. Scheduling and retries belong to Airflow; data logic stays in the shells.

## 2. System view

```mermaid
flowchart TB
    subgraph SRC[Sources]
        CPPI[CPPI CSV<br/>real, vendored]
        GEN[generator<br/>seeded synthetic]
    end
    subgraph LAKE[Local lakehouse — DeltaStore]
        RAW[(raw/ parquet)]
        BRZ[(bronze/ delta)]
        QBRZ[(bronze quarantine)]
        SLV[(silver/ delta)]
        QSLV[(silver quarantine)]
        GLD[(gold/ delta)]
    end
    subgraph CTR[Contracts — check.py]
        SC[source ODCS ×2<br/>enforce_source]
        GC[product ODCS ×3<br/>assert_product]
    end
    subgraph CAT[Catalog + query]
        UC[(Unity Catalog<br/>unity.bronze/silver/gold.*)]
        TR[Trino + Delta connector<br/>localhost:8081]
        DB[(DBeaver)]
    end
    CPPI --> RAW
    GEN --> RAW
    RAW --> BRZ
    BRZ --> SLV --> GLD
    BRZ -. rejects .-> QBRZ
    SLV -. rejects .-> QSLV
    SC -. gates .-> BRZ
    GC -. asserts .-> GLD
    subgraph TST[Tests]
        U[unit<br/>cores]
        SH[shell routing<br/>MemoryStore]
        E2E[run_fake e2e<br/>MemoryStore]
        SMK[make run smoke<br/>DeltaStore]
        CC[contract check<br/>YAML vs ODCS schema]
        DAG[shipping_mart DAG<br/>generate→bronze→silver→gold→verify]
    end
    U -. rows .-> BRZ
    U -. rows .-> SLV
    U -. rows .-> GLD
    SH -. routing .-> BRZ
    SH -. routing .-> SLV
    SH -. routing .-> GLD
    E2E -. wiring + invariants .-> GLD
    SMK -. tables on disk .-> GLD
    CC -. format only .-> CTR
    DAG -. invokes stages .-> BRZ
    DAG -. invokes stages .-> SLV
    DAG -. invokes stages .-> GLD
    DAG -. parity vs make run .-> GLD
    UC -. registers .-> BRZ
    UC -. registers .-> SLV
    UC -. registers .-> GLD
    TR -. reads .-> GLD
    DB -. SQL via Trino .-> TR
```

## 3. Layer responsibilities

| Layer | Code | Allowed to do | Forbidden |
|-------|------|---------------|-----------|
| generate | `generate/` | emit raw Parquet + dirty manifest | read lake, clean |
| bronze ingest | `bronze/ingest.py` (one shared shell) | read raw, enforce source contract, add `_ingest_ts`/`_source_file`, append bronze + quarantine (immutable batch history, never overwrite) | dedupe, business rules |
| silver clean | `silver/clean_stage.py` (one shared shell) + `clean_*.py` cores | shell: stage batch → audit (uniqueness, nulls, types, values) → atomic MERGE into silver + append quarantine; cores: pure `df→(clean, quarantine)` | file I/O in cores, SQL strings |
| gold | `gold/run_product.py` (one shared shell) + `queries/*.sql` | register views → `spark.sql` file text → assert product contract → atomic rebuild/MERGE on natural keys (even snapshot gold upserts on the snapshot key for late data) | Python-side row logic |
| contracts | `contracts/check.py` | `enforce_source(df, name)` + `assert_product(df, name)` | transforms, I/O |
| quarantine | `quarantine.py` (top-level, shared) | single reject schema: `reason_code, rejected_at, source_table` | layer-specific logic |
| io | `io/` (`TableStore` seam: `DeltaStore` + `MemoryStore`) | all Spark read/write behind logical table names | transforms |

## 4. Module map (repo layout)

```mermaid
flowchart LR
    pipe[pipeline.py<br/>orchestrates<br/>takes store] --> IO[io/<br/>TableStore seam]
    pipe --> BRZ2[bronze/<br/>ingest shell]
    pipe --> SLV2[silver/<br/>clean_stage shell + cores]
    pipe --> GLD2[gold/<br/>run_product shell + SQL]
    pipe --> CHK[contracts/check.py<br/>enforce + assert]
    BRZ2 --> IO
    SLV2 --> IO
    GLD2 --> IO
    BRZ2 --> CHK
    GLD2 --> CHK
    BRZ2 --> Q[quarantine.py<br/>shared reject schema]
    SLV2 --> Q
    GEN2[generate/] --> IO
    TST[tests/<br/>unit + fake + contract] -. tests .-> BRZ2
    TST -. tests .-> SLV2
    TST -. tests .-> GLD2
    TST -. tests .-> CHK
```

```
src/shipping_mart/
  generate/        seeds, vessels, voyages, container_events
  bronze/          ingest.py (shared shell, read_fn injected: csv vs parquet)
  silver/          clean_stage.py (shared shell) + clean_vessels.py, clean_voyages.py, clean_events.py (pure cores)
  gold/            run_product.py (shared shell) + queries/{port_performance,voyage_economics,container_journeys}.sql
  contracts/       check.py (enforce_source + assert_product)
  quarantine.py    shared reject schema
  io/              spark.py (UC catalog config), uc.py (UC client), trino.py (Trino HTTP client), paths.py, readers.py, writers.py, store.py (TableStore + UC-backed DeltaStore + MemoryStore)
  pipeline.py      orchestrate generate → bronze → silver → gold against a store
contracts/         source_*.yaml (×2), gold_*.yaml (×3)
tests/             unit/ (cores) + pipeline/test_fake_world.py (shells + e2e) + contract/ (schema validation)
data/reference/    vendored CPPI csv
trino/             catalog/unity.properties + metastore/ (local file metastore, gitignored)
```

## 5. I/O seams (the testability design)

Each core is a pure function; the shared shell per layer wires the store around it:

```mermaid
flowchart LR
    READ([store.read<br/>Delta or Memory]) --> T["core(df) — pure,<br/>unit-tested"]
    T --> OK([clean df])
    T --> Q([quarantine df + reason])
    OK --> WRITE([store.write])
    Q --> WRITE
```

- Silver example: `clean_container_events(events_df, ports_df) -> (clean_df, quarantine_df)`.
- Gold example: `run_product(spark, store, "port_performance", silver_views)` — registers temp views, executes the `.sql` file text, asserts the product contract, writes gold. Tests feed 10-row DataFrames; no files touched.
- `quarantine.py` (top-level, shared by bronze + silver) owns the single reject schema: `reason_code, rejected_at, source_table`.
- `TableStore` seam: `pipeline.py` and all shells take a `store`, never concrete readers/writers. `DeltaStore` for the lake, `MemoryStore` (namespaced temp views) for fake-world tests.

```mermaid
flowchart TB
    subgraph L1[unit — pure core, no store]
        U[clean_events df] --> UU[chispa rows]
    end
    subgraph L2[shell — one shared shell, MemoryStore]
        S[seed store → run shell] --> SS[routing ✓]
    end
    subgraph L3[e2e — run_fake, MemoryStore]
        E[bronze → silver → gold] --> EE[wiring + invariants ✓]
    end
    subgraph L4[real — pipeline.py, DeltaStore]
        P[make run] --> PP[(delta tables)]
    end
    L1 -. logic .-> L2
    L2 -. same path .-> L3
    L3 -. same path .-> L4
```

## 6. Gold SQL pattern

`gold/queries/port_performance.sql` holds the real logic (CTE per grain step); the shared `run_product` shell is ~15 lines: register views → `spark.sql(open(query).read(), args)` → `assert_product` → write. Same shape for all three products, so adding product #4 = one SQL file + one YAML + one test, zero new Python.

## 7. Contracts placement

```mermaid
flowchart LR
    S1[source_cppi.yaml] --> V[contract check<br/>CI: YAML valid vs ODCS JSON schema?<br/>format only, no data read]
    S2[source_container_events.yaml] --> V
    G1[gold_port_performance.yaml] --> V
    G2[gold_voyage_economics.yaml] --> V
    G3[gold_container_journeys.yaml] --> V
    V --> BAD{valid?}
    BAD -- no --> FAIL([fail build])
    BAD -- yes --> SHIP([merge])
```

Full ODCS v3.2.0: `fundamentals, schema, quality, sla, team, roles, support`. Source contracts pin the generator/CPPI shape; gold contracts advertise the product tables consumers may rely on.

CI checks only that each YAML is well-formed against the ODCS JSON schema (format-only, no data is read). Data-vs-contract enforcement happens at runtime: bronze validates incoming raw data against the source contracts on read (ingestion gate); the gold shell asserts output frames against the product contracts before write.

## 8. Testing strategy

- `tests/unit/test_bronze.py`, `test_silver.py`, `test_gold.py` — pure cores + shared shells on tiny frames / `MemoryStore`; chispa row equality + quarantine reason assertions. Defends AC-1, AC-2, AC-14.
- `tests/pipeline/test_fake_world.py` — `run_fake(seed)` e2e asserting wiring, schemas, gold invariants, determinism; zero Delta files touched. Defends AC-5, AC-6, AC-7, AC-15, AC-16, AC-17.
- `tests/contract/` — every `contracts/*.yaml` parses and validates against the official ODCS JSON schema. Defends AC-3.
- `tests/pipeline/` smoke — `generate --scale tiny → pipeline` (real `DeltaStore`) ends with 3 non-empty gold tables. Defends AC-4, AC-5, AC-6.
- I/O discipline is structural: cores take DataFrames and never import `io` (verified by grep in review). Defends AC-8.
- Suite wall-time (< 5 min budget) and fixed-seed determinism are asserted by `test_fake_world_deterministic`. Defends AC-9, AC-16, AC-17.
- Airflow DAG shape is asserted by `tests/unit/test_dag.py` (five ordered tasks mapped to pipeline callables). Defends AC-10; `run_verify` parity run defends AC-11.
- Live catalog/query checks: `tests/unit/test_uc.py` (UC registration + three-part Spark reads) and `tests/unit/test_trino.py` (Trino counts match lake counts, gold bounds hold); both skip unless the Compose services are up and `make run` has produced gold. Defends AC-12, AC-13.
- Traceability: `tests/unit/test_traceability.py` enforces AC→design, AC→test, AC→TC, TC→test, unique TC IDs, and a `## Test cases` section per functional spec.

## 9. Decisions

| Decision | Choice | Why |
|----------|--------|-----|
| Spark runtime | local pip + Java 17 | zero infra, fast tests |
| Format | raw Parquet → Delta bronze/silver/gold | Parquet is universal landing; Delta gives time-travel + schema enforcement where it matters |
| Silver API | Python DataFrames | row-level cleaning is procedural |
| Gold API | SQL strings + shared shell | business logic stays declarative and reviewable |
| Generator | seeded, in-repo | reproducible dirty data, no credentials |

## 10. Build order

1. `io/` + Spark fixture + layout → 2. generator (tiny) → 3. bronze ingest + tests → 4. silver clean + quarantine + tests → 5. gold SQL + shells + tests → 6. contracts ×5 (`check.py` + CI) → 7. `pipeline.py` + `run_fake` + `make run` smoke → 8. Airflow DAG (per-stage tasks, Docker Compose) + parity check → 9. UC service + UC-backed store + Trino + DBeaver path. Full fake-world harness spec: [`docs/functional/platform/fake-world-harness.md`](../functional/platform/fake-world-harness.md).

## 11. Locked decisions

- **Stack:** Spark 3.5 + Delta 3.x, Python 3.11. Stable Delta OSS pairing, fast local tests.
- **Contract breach:** quarantine + continue. Rows violating a source contract at the bronze gate go to `<entity>_quarantine` with a reason code; pipeline continues.
- **Bronze writes:** check-then-append, never overwrite; quarantine tables append-only (reject history preserved).
- **Silver WAP:** pre-merge batch audit on the staged batch, then ACID-atomic MERGE. Full clone/swap only for stateful tables (SCD2, cross-batch validation).
- **Gold writes:** atomic rebuild or MERGE on natural keys (e.g. port × month) + post-build reconciliation tests. Even snapshot-history gold MERGEs: late-arriving data can still change the current/last month, so append-only ever is wrong — upsert on the snapshot key.
- **Generator scales:** two presets — `tiny` (~100s rows, unit/smoke) and `small` (~10k events, demo). Same seeded code path, scale is a row-count multiplier.
- **Query layer:** Trino Delta Lake connector on `localhost:8081`, catalog `unity`. OSS Unity Catalog exposes no Hive-metastore API, so Trino uses a local file metastore and `make trino-register` registers the gold Delta tables under `unity.gold.*` (same files UC registers). Keeps three-part names aligned without a second metastore service.
- **Build scope:** slice-by-slice per §10 build order, one slice per PR.
