# Master Architecture — modular-data-engineering

**Status:** draft · complements [`docs/functional/functional-spec.md`](../functional/functional-spec.md)

## 1. Principles

1. Transforms are pure: `DataFrame in → DataFrame out`. I/O only at edges.
2. One seam per transform → one unit test per transform.
3. Python for bronze/silver mechanics, SQL for gold business logic.
4. Contracts are code: ODCS YAML validated in CI, versioned with the tables they describe.

## 2. System view

```mermaid
flowchart TB
    subgraph SRC[Sources]
        CPPI[CPPI CSV<br/>real, vendored]
        GEN[generator<br/>seeded synthetic]
    end
    subgraph LAKE[Local lakehouse]
        RAW[(raw/ parquet)]
        BRZ[(bronze/ delta)]
        SLV[(silver/ delta)]
        GLD[(gold/ delta)]
    end
    subgraph CTR[Contracts]
        SC[source ODCS ×2]
        GC[product ODCS ×3]
    end
    CPPI --> RAW
    GEN --> RAW
    RAW --> BRZ --> SLV --> GLD
    SC -. describes .-> RAW
    GC -. describes .-> GLD
    TEST([pytest +<br/>contract check]) -. guards .-> LAKE
    TEST -. guards .-> CTR
```

## 3. Layer responsibilities

| Layer | Code | Allowed to do | Forbidden |
|-------|------|---------------|-----------|
| generate | `generate/` | emit raw Parquet + dirty manifest | read lake, clean |
| bronze ingest | `bronze/ingest_*.py` | read raw, add `_ingest_ts`/`_source_file`, schema-conform | dedupe, business rules |
| silver clean | `silver/clean_*.py` | pure `df→df` + quarantine split | file I/O, SQL strings |
| gold | `gold/queries/*.sql` + `gold/build_*.py` | one SQL query per product, thin wrapper | Python-side row logic |
| io | `io/` | all Spark read/write | transforms |

## 4. Module map (repo layout)

```mermaid
flowchart LR
    pipe[pipeline.py<br/>orchestrates] --> IO[io/]
    pipe --> BRZ2[bronze/]
    pipe --> SLV2[silver/]
    pipe --> GLD2[gold/]
    BRZ2 --> IO
    SLV2 -. no dep .-> IO
    GLD2 --> IO
    GEN2[generate/] --> IO
    TST[tests/<br/>mirrors src] -. tests .-> BRZ2
    TST -. tests .-> SLV2
    TST -. tests .-> GLD2
```

```
src/shipping_mart/
  generate/        seeds, vessels, voyages, container_events
  bronze/          ingest_vessels.py, ingest_voyages.py, ingest_events.py, ingest_cppi.py
  silver/          clean_vessels.py, clean_voyages.py, clean_events.py, quarantine.py
  gold/            queries/{port_performance,voyage_economics,container_journeys}.sql
  gold/            build_port_performance.py, ...
  io/              paths.py, readers.py, writers.py, spark.py
contracts/         source_*.yaml (×2), gold_*.yaml (×3)
tests/             unit/ mirrors src  + contract/ schema validation
data/reference/    vendored CPPI csv
```

## 5. I/O seams (the testability design)

Each transform is a pure function; the pipeline wires I/O around it:

```mermaid
flowchart LR
    READ([io.readers]) --> T["transform(df) — pure,<br/>unit-tested"]
    T --> OK([clean df])
    T --> Q([quarantine df + reason])
    OK --> WRITE([io.writers])
    Q --> WRITE
```

- Silver example: `clean_container_events(events_df, ports_df) -> (clean_df, quarantine_df)`.
- Gold example: `build_port_performance(silver: dict[str, DataFrame]) -> DataFrame` — registers temp views, executes the `.sql` file text, returns the result. Tests feed 10-row DataFrames; no files touched.
- `quarantine.py` owns the single reject schema: `reason_code, rejected_at, source_table`.

## 6. Gold SQL pattern

`gold/queries/port_performance.sql` holds the real logic (CTE per grain step); the Python wrapper is ~15 lines: create views → `spark.sql(open(query).read())` → return. Same shape for all three products, so adding product #4 = one SQL file + one wrapper + one test + one ODCS file.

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

CI checks only that each YAML is well-formed against the ODCS JSON schema (format-only, no data is read). Data-vs-contract enforcement happens at runtime: bronze validates incoming raw data against the source contracts on read (ingestion gate); gold wrappers validate output frames against the product contracts before write.

## 8. Testing strategy

- `tests/unit/bronze|silver|gold/test_<transform>.py` — one file per transform, tiny local Spark session fixture, asserts on output rows + quarantine reasons.
- `tests/contract/` — every `contracts/*.yaml` parses and validates against the official ODCS JSON schema.
- `tests/pipeline/` — one smoke test: `generate --scale tiny → pipeline` ends with 3 non-empty gold tables.

## 9. Decisions

| Decision | Choice | Why |
|----------|--------|-----|
| Spark runtime | local pip + Java 17 | zero infra, fast tests |
| Format | raw Parquet → Delta bronze/silver/gold | Parquet is universal landing; Delta gives time-travel + schema enforcement where it matters |
| Silver API | Python DataFrames | row-level cleaning is procedural |
| Gold API | SQL strings + wrappers | business logic stays declarative and reviewable |
| Generator | seeded, in-repo | reproducible dirty data, no credentials |

## 10. Build order

1. `io/` + Spark fixture + layout → 2. generator (tiny) → 3. bronze ingest + tests → 4. silver clean + quarantine + tests → 5. gold SQL + wrappers + tests → 6. contracts ×5 + CI check → 7. `pipeline.py` + `make run` smoke.

## 11. Locked decisions

- **Stack:** Spark 3.5 + Delta 3.x, Python 3.11. Stable Delta OSS pairing, fast local tests.
- **Contract breach:** quarantine + continue. Rows violating a source contract at the bronze gate go to `<entity>_quarantine` with a reason code; pipeline continues.
- **Generator scales:** two presets — `tiny` (~100s rows, unit/smoke) and `small` (~10k events, demo). Same seeded code path, scale is a row-count multiplier.
- **Build scope:** slice-by-slice per §10 build order, one slice per PR.
