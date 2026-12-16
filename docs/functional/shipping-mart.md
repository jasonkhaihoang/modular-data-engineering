# Shipping Mart — Functional Spec

**Status:** draft · **Audience:** builder + reviewer · **Repo:** `jasonkhaihoang/modular-data-engineering` (private)

## 1. Goal

Build a small, modular shipping data mart across **15 world ports** that demonstrates a medallion lake done right: testable transforms, SQL-first gold, and ODCS contracts on both ends (sources in, products out).

## 2. Scope

**In:**
- Synthetic + real hybrid sources, bronze/silver in PySpark (Python), gold in PySpark SQL, 3 gold products, 5 ODCS contracts, unit test per transform, one-command local run.
- Storage: raw Parquet landing → Delta Lake for bronze/silver/gold.

**Out:** streaming, BI dashboards, PII, production deploy.

## 3. The 15 ports

| # | Port | UN/LOCODE | Region |
|---|------|-----------|--------|
| 1 | Singapore | SGSIN | SE Asia |
| 2 | Shanghai | CNSHA | E Asia |
| 3 | Ningbo-Zhoushan | CNNGB | E Asia |
| 4 | Shenzhen | CNSZX | E Asia |
| 5 | Busan | KRPUS | NE Asia |
| 6 | Port Klang | MYPKG | SE Asia |
| 7 | Rotterdam | NLRTM | N Europe |
| 8 | Antwerp-Bruges | BEANR | N Europe |
| 9 | Hamburg | DEHAM | N Europe |
| 10 | Tanger Med | MATNG | Med/Africa |
| 11 | Jebel Ali | AEJEA | Middle East |
| 12 | Los Angeles | USLAX | US West |
| 13 | Long Beach | USLGB | US West |
| 14 | New York–New Jersey | USNYC | US East |
| 15 | Santos | BRSSZ | S America |

## 4. Sources

```mermaid
flowchart LR
    CPPI[World Bank CPPI 2020–25<br/>real rankings CSV] --> RAW[(raw/ parquet)]
    GEN[Synthetic generator<br/>vessels, voyages, container events] --> RAW
    RAW --> BRONZE[bronze Delta]
```

- **S1 · CPPI rankings (real):** port-level rank/score per year. Grain: port × year. Used to seed port-performance context.
- **S2 · Synthetic operational events (generated):** `vessels`, `voyages`, `container_events` across the 15 ports, with **deliberate dirty data**: null keys, duplicate events, bad timestamps, invalid LOCODEs, negative/zero TEU, arrival-before-departure.
- Generator is seeded (`--seed`) so dirty rows are reproducible for tests and demos.

## 5. Entities

```mermaid
erDiagram
    PORT ||--o{ VOYAGE : "origin/dest"
    VESSEL ||--o{ VOYAGE : sails
    VOYAGE ||--o{ CONTAINER_EVENT : carries
    PORT ||--o{ CONTAINER_EVENT : handles
    PORT {
        string locode PK
        string name
        string region
    }
    VESSEL {
        string vessel_id PK
        string imo
        int capacity_teu
    }
    VOYAGE {
        string voyage_id PK
        string vessel_id FK
        string origin FK
        string dest FK
        timestamp dep_planned
        timestamp dep_actual
        timestamp arr_planned
        timestamp arr_actual
    }
    CONTAINER_EVENT {
        string event_id PK
        string container_id
        string voyage_id FK
        string port FK
        string event_type
        timestamp event_time
        int teu
    }
```

## 6. Data products (gold)

| Product | Grain | Key metrics |
|---------|-------|-------------|
| `gold_port_performance` | port × month | vessel calls, total TEU, avg dwell hrs, on-time % |
| `gold_voyage_economics` | voyage | lane, utilization %, delay hrs, TEU-miles proxy |
| `gold_container_journeys` | container | origin → dest, transship count, total dwell hrs |

## 7. Functional requirements

- **FR-1 Generate:** `generate --seed N --scale small` emits raw Parquet for all entities + a dirty-data manifest.
- **FR-2 Bronze ingest (Python):** `read → validate presence/schema → write` Delta + `_ingest_ts`, `_source_file`. No business logic in bronze.
- **FR-3 Silver clean (Python, pure functions):** dedupe by PK, UTC-normalize timestamps, validate LOCODE ∈ 15-port dim, TEU > 0, arr ≥ dep. Rejects go to `<entity>_quarantine` with a reason code.
- **FR-4 Gold (Spark SQL):** each product is a SQL string in `gold/queries/*.sql`, executed via a thin Python wrapper (`run_gold_port_performance(silver_views) -> DataFrame`) so the SQL itself is under test.
- **FR-5 Contracts:** 5 ODCS v3.2.0 YAMLs in `contracts/` — 2 source (`source_cppi`, `source_container_events`) + 3 gold products. CI validates each against the official ODCS JSON schema.
- **FR-6 Tests:** every transform gets ≥1 unit test on a tiny local-Spark DataFrame; quarantine/reject paths asserted, not just happy paths.
- **FR-7 Pipeline:** one command (`make run` / `python -m shipping_mart.pipeline`) runs generate → bronze → silver → gold end to end locally.
- **FR-8 I/O seams:** transforms are pure `DataFrame → DataFrame` (or `dict[str, DataFrame] → DataFrame` for gold). No transform reads files, env vars, or singletons — I/O lives only in `io/` and `pipeline.py`.
- **FR-9 Orchestration (Airflow):** one DAG (`shipping_mart`) with one task per stage (generate → bronze → silver → gold → verify). Each task invokes the corresponding `pipeline.py` stage callable against `DeltaStore` with local in-process Spark. Airflow handles scheduling and retries; it never executes Spark itself. Local deploy via Docker Compose (scheduler + webserver + metadata DB), repo `src/` mounted so DAGs import `shipping_mart` directly.
- **FR-10 Shared catalog + query layer:** Unity Catalog OSS holds every bronze/silver/gold table as `unity.<layer>.<entity>`; Trino (Delta Lake connector on `localhost:8081`) serves the gold Delta tables under the same `unity.gold.*` names for SQL and DBeaver.

## 8. Non-functional

Local-first: `pip install pyspark` + Java 17, Delta OSS, pytest. Full suite < 5 min on a laptop. Deterministic seeds. No credentials needed (CPPI CSV vendored under `data/reference/`).

## 9. Acceptance

- **AC-1 Unit tests green:** `pytest tests/unit` passes; every transform (bronze ingest, silver clean, gold product) has ≥1 test on a tiny local-Spark DataFrame.
- **AC-2 Reject paths asserted:** quarantine/reject assertions (reason codes, counts) present for each transform — not happy-paths only.
- **AC-3 Contracts valid:** `pytest tests/contract` passes — all 5 ODCS YAMLs parse and validate against the official ODCS v3.2.0 JSON schema.
- **AC-4 End-to-end run:** `make run` completes `generate → bronze → silver → gold` locally and produces bronze/silver/gold Delta tables.
- **AC-5 Gold non-empty:** all 3 gold tables are non-empty after `make run`.
- **AC-6 Gold sane:** spot-checks hold — e.g. dwell ≥ 0, on-time % ∈ [0, 100], TEU > 0.
- **AC-7 Fake-world run:** full pipeline executes against `MemoryStore` with zero Delta files touched.
- **AC-8 I/O discipline:** no transform reads files, env vars, or singletons (I/O only in `io/` and `pipeline.py`).
- **AC-9 Suite budget:** full suite runs < 5 min on a laptop; deterministic under fixed seeds.
- **AC-10 Airflow DAG green:** `docker compose up` + triggered DAG run completes generate → bronze → silver → gold → verify with all tasks successful.
- **AC-11 DAG parity:** gold tables produced by the DAG run match `make run` output (same seed, same row counts, same sanity bounds).
- **AC-12 UC catalog:** `make run` registers all bronze/silver/gold tables in Unity Catalog as `unity.bronze|silver|gold.*` with file locations; Spark reads every table back by three-part name.
- **AC-13 Trino query path:** `SELECT count(*) FROM unity.gold.port_performance` via Trino matches the `make run` gold row count; spot-checks return sane bounds (dwell ≥ 0, on-time % ∈ [0, 100], TEU > 0).
