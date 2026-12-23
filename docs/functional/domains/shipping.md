# Shipping Domain — Functional Spec

**Status:** draft · **Audience:** builder + reviewer

Business context: [Vesper Maritime & Trade Group](../../business/vesper-business-context.md).
Domain requirements for the shipping mart. Shared mechanics (ingestion, transformation, orchestration, serving, testing harness) live under [`../platform/`](../platform/).

## 1. Goal

Build a small, modular shipping data mart across **15 world ports** that demonstrates a medallion lake done right: testable transforms, SQL-first gold, and ODCS contracts on both ends (sources in, products out).

## 2. Scope

**In:**
- Synthetic + real hybrid sources, bronze ingest in PySpark (Python), silver/gold in dbt SQL models, 3 gold products, 5 ODCS contracts, unit tests for every dbt model, one-command local run.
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
| `gold_port_performance_rt` (streaming candidate, native Iceberg) | port × month | near-real-time version of `gold_port_performance` from Delta CDF |
| `gold_voyage_economics` | voyage | lane, utilization %, delay hrs, TEU-miles proxy |
| `gold_container_journeys` | container | origin → dest, transship count, total dwell hrs |

## 7. Functional requirements

- **FR-1 Generate:** seeded generator emits source rows for all entities + a dirty-data manifest (raw Parquet for batch development; OLTP Postgres seed for CDC streaming).
- **FR-3 Silver clean (dbt SQL models):** dedupe by PK, UTC-normalize timestamps, validate LOCODE ∈ 15-port dim, TEU > 0, arr ≥ dep. Rejects go to `<entity>_quarantine` with a reason code.

## 8. Acceptance

- **AC-5 Gold non-empty:** all 3 gold tables are non-empty after `make run-shipping`.
- **AC-6 Gold sane:** spot-checks hold — e.g. dwell ≥ 0, on-time % ∈ [0, 100], TEU > 0.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-1 | FR-1, AC-9 | same seed twice vs next seed | raw frames equal for same seed; differ for seed+1 | `tests/unit/test_generate.py::test_deterministic_same_seed`, `test_different_seeds_differ` |
| TC-2 | FR-1, AC-1 | dirty-data manifest + CLI artifacts | manifest counts every injected fault (null_key, invalid_locode, TEU ≤ 0, bad timestamp); Parquet + manifest written | `tests/unit/test_generate.py::test_faults_injected`, `tests/behavior/shell/test_generate.py::test_cli_writes_parquet_and_manifest` |
| TC-3 | FR-3, AC-2 | duplicate PK; negative/zero/null TEU (vessels) | duplicate collapsed; bad TEU rows quarantined as `bad_teu` | `tests/behavior/dbt/test_shipping_silver.py::test_silver_vessels_quarantine` |
| TC-4 | FR-3, AC-2 | unknown LOCODE; arrival before departure (voyages) | quarantined as `invalid_locode` / `arr_before_dep` | `tests/behavior/dbt/test_shipping_silver.py::test_silver_voyages_quarantine` |
| TC-5 | FR-3, AC-2 | dirty container events: duplicate, invalid LOCODE, bad TEU, null keys (event_id/voyage_id), bad timestamp | each row quarantined with its reason code and expected counts | `tests/behavior/dbt/test_shipping_silver.py::test_silver_container_events_quarantine` |
| TC-6 | FR-4, AC-5, AC-6 | gold products on tiny silver seed | non-empty; dwell ≥ 0, on-time % ∈ [0,100], TEU > 0, journey dwell/transship ≥ 0; lane/delay/utilization sane | `tests/behavior/dbt/test_shipping_gold.py::test_gold_port_performance`, `test_gold_voyage_economics`, `test_gold_container_journeys` |
| TC-7 | FR-3, AC-1 | dbt silver/quarantine routing via the lake store | clean rows → silver Delta; rejects → quarantine Delta carrying `source_table` | `tests/behavior/dbt/test_shipping_silver.py::test_dbt_silver_routing_via_store` |
