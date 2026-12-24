# Two domains, one platform — medallion, WAP, quality and mart value

> **Ephemeral explainer.** This is orientation material, not a source of truth.
> It may go stale; use `docs/functional/`, `docs/design/`, and `docs/adr/` for
> authoritative requirements and decisions.

This guide explains how the **shipping** and **trade-finance** marts work: domain boundaries, the bronze → silver → gold flow, Write-Audit-Publish (WAP) gates, quality controls, and the decisions each mart supports.

Engineering rules: [master architecture](../design/master/architecture.md). Business semantics: [shipping design](../design/domains/shipping.md), [finance design](../design/domains/finance.md). Acceptance criteria: [shipping spec](../functional/domains/shipping/README.md), [finance spec](../functional/domains/finance/README.md).

## 1. Two domains, one platform

The platform code is shared; each domain owns its sources, rules, catalog, lake path, and products.

```mermaid
flowchart LR
    subgraph SHIP["Shipping — catalog shipping_dev"]
        S1[Sources<br/>vessels · voyages · container_events · CPPI] --> B1[bronze.* Delta]
        B1 --> SI1[silver.* Delta]
        SI1 --> G1[gold.* Delta + UniForm]
        SI1 --> RT1[gold.port_performance_rt<br/>native Iceberg]
    end

    subgraph FIN["Finance — catalog finance_dev"]
        S2[Sources<br/>applicants · letters_of_credit · presentations] --> B2[bronze.* Delta]
        B2 --> SI2[silver.* Delta]
        SI2 --> G2[gold.* Delta + UniForm]
        SI2 --> RT2[gold.document_late_presentation_ops_rt<br/>native Iceberg]
    end

    PLAT[Shared platform<br/>contracts · ingest shells · dbt · streaming · UC/Trino · behavior harness]
    PLAT -. same mechanics .-> SHIP
    PLAT -. same mechanics .-> FIN
```

| Domain | Catalog (dev) | Lake path | Sources | Gold products |
|---|---|---|---|---|
| **Shipping** | `shipping_dev` | `data/lake/shipping/` | `vessels`, `voyages`, `container_events` (synthetic + dirty), `cppi` (World Bank CSV reference) | `gold_port_performance`, `gold_voyage_economics`, `gold_container_journeys`; RT `gold_port_performance_rt` |
| **Finance** (trade finance) | `finance_dev` | `data/lake/finance/` | `applicants`, `letters_of_credit`, `presentations` (synthetic + dirty) | `gold_lc_exposure`, `gold_portfolio_summary`, `gold_document_discrepancies_and_causes`; RT `gold_document_late_presentation_ops_rt` |

Isolation tests enforce separate catalogs, lake paths, tables, and dbt projects. Neither domain imports the other, the platform imports neither, and names never collide (`shipping_dev.gold.port_performance` vs `finance_dev.gold.lc_exposure`).

## 2. The three medallion layers

```mermaid
flowchart TB
    RAW[Raw landing<br/>generated rows / CSV / OLTP] --> BRONZE
    subgraph BRONZE[bronze — append-only history]
      B1[valid rows + _ingest_ts, _source_file]
      BQ[rejects + reason_code]
    end
    BRONZE -->|Delta CDF change window| SILVER
    subgraph SILVER[silver — clean conformed entities]
      S1[MERGE on natural keys]
      SQ[quarantine models]
    end
    SILVER -->|Delta CDF change window| GOLD
    subgraph GOLD[gold — business products]
      G1[MERGE on product grain]
      G2[product contract assertions]
    end
    GOLD --> UC[Unity Catalog<br/>catalogs · schemas · metadata]
    GOLD --> TR[Trino read-only<br/>UC Iceberg REST]
```

### Bronze — capture the source faithfully

Bronze keeps an immutable, append-only Delta record of what arrived, before business cleaning. Batch bronze and silver tables have Delta Change Data Feed (CDF) enabled so downstream models read only changes.

The source ODCS gate (`enforce_source`) runs before append. A schema breach fails closed (`ContractBreach`); row-level rejects go to `bronze_<entity>_quarantine` with a reason code. Valid rows gain `_ingest_ts` and `_source_file` and are appended. Bronze does no deduplication or business rules.

Batch/reference sources use the shared ingestion shell; CDC sources use the Spark Structured Streaming Kafka consumer. Shipping `cppi` is non-CDC: watermark ingestion appends only rows newer than the persisted `updated_at` mark, and dbt builds `silver_port_reference_history` as an SCD2 snapshot.

- Shipping: `bronze.vessels`, `bronze.voyages`, `bronze.container_events`, `bronze.cppi` (+ `*_quarantine`).
- Finance: `bronze.applicants`, `bronze.letters_of_credit`, `bronze.presentations` (+ `*_quarantine`).

### Silver — clean and conform with dbt

Each domain's dbt project (`dbt/shipping/`, `dbt/finance/`) owns silver SQL; `dbt-spark` runs it against Delta through the Spark Thrift Server. The shared `delta_cdf_merge` materialization:

1. reads only the unprocessed CDF window from the upstream table (`table_changes`);
2. applies the model SQL: dedupe by natural key, parse and validate values, normalize UTC timestamps, and enforce LOCODE/currency/rating/document rules;
3. appends rejects to a quarantine model with a domain `reason_code`;
4. MERGEs valid rows into silver on natural keys;
5. advances `control.dbt_model_versions`, so reruns are idempotent and CDF resumes after failure.

Shipping silver: `silver_vessels`, `silver_voyages`, `silver_container_events`, `silver_port_reference_history` (SCD2), plus `silver_*_quarantine`. Finance silver: `silver_applicants`, `silver_letters_of_credit`, `silver_presentations`, `silver_applicants_history` (SCD2), plus `silver_*_quarantine`.

### Gold — publish business-ready products

Gold dbt models read upstream silver CDF changes, find affected product keys, recompute those products from the current silver snapshot, and MERGE on the product's natural grain. Standard gold is Delta with UniForm metadata (`IcebergCompatV2` + `universalFormat.enabledFormats=iceberg`), so Unity Catalog exposes it as Iceberg and Trino reads it through UC's Iceberg REST catalog.

| Product | Grain | Question it answers |
|---|---|---|
| `shipping_dev.gold.port_performance` | port × month | How many vessel calls and TEU moved, how long cargo dwelled, and how often arrivals were on time? |
| `shipping_dev.gold.voyage_economics` | voyage | Which lane, how full was the vessel (`utilization_pct`), and how late did it arrive (`delay_hrs`)? |
| `shipping_dev.gold.container_journeys` | container | Where did the container travel, how many transshipments, and how long was its journey? |
| `finance_dev.gold.lc_exposure` | applicant × currency | How many LCs, how much issued vs drawn, and what utilization? |
| `finance_dev.gold.portfolio_summary` | LC issue month × currency | Issued/drawn LC amounts and utilization for the portfolio? |
| `finance_dev.gold.document_discrepancies` | month × document type | How many presentations, how many discrepant, and what discrepancy rate? |

**Near-real-time products** serve selected use cases on a shorter cadence. Spark Structured Streaming reads Delta CDF from bronze/silver in a micro-batch (default 30 minutes, configurable 1–50), transforms it with SQL in `foreachBatch`, and MERGEs on natural keys into **native Iceberg** `gold_*_rt` tables through UC's Iceberg REST catalog. Native Iceberg avoids UniForm conversion lag. Streaming owns only `*_rt` tables; batch dbt owns standard silver/gold. Trino reads both formats through the same UC Iceberg REST catalog.

## 3. How WAP works in the domains

Write-Audit-Publish (WAP) means writing a candidate result, auditing it, and publishing it only after it passes. This repo implements WAP as **layer-level gates around incremental writes**, not as a single staging-table swap.

```mermaid
flowchart LR
    W[Write<br/>append bronze / MERGE silver or gold] --> A[Audit<br/>contracts · dbt tests · quarantine · product asserts]
    A -->|pass| P[Publish<br/>UC metadata · Trino read · downstream layer]
    A -->|fail| F[Stop pipeline / quarantine rejects / fix and rerun]
    W -. rejects .-> Q[quarantine table + reason_code]
```

| Layer | Write | Audit | Publish |
|---|---|---|---|
| **Bronze ingest** | Append valid rows and rejects to bronze and `*_quarantine` | Source contract gate before append: schema fails closed; row rules assign reason codes | Bronze CDF feeds silver |
| **Silver dbt** | Read new CDF window; MERGE clean rows into `silver_*`; append rejects to quarantine models | `dbt build` runs schema, generic, and singular tests; quarantine rows carry `reason_code`, `rejected_at`, `source_table` | Silver CDF feeds gold; a failed build stops the pipeline |
| **Gold dbt** | Recompute affected keys; MERGE into `gold_*` | dbt tests, Python `assert_product` (ODCS contract), and `run_verify` counts/bounds | `uc.publish_uniform_table` publishes UniForm metadata; Trino reads via UC Iceberg REST |
| **Streaming** | Append Kafka records to bronze; MERGE CDF micro-batches into native Iceberg `*_rt` | Producer structural gate, Spark contract safety net, reason-coded quarantine, idempotent natural-key MERGE, checkpoint/txn replay safety | Native Iceberg `*_rt` visible through UC/Trino; single-writer rule protects batch tables |

**Precision:** this is gate-style WAP. `dbt build` materializes (MERGEs) a model before running that model's tests, and the pipeline checks product contracts and verify around publish. A failed audit stops the run and surfaces rejects, but it does not roll back rows already merged by a failing model. Fix the cause and rerun, or run `--full-refresh`; the control table prevents silently skipping a failed CDF window. Atomic write-to-staging, audit, then swap is a future materialization enhancement, not current behavior.

## 4. How data quality is controlled

Quality checks run at the cheapest point that can catch each failure. Bad rows are quarantined with a reason, never dropped.

### Deterministic dirty data

Both generators use a fixed seed and inject known faults, so every quality rule is exercised reproducibly. Generate runs return a `_manifest` of injected fault counts.

- **Shipping faults:** null keys, duplicate rows, bad timestamps, invalid LOCODEs outside the 15-port universe, non-positive TEU/capacity, arrival before departure.
- **Finance faults:** null keys, duplicates, invalid credit ratings, currencies, document types, discrepancy codes, non-positive amounts, bad dates/timestamps, expiry before issue.

### Contracts and quarantine

Each domain has source and gold ODCS YAML contracts. Gates read the YAML, and mutation tests prove that changing a contract changes gate behavior without changing Python code.

- **Shipping bronze:** `null_key`, `invalid_locode`, `bad_teu`. **Silver adds:** `duplicate`, `bad_timestamp`, `arr_before_dep`.
- **Finance bronze:** `null_key`, `invalid_rating`, `invalid_currency`, `invalid_doc_type`, `invalid_discrepancy_code`, `bad_amount`, `bad_timestamp`, `expiry_before_issue`. **Silver adds:** `duplicate`.
- Every reject carries `reason_code`, `rejected_at`, and `source_table` (`src/data_platform/quarantine.py`).
- CDC derives Avro schemas from ODCS, checks backward compatibility in Schema Registry, and blocks invalid payloads at the producer gate before Kafka.

### Tests, idempotency and replay

- dbt schema/singular tests check uniqueness, non-null keys, LOCODE validity, and gold bounds; the pipeline also runs `assert_product` and `run_verify` row-count/quality checks.
- CDF plus `control.dbt_model_versions` makes scheduled dbt models incremental and reruns idempotent; full refresh is explicit.
- Streaming uses checkpoints and Delta transaction IDs (`txnAppId`/`txnVersion`) for replay-safe bronze writes; RT merges are idempotent on natural keys.
- Watermark ingestion skips stale existing keys and admits late new keys once.
- Missing columns fail closed at a contract gate; unknown columns are quarantined instead of widening a table silently.

### Verification harness

Tests are organised by altitude and keep the production lake untouched:

- Behavior tests use real temporary Delta tables (Parquet + `_delta_log`) under pytest temp directories via `DeltaStore(lake_root=...)`/`DeltaRtSink(tmp_path)`; dbt silver/gold are split per domain/pipeline with shared session fixtures, ingestion shells stop at bronze, streaming bronze ingestion is separate from the RT job, and `run_synthetic(spark, seed, lake_root=...)` runs the composed pipeline on an explicit temp lake and returns every stage frame. `MemoryStore` is not used in behavior/pipeline paths; it remains only as the explicit `TableStore` seam adapter test.
- Behavior checks assert non-empty gold products, schema alignment across stages, gold invariants, and identical results for two same-seed runs with zero production `data/lake/` files touched. The real `stream_rt` job is tested against seeded temp Delta CDF snapshots with checkpoint restart and idempotent replay.
- A streaming behavior uses fixed-version Delta CDF fixtures and temporary Delta sinks (no Kafka) to test RT products, replay idempotency, and determinism.
- Service-backed behavior checks (included by default `pytest` and skipping cleanly when services are down; run `pytest tests/behavior/service -m service` when services are up) cover UC/Trino/UC Iceberg REST, Schema Registry alignment, Debezium → Kafka → Spark streaming, and Cube/Superset/Grafana semantic-stack integration contracts. Service tests never assert third-party service-internal behavior or synthesize missing pipeline tables; pure catalog/auth config assertions stay in unit tests.

## 5. What the data marts are worth

The value is the decisions and trust the products enable, not the table count.

### Shipping mart

- **Port operations:** `gold_port_performance` turns container events into port × month throughput, dwell, and on-time reliability. Operators can spot rising dwell or falling on-time performance before month end; `gold_port_performance_rt` supports live operational dashboards.
- **Voyage planning:** `gold_voyage_economics` shows lane, utilization, delay, and TEU proxy per voyage, making under-filled or late voyages easy to compare.
- **Network visibility:** `gold_container_journeys` gives origin → destination, transshipment count, and total dwell per container for transit-time analysis and exception handling.
- **Reference context:** `silver_port_reference_history` preserves CPPI rankings over time, so reports can join port performance to the ranking as it stood at a point in time.

### Trade-finance mart

- **Credit and exposure monitoring:** `gold_lc_exposure` gives applicant × currency exposure (LC count, issued, drawn, utilization) so risk and relationship teams can see facility usage and limits.
- **Portfolio management:** `gold_portfolio_summary` rolls issued/drawn amounts and utilization up by month and currency for treasury and management reporting.
- **Operational compliance:** `gold_document_discrepancies_and_causes` keeps every presentation with its code and cause, and the `finance_document_discrepancies` / `finance_discrepancy_causes` semantic views measure presentation volume and discrepancy rate by document type and cause, pointing training or process changes at the worst document types; `gold_document_late_presentation_ops_rt` gives an early warning queue of late B/L presentations requiring buyer waiver.
- **Point-in-time audit:** `silver_applicants_history` (SCD2) preserves changes to applicant attributes such as credit rating.

### Platform value

- **One governed path:** all domains publish through the same UC catalogs and read-only Trino path (`<domain>_<env>.<layer>.<entity>`), with no cross-domain name collisions.
- **Lower cost and fresher data:** CDF-driven incremental dbt models avoid full scans; streaming refreshes only selected RT products; native Iceberg RT tables avoid UniForm conversion lag.
- **Trust:** contracts, reason-coded quarantine, deterministic dirty data, pipeline behavior determinism, and AC/TC traceability make failures reproducible and visible.
- **Extensible:** a new domain plugs into the same generator, contracts, ingestion shell, dbt engine, streaming, and harness seams.

## 6. Concrete examples

- **Shipping:** SGSIN has `LOAD`/`DISCHARGE` events for three January voyages with TEU 2, 2, and 3. `gold_port_performance` reports `vessel_calls = 3` and `total_teu = 7`; dwell is the first-to-last event span per voyage-port, and on-time % is the share of voyages arriving no later than planned. The streaming behavior fixture asserts `SGSIN`, `total_teu = 7`, and `avg_dwell_hrs = 48.0`.
- **Finance:** an applicant has one USD LC of 1,000 with presentations of 200 and 100. `gold_lc_exposure` reports `lc_count = 1`, `total_issued = 1000`, `total_drawn = 300`, and `utilization_pct = 30.0`. If one of two invoice presentations has a discrepancy, `gold_document_discrepancies_and_causes` keeps both presentations and `finance_document_discrepancies` reports `50%` for that month and document type.

## 7. Where to look next

- [Master architecture](../design/master/architecture.md) — seams, dbt/streaming architecture, serving, testing altitudes.
- [Shipping design](../design/domains/shipping.md) and [Finance design](../design/domains/finance.md) — ubiquitous language, KPIs, business rules, data model.
- [Behavior harness spec](../functional/platform/behavior-harness/README.md) — `run_synthetic` contract and test cases.
- [REPO_MAP](../REPO_MAP.md) — layout and run/query commands.
