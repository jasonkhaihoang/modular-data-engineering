# Platform — Ingestion Spec

**Status:** draft · shared across domains

## 1. Goal

Move raw source data into bronze for every domain: batch shell, CDC streaming (see streaming spec), and watermark ingestion for non-CDC reference sources — contract gate, lineage stamps, immutable append, quarantine rejects.

## 2. Scope

In: raw Parquet/CSV → bronze Delta (batch); CDC Kafka → bronze streaming (FR-14/FR-15); watermark ingestion of non-CDC reference sources (FR-17); source contract enforcement; quarantine routing.
Out: business cleaning rules (owned by each domain spec, e.g. shipping FR-3).

## 3. Flow

```mermaid
flowchart LR
    RAW[raw_* DataFrame] --> ING[ingest shell]
    ING --> GATE{enforce_source<br/>ODCS contract}
    GATE -- valid --> BR[(bronze_* append<br/>+ _ingest_ts, _source_file)]
    GATE -- breach --> Q[(bronze_*_quarantine append<br/>reason_code)]
```

One shell per layer, never per entity: `ingest(store, name, read_fn, contract)`.

## 4. Requirements

- Rows that break a contract are quarantined. An error raised by the gate itself is not: it stops the run (streaming: see `streaming` FR-23).
- **FR-2 Bronze ingest (batch shell):** `read → validate presence/schema → write` Delta + `_ingest_ts`, `_source_file`. No business logic in bronze.
- **FR-17 Watermark ingestion (non-CDC reference sources):** sources without CDC (e.g. shipping CPPI CSV) carry an `updated_at` column and are ingested by a batch PySpark/Python job that appends only rows with `updated_at` newer than the persisted watermark into bronze append-only, then advances the watermark; reruns are idempotent; dbt SCD2 snapshots over the resulting snapshots still produce SCD2 dimensions (coarser than CDC).
- Source contracts (ODCS YAML, FR-5) drive the gate without code changes.
- **Every row is accounted for:** each input row ends up in exactly one of bronze or quarantine. Domain rules run in order and the first failed rule gives the reason code. A rule that cannot be decided because a value is missing rejects the row.

## 5. Acceptance

- **AC-24 Watermark ingestion:** non-CDC reference sources ingest only rows newer than the persisted `updated_at` watermark into bronze append-only; reruns with no new data append nothing; dbt SCD2 snapshots produce SCD2 dimensions from the snapshots.

## 4.1 Implementation notes (M3, ticket #30)

- **Watermark ingestion:** `data_platform.watermark.ingest_watermark` reads the domain source contract gate first, parses `updated_at` (invalid/null → quarantine `bad_watermark`), appends rows with `updated_at > watermark` to `bronze_<name>` append-only, also admits late rows whose natural key is not yet in bronze (idempotent: a rerun finds the key and appends nothing), and persists the high-water mark in `control.watermark_<name>` (`control_watermark_<name>` in the TableStore). A rerun with no new data appends nothing, to bronze or quarantine, and leaves the watermark unchanged. Bronze, quarantine and watermark are separate commits, so each append skips what an earlier run wrote: newer rows by natural key + `updated_at`, rejects by content + reason. A rerun after a crash between commits therefore duplicates and loses nothing. Shipping's reference source (`source_cppi`) carries `updated_at`; production-shaped `run_batch_ingest` routes `cppi` through the watermark shell using the `read_fn` its entrypoint supplies (`read_reference_entity` for landed Parquet), while seeded demo/test paths use `run_demo`/`run_bronze`; `silver_port_reference_history` is a dbt SCD2 snapshot (`delta_scd2`) over `bronze.cppi`.
- **Bronze CDC:** see `streaming.md` §4 — streaming owns the CDC bronze tables; batch ingestion owns snapshot/reference bronze; no table has two writers.
