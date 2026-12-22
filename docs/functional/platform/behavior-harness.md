# Platform — Behavior Harness Spec

**Status:** draft · **Audience:** builder + reviewer · shared across domains (shipping + finance use the same harness)

## 1. Goal

Prove pipeline behavior without touching the production lake: stage routing,
cross-stage wiring, and gold invariants — using real temporary Delta tables
(Parquet + `_delta_log`) under pytest temp directories through `DeltaStore`/
Spark Delta. The harness is shared: each domain plugs its generator and stage
specs into `run_synthetic`; a streaming behavior uses Delta CDF fixtures at fixed
versions.

## 2. Non-goals

- Transform logic (pure logic unit tests own Python helpers; behavior tests own
  real temp Delta wiring).
- The production lake path (`make run-shipping` / `make run-finance` smoke covers that).

## 3. How it fits

```mermaid
flowchart TB
    subgraph UNIT[unit + contract — no Delta I/O]
        U[transform/logic fn<br/>pure Python or temp-view SQL] --> UA[assertions out]
    end
    subgraph BEHAVIOR[behavior — real temp Delta, one job]
        S1[seam / shell / streaming / dbt test] --> R1[tables + control outcomes ✓]
    end
    subgraph PIPELINE[pipeline — composed, real temp Delta]
        E2E[run_synthetic with explicit lake_root<br/>bronze → silver → gold] --> R2[wiring + invariants + determinism ✓]
    end
    subgraph REAL[real lake — DeltaStore, opt-in smoke]
        P[pipeline.py<br/>make run-shipping] --> RD[(bronze/silver/gold delta)]
    end
    UNIT -. logic .-> BEHAVIOR
    BEHAVIOR -. same code path .-> PIPELINE
    PIPELINE -. same code path .-> REAL
```

Each layer answers one question: unit/contract = "logic right?"; behavior =
"one job right against real Delta?"; pipeline = "stages connect?";
service-backed = "internal services right?"; live = "external services right?"
(reserved/opt-in).

## 4. The shared shells under test

One shell per layer — not one per entity. Shells are thin: read → call core →
write. Batch silver/gold moved from Python shells to dbt models; batch and
streaming ingestion and streaming RT are separate jobs.

```mermaid
flowchart LR
    subgraph BRZ[bronze shell: ingest / watermark / streaming ingest]
        R1([store.read<br/>raw_X]) --> C1[enforce_source] --> W1([store.write<br/>bronze_X + quarantine])
    end
    subgraph SLV[silver: dbt models]
        R2([bronze Delta CDF window]) --> C2[silver SQL + quarantine SQL] --> W2([MERGE silver_X + quarantine])
    end
    subgraph GLD[gold: dbt models]
        R3([silver Delta CDF window]) --> C3[gold SQL models] --> W3([MERGE gold_X])
    end
    subgraph RT[stream_rt job]
        R4([silver Delta CDF window]) --> C4[SQL in foreachBatch + snapshots] --> W4([MERGE gold_*_rt])
    end
    BRZ --> SLV --> GLD
    SLV --> RT
```

| Shell | Interface | Varies by entity? |
|-------|-----------|-------------------|
| `ingest(store, name, read_fn)` | read raw → enforce source contract → stamp → write bronze + quarantine | Only `read_fn`: CSV (CPPI) vs Parquet (generated) |
| `ingest_watermark(...)` | read raw → enforce source contract → watermark filter/late keys → append bronze + quarantine | Reference source (`updated_at`, natural keys) |
| `stream_bronze(...)` | Kafka Avro CDC → contract gate safety net → bronze Delta CDF + quarantine | Domain/entity bindings |
| `stream_rt(spark, product, store, sink, checkpoint_dir)` | Delta CDF window → SQL in `foreachBatch` + snapshots → natural-key MERGE into `*_rt` sink | Product definition (SQL, keys, snapshots) |
| dbt silver models (`delta_cdf_merge` materialization) | CDF window → model SQL → dbt tests → MERGE silver + append quarantine | SQL + keys/tags per entity |
| dbt gold models (`delta_cdf_merge` materialization) | CDF window → model SQL → dbt tests → MERGE gold | SQL + keys per product |

## 5. Requirements

- **FH-1 `TableStore` seam:** `DeltaStore` on real temporary Delta lakes
  (`lake_root` override); `MemoryStore` stays only as the explicit seam adapter
  covered by the TableStore seam test case. Zero files under `data/lake/` are
  modified by tests.
- **FH-2 Behavior tests (one per shared shell/job):** seed a temp Delta lake
  with dirty frames → run the shell → assert routing: correct Delta tables
  written, clean/quarantine counts, CDF/replay behaviour, control/checkpoint
  outcomes. Assert counts, tables and reason codes — never dbt CLI stdout/log
  formatting. dbt models are tested against tiny temp Delta fixtures; shared
  session fixtures in `tests/behavior/dbt/conftest.py` avoid multiplied dbt
  runs across the flat split files.
- **FH-3 `run_synthetic(spark, seed, scale, now, lake_root) -> dict[str, DataFrame]`:**
  per domain — full generate/ingest → bronze → dbt silver → dbt gold against an
  explicit temp Delta lake root. One call, returns every stage frame; temp lake
  cleanup on exit when the harness owns it. Streaming behavior reads Delta CDF
  fixtures at fixed versions into temp Delta sinks; the real `stream_rt` job is
  tested against seeded temp Delta CDF tables and `DeltaRtSink`.
- **FH-4 E2E assertions:** all gold frames non-empty; schemas line up across
  stages (no dangling column refs); invariants hold (shipping: dwell ≥ 0, on-time
  % ∈ [0, 100], TEU > 0; finance: amounts ≥ 0, utilization % and discrepancy
  rate % ∈ [0, 100]); zero production lake files touched.
- **FH-5 Determinism:** same seed → same frames (two `run_synthetic` calls with the
  same explicit temp/seed produce equal frames; production `data/lake/` file set
  unchanged).
- **FH-6 Fixtures:** session `spark` in root `tests/conftest.py`; temp Delta
  roots via `tmp_path`/`tmp_path_factory`; dbt session fixtures in
  `tests/behavior/dbt/conftest.py`; service-backed checks under `tests/behavior/service/`
  are included by default (`pytest`, skipping when services are down) and can
  run explicitly with `pytest tests/behavior/service -m service`; default
  excludes only reserved `live`.

## 6. Example

```python
def test_pipeline_gold_sane(spark, tmp_path):
    out = run_synthetic(spark, seed=7, lake_root=tmp_path / "lake")
    gold = out["gold_port_performance"]
    assert gold.count() > 0
    assert gold.filter("avg_dwell_hrs < 0").count() == 0
    assert gold.filter("on_time_pct < 0 OR on_time_pct > 100").count() == 0
```

## 7. Acceptance

- **AC-7 Pipeline behavior run:** each domain's full pipeline executes without touching production lake files (temp Delta roots).
- **AC-14 Thin-interface/shell tests:** ingestion shell tests + dbt model tests per domain green, asserting routing/contract behaviour only.
- **AC-15 `run_synthetic` e2e:** per domain — gold non-empty, invariants hold, no production lake files touched.
- **AC-16 Determinism:** determinism check passes (same seed, equal frames).
- **AC-17 Suite budget:** unit + contract suite still < 5 min (AC-9); behavior suite may run longer locally and joins CI/CD later.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-31 | FH-1, AC-14 | MemoryStore namespace isolation + teardown | same table in another namespace invisible; `drop_namespace` clears state | `tests/behavior/seam/test_store.py::test_memory_roundtrip`, `test_memory_namespace_isolation` |
| TC-32 | FH-2, AC-14 | shell tests per shared shell assert routing | routing (tables, counts, quarantine) asserted for ingest + dbt silver/gold models | `tests/behavior/shell/test_bronze.py::test_ingest_routing_via_store`, `tests/behavior/dbt/test_shipping_silver.py::test_dbt_silver_routing_via_store`, `tests/behavior/dbt/test_shipping_gold.py::test_gold_models_sql` |
| TC-33 | FH-3, FH-4, AC-7, AC-15 | full `run_synthetic` e2e | 3 gold frames non-empty; invariants hold; zero production lake files touched | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_end_to_end`, `test_pipeline_gold_invariants` |
| TC-34 | FH-3, FH-4, AC-15 | stage wiring edge cases | bronze/silver/gold columns line up across stages | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_wiring_schemas_line_up` |
| TC-35 | FH-5, AC-16 | determinism edge: two runs with same seed | frames equal across both runs; production lake unchanged | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_deterministic` |
| TC-36 | FH-6, AC-17, AC-9 | suite budget + fixture isolation | session spark + temp Delta fixtures; unit/contract suite < 5 min; behavior may run longer | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_deterministic` |
