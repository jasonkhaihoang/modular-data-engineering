# Platform — Fake-World Harness Spec

**Status:** draft · **Audience:** builder + reviewer · shared across domains (shipping + finance use the same harness)

## 1. Goal

Prove pipeline behavior without touching the production lake: stage routing, cross-stage wiring, and gold invariants — in-memory `MemoryStore` for ingestion/streaming micro-batch cores, isolated temp Delta fixtures for dbt models. The harness is shared: each domain plugs its generator and stage specs into `run_fake`; a streaming fake world uses Delta CDF fixtures at fixed versions.

## 2. Non-goals

- Transform logic (pure-core unit tests own that: `clean_events(df)` with hand-built frames, chispa row assertions).
- Real Delta I/O (one `test_io.py` roundtrip + the `make run` smoke cover that).

## 3. How it fits

```mermaid
flowchart TB
    subgraph UNIT[pure core — no store]
        U[transform fn<br/>hand-built df in] --> UA[chispa rows out]
    end
    subgraph FAKE[fake-world — MemoryStore]
        S1[shell test<br/>seed store → run one shell → read tables back] --> R1[routing ✓]
        E2E[run_fake<br/>bronze → silver → gold] --> R2[wiring + invariants ✓]
    end
    subgraph REAL[real lake — DeltaStore]
        P[pipeline.py<br/>make run] --> RD[(bronze/silver/gold delta)]
    end
    UNIT -. logic .-> FAKE
    FAKE -. same code path .-> REAL
```

Each layer answers one question: unit = "logic right?", shell = "routing right?", e2e = "stages connect?", real = "disk works?".

## 4. The shared shells under test

One shell per layer — not one per entity. Shells are thin: read → call core → write. Batch silver/gold moved from Python shells to dbt models; only bronze ingestion stays a Python shell.

```mermaid
flowchart LR
    subgraph BRZ[bronze shell: ingest]
        R1([store.read<br/>raw_X]) --> C1[enforce_source] --> W1([store.write<br/>bronze_X + quarantine])
    end
    subgraph SLV[silver: dbt models]
        R2([bronze Delta CDF window]) --> C2[silver SQL + quarantine SQL] --> W2([MERGE silver_X + quarantine])
    end
    subgraph GLD[gold: dbt models]
        R3([silver Delta CDF window]) --> C3[gold SQL models] --> W3([MERGE gold_X])
    end
    BRZ --> SLV --> GLD
```

| Shell | Interface | Varies by entity? |
|-------|-----------|-------------------|
| `ingest(store, name, read_fn)` | read raw → enforce source contract → stamp → write bronze + quarantine | Only `read_fn`: CSV (CPPI) vs Parquet (generated) |
| dbt silver models (`delta_cdf_merge` materialization) | CDF window → model SQL → dbt tests → MERGE silver + append quarantine | SQL + keys/tags per entity |
| dbt gold models (`delta_cdf_merge` materialization) | CDF window → model SQL → dbt tests → MERGE gold | SQL + keys per product |

## 5. Requirements

- **FH-1 `MemoryStore`:** namespaced temp views (`{ns}__{table}`), per-test namespace, `drop_namespace()` teardown. Zero files under `data/lake/`.
- **FH-2 Shell tests (one per shared shell):** seed store with dirty frames → run shell → assert routing: correct tables written, clean/quarantine counts, overwrite/append modes. Assert counts and table names — never row contents (unit owns values). Batch dbt models are tested against tiny Delta fixtures (SQL/data tests + quarantine models).
- **FH-3 `run_fake(spark, seed) -> dict[str, DataFrame]`:** per domain — full generate/ingest → bronze → dbt silver → dbt gold against isolated test storage (MemoryStore + temp Delta fixtures). One call, returns every stage frame. Streaming fake world reads Delta CDF fixtures at fixed versions into temp Delta sinks.
- **FH-4 E2E assertions:** all gold frames non-empty; schemas line up across stages (no dangling column refs); invariants hold (shipping: dwell ≥ 0, on-time % ∈ [0, 100], TEU > 0; finance: amounts ≥ 0, utilization % and discrepancy rate % ∈ [0, 100]); no production lake files touched.
- **FH-5 Determinism:** same seed → same frames (chispa equality across two `run_fake` calls).
- **FH-6 Fixtures:** session `spark` (existing) + function-scoped `mem_store` (fresh namespace, auto-dropped).

## 6. Example

```python
def test_fake_world_gold_sane(spark):
    out = run_fake(spark, seed=7)
    gold = out["gold_port_performance"]
    assert gold.count() > 0
    assert gold.filter("avg_dwell_hrs < 0").count() == 0
    assert gold.filter("on_time_pct < 0 OR on_time_pct > 100").count() == 0
```

## 7. Acceptance

- **AC-7 Fake-world run:** each domain's full pipeline executes without touching production lake files (MemoryStore / isolated temp fixtures).
- **AC-14 Thin-interface/shell tests:** ingestion shell tests + dbt model tests per domain green, asserting routing/contract behaviour only.
- **AC-15 `run_fake` e2e:** per domain — gold non-empty, invariants hold, no production lake files touched.
- **AC-16 Determinism:** determinism check passes (same seed, equal frames).
- **AC-17 Suite budget:** unit + contract suite still < 5 min (AC-9); fake-world suite may run longer locally and joins CI/CD later.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-31 | FH-1, AC-14 | MemoryStore namespace isolation + teardown | same table in another namespace invisible; `drop_namespace` clears state | `tests/unit/test_store.py::test_memory_roundtrip`, `test_memory_namespace_isolation` |
| TC-32 | FH-2, AC-14 | shell tests per shared shell assert routing | routing (tables, counts, quarantine) asserted for ingest + dbt silver/gold models | `tests/unit/test_bronze.py::test_ingest_routing_via_store`, `tests/unit/test_dbt_batch.py::test_dbt_silver_routing_via_store`, `test_gold_models_sql` |
| TC-33 | FH-3, FH-4, AC-7, AC-15 | full `run_fake` e2e | 3 gold frames non-empty; invariants hold; zero Delta files touched | `tests/pipeline/test_fake_world.py::test_fake_world_end_to_end`, `test_fake_world_gold_invariants` |
| TC-34 | FH-3, FH-4, AC-15 | stage wiring edge cases | bronze/silver/gold columns line up across stages | `tests/pipeline/test_fake_world.py::test_fake_world_wiring_schemas_line_up` |
| TC-35 | FH-5, AC-16 | determinism edge: two runs with same seed | frames equal across both runs | `tests/pipeline/test_fake_world.py::test_fake_world_deterministic` |
| TC-36 | FH-6, AC-17, AC-9 | suite budget + fixture isolation | session spark + per-test mem_store; unit/contract suite < 5 min; fake-world may run longer | `tests/pipeline/test_fake_world.py::test_fake_world_deterministic` |
