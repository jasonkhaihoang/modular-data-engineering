# Fake-World Harness — Spec

**Status:** draft · **Audience:** builder + reviewer · Complements [`shipping-mart.md`](./shipping-mart.md) (FR-8, AC-7)

## 1. Goal

Prove pipeline behavior without touching Delta files: stage routing, cross-stage wiring, and gold invariants — all against an in-memory `MemoryStore`.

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

One shell per layer — not one per entity. Shells are thin: read → call core → write.

```mermaid
flowchart LR
    subgraph BRZ[bronze shell: ingest]
        R1([store.read<br/>raw_X]) --> C1[enforce_source] --> W1([store.write<br/>bronze_X + quarantine])
    end
    subgraph SLV[silver shell: clean_stage]
        R2([store.read<br/>bronze_X]) --> C2[clean_X core] --> W2([store.write<br/>silver_X + quarantine])
    end
    subgraph GLD[gold shell: run_product]
        R3([store.read<br/>silver_*]) --> C3[spark.sql<br/>queries/X.sql] --> W3([store.write<br/>gold_X])
    end
    BRZ --> SLV --> GLD
```

| Shell | Interface | Varies by entity? |
|-------|-----------|-------------------|
| `ingest(store, name, read_fn)` | read raw → enforce source contract → stamp → write bronze + quarantine | Only `read_fn`: CSV (CPPI) vs Parquet (generated) |
| `clean_stage(store, name, clean_fn)` | read bronze → pure clean core → write silver + quarantine | Only `clean_fn`, injected |
| `run_product(spark, store, name, views, args)` | register views → `spark.sql` file text → assert product contract → write gold | Data only: SQL file, YAML, view names |

## 5. Requirements

- **FH-1 `MemoryStore`:** namespaced temp views (`{ns}__{table}`), per-test namespace, `drop_namespace()` teardown. Zero files under `data/lake/`.
- **FH-2 Shell tests (one per shared shell):** seed store with dirty frames → run shell → assert routing: correct tables written, clean/quarantine counts, overwrite/append modes. Assert counts and table names — never row contents (unit owns values).
- **FH-3 `run_fake(spark, seed) -> dict[str, DataFrame]`:** full `generate → bronze → silver → gold` against `MemoryStore`. One call, returns every stage frame.
- **FH-4 E2E assertions:** all 3 gold frames non-empty; schemas line up across stages (no dangling column refs); invariants hold — dwell ≥ 0, on-time % ∈ [0, 100], TEU > 0.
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

- **FH-AC-1:** shell tests (3) green, asserting routing only.
- **FH-AC-2:** `run_fake` e2e green: gold non-empty, invariants hold, zero Delta files written.
- **FH-AC-3:** determinism check passes (same seed, equal frames).
- **FH-AC-4:** full suite still < 5 min (AC-9).
