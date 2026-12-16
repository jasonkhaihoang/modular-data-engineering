# Testing — modular-data-engineering

Four altitudes, and only four. Inner pure functions ride along inside shell
tests; testing them directly couples tests to implementation.

## Altitudes

- **Thin interface**: the seam's contract (`TableStore.read/write/merge`,
  `enforce_source`, `assert_product`). Proves routing, schemas, breach behaviour.
- **Imperative shell**: one shared shell per layer (`ingest`, `clean_stage`,
  `run_product`). Seed `MemoryStore` → run shell → read back → assert rows,
  counts, reason codes. No hand-built frames into cores.
- **Fake-world e2e**: full `generate → bronze → silver → gold` via `run_fake`
  against `MemoryStore`. Proves stage wiring, schemas line up, gold invariants
  hold, zero Delta files touched, deterministic under fixed seed.
- **Real smoke e2e**: `make run` against `DeltaStore` + Airflow DAG run. Proves
  the real lake path: Delta tables written, 3 gold products non-empty, DAG tasks
  green, DAG output matches local run.

**Invariants** (asserted at every altitude): gold sanity bounds (dwell ≥ 0,
on-time % ∈ [0,100], TEU > 0), determinism under fixed seed, AC traceability.

## Fixtures

- Session `spark` in `tests/conftest.py` (real local Spark, `get_spark`).
- Function-scoped `mem_store` per test file (fresh namespace, auto-dropped).
  Shared-fixture migration is pending — see plan.
- Live catalog/query tests (`test_uc.py`, `test_trino.py`) skip unless Unity
  Catalog (`8082`) / Trino (`8081`) are up and `make run` has produced gold.

## Conventions

- Shell tests assert counts, tables, reason codes — never row contents
  (row equality belongs to e2e determinism checks only).
- Quarantine/reject paths asserted, not just happy paths.
- Suite budget: < 5 min on a laptop (AC-9).
