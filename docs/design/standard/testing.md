# Testing — modular-data-engineering

Four altitudes, and only four. Inner pure functions ride along inside shell
tests; testing them directly couples tests to implementation.

## Altitudes

- **Thin interface**: the seam's contract (`TableStore.read/write/merge`,
  `enforce_source`, `assert_product`). Proves routing, schemas, breach behaviour.
- **Imperative shell**: one shared shell per layer (`ingest`; batch silver/gold are
  dbt models tested against tiny Delta fixtures). Seed `MemoryStore` → run shell →
  read back → assert rows, counts, reason codes. No hand-built frames into cores.
- **Fake-world e2e**: full `generate → bronze → silver → gold` via `run_fake`
  against `MemoryStore`. Proves stage wiring, schemas line up, gold invariants
  hold, zero Delta files touched, deterministic under fixed seed.
- **Real smoke e2e**: `make run` against `DeltaStore` + Airflow DAG run. Proves
  the real lake path: Delta tables written, 3 gold products non-empty, DAG tasks
  green, DAG output matches local run.

**Invariants** (asserted at every altitude): gold sanity bounds (dwell ≥ 0,
on-time % ∈ [0,100], TEU > 0), determinism under fixed seed, AC/TC traceability.

## Functional specs and test cases

Every functional spec under `docs/functional/domains/` and
`docs/functional/platform/` carries a `## Test cases` table. Each row is a
normative test case:

- a stable global ID (`TC-N`, never renumbered),
- the `AC-N` it defends,
- the edge case and expected outcome,
- the test that cites it.

Edge-case checklist — each spec's test cases cover the applicable classes:
empty input, null/missing keys, duplicate keys, out-of-order/late data, boundary
values, schema drift (missing/extra columns), contract breach/quarantine reason
codes, replay/rerun/idempotency, external service unavailable (skip or fail closed).

Rules:

- `TC-N` IDs are unique across all specs; every `AC-N` has at least one `TC-N`.
- Every `TC-N` is cited by at least one test.
- `tests/unit/test_traceability.py` enforces AC→design, AC→test, AC→TC, TC→test,
  unique TC IDs, and the `## Test cases` section. Canonical design docs are
  `docs/design/master/*.md` and `docs/design/domains/*.md`.
- Test cases pick one of the four altitudes above; they do not add a fifth.

## Fixtures

- Session `spark` in `tests/conftest.py` (real local Spark, `get_spark`).
- Function-scoped `mem_store` per test file (fresh namespace, auto-dropped).
  Shared-fixture migration is pending — see plan.
- Live catalog/query tests (`test_uc.py`, `test_trino.py`, `test_uniform_gate.py`)
  skip unless Unity Catalog (`8082`) / Trino (`8081`) are up and `make run` (or the
  gate fixture) has produced the tables.
- dbt model tests (`test_dbt_batch.py`) run the shipping dbt project through the
  Spark Thrift Server against isolated temp Delta fixtures.

## Conventions

- Shell tests assert counts, tables, reason codes — never row contents
  (row equality belongs to e2e determinism checks only).
- Quarantine/reject paths asserted, not just happy paths.
- Suite budget: unit + contract suite < 5 min on a laptop (AC-9); fake-world/behaviour suite may take longer and is wired into CI/CD later.
