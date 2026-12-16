# AGENTS.md — modular-data-engineering

## Testing doctrine

Test only the thin interface, imperative shell, and invariants. Four altitudes, and only four.

- **Thin interface**: the seam's contract (`TableStore.read/write`, `enforce_source`,
  `assert_product`). Test that the contract holds: routing, schemas, breach behaviour.
- **Imperative shell**: one shared shell per layer (`ingest`, `clean_stage`, `run_product`).
  Test through the store: seed `MemoryStore` → run the shell → read the tables back
  → assert rows, counts, reason codes with chispa. No hand-built frames passed
  straight into cores.
- **Fake-world e2e**: full `generate → bronze → silver → gold` against `MemoryStore`
  (`run_fake`). Asserts stage wiring, schemas line up, gold invariants hold, zero Delta
  files touched, deterministic under fixed seed.
- **Real smoke e2e**: `make run` against `DeltaStore` plus the Airflow DAG run. Asserts
  the real lake path works end to end: Delta tables written, 3 gold products non-empty,
  DAG tasks green, DAG output matches local run.
- **Invariants**: cross-cutting truths asserted at every altitude above (gold sanity
  bounds, determinism under fixed seed, AC traceability).

Inner pure functions (`clean_events`, `clean_vessels`, `generate_all`, …) ride
along inside shell tests; testing them directly couples tests to implementation
and makes refactors fragile. If a shell test cannot reach some behaviour, the
shell is missing a seam — fix the seam, not the test altitude.

## Module vocabulary

See `CONTEXT.md`. Deep modules, small interfaces, real seams (two adapters
minimum). One shared shell per layer, never per entity.

## Mental model: ETL

Functional core + imperative shell, stated as plain ETL:

- Extract + Load (seam): `TableStore.read/write`. No logic.
- Transform (core): pure `DataFrame in → DataFrame out` (SQL for gold). No I/O, no session creation.
- Shell (orchestrator): `pipeline.py`, per-layer shells, Airflow DAG. Reads → transforms → checks → writes. No business if/else.

## Layer write rules

Bronze append, silver merge-after-audit, gold merge-on-keys. See
`docs/design/master/architecture.md` §11 for the full rules.

## Plans and workflow

- Keep workflows tool-agnostic; any specific tool is optional, never required.
- Implementation plans are the implementer's build plan (build order, worktrees, per-AC verification). Scaffolding/topology decisions go in the ticket body or design doc, not the plan.
- Keep ephemeral implementation plans in a dedicated plans folder, separate from canonical docs under `docs/design`.
