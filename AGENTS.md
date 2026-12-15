# AGENTS.md — modular-data-engineering

## Testing doctrine

Three altitudes, and only three. Test the **thin interface** and the **thin shell**;
never the inner pure functions directly.

- **Thin interface**: the seam's contract (`TableStore.read/write`, `enforce_source`,
  `assert_product`). Test that the contract holds: routing, schemas, breach behaviour.
- **Thin shell**: one shared shell per layer (`ingest`, `clean_stage`, `run_product`).
  Test through the store: seed `MemoryStore` → run the shell → read the tables back
  → assert rows, counts, reason codes with chispa. No hand-built frames passed
  straight into cores.
- **Invariants**: cross-cutting truths asserted wherever they surface (gold sanity
  bounds, determinism under fixed seed, AC traceability).

Inner pure functions (`clean_events`, `clean_vessels`, `generate_all`, …) are
implementation detail. They ride along inside shell tests; testing them directly
couples tests to implementation and makes refactors fragile. If a shell test
cannot reach some behaviour, the shell is missing a seam — fix the seam, not the
test altitude.

## Module vocabulary

See `CONTEXT.md`. Deep modules, small interfaces, real seams (two adapters
minimum). One shared shell per layer, never per entity.
