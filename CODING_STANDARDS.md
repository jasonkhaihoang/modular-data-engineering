# Coding standards — modular-data-engineering

Read during review, not implementation. Mechanical rules are enforced by tests
(including AC/TC traceability in `tests/unit/test_traceability.py` and docs
test-reference checks in `tests/unit/test_docs_references.py`); this file
holds the judgement calls a reviewer must weigh.

## Shape

- Respect the seams in `CONTEXT.md`: pure functional cores (`DataFrame in → DataFrame out`),
  thin imperative shells (read → transform → check → write), I/O only in `io/` and
  `pipeline.py`. A new interface is a seam only when a second adapter exists; otherwise
  inline it.
- One shared shell per layer, never per entity. New entities plug data into the
  existing shells or a new core function — not new shells.
- Keep interfaces small and honest: invariants, error modes, and ordering live with
  the module, not in the caller.

## Code

- Match the surrounding style; prefer names from `CONTEXT.md` over synonyms.
- Keep functions short and single-purpose; extract when the same shape repeats,
  not speculatively.
- Fail closed at contract gates (`ContractBreach`); quarantine recoverable row-level
  breaches with a reason code. No silent drops.
- Behaviour or schema changes update the canonical docs in the same PR
  (`docs/design/master/architecture.md` §11 rules, functional FR/AC/TC).

## Tests

- Put a test at the lowest altitude that proves the behaviour (see
  `docs/design/standard/testing.md`): pure/static unit or contract, behavior for
  one job against real temporary Delta (`seam`, `shell`, `streaming`, `dbt`),
  composed pipeline pipeline behavior e2e, opt-in service-backed behavior, or reserved external live checks.
- Assert the observable contract (tables, counts, reason codes, control versions,
  bounds) over implementation details. Do not mock cores, assert dbt CLI
  stdout/log formatting, or test engine internals beyond ADR/TC requirements.
  `MemoryStore` is only the explicit TableStore seam adapter test; behavior and
  pipeline paths use real temporary Delta tables.
- Every functional `TC-N` is cited by its test; new edge cases get a `TC-N` before
  they get a test. Keep documented test file/function references current.

## Docs

- `AGENTS.md` stays a short pointer file; durable rules go in
  `docs/design/standard/`, specs in `docs/functional/`.
- Update in place; do not leave a stale copy beside the new one.
