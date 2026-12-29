# Coding standards — modular-data-engineering

Read during review, not implementation. Mechanical rules are enforced by tests
(including AC/TC traceability in `tests/unit/test_traceability.py` and docs
test-reference checks in `tests/unit/test_docs_references.py`), by
`scripts/static_check.py` plus `ruff` (run `make static-check`, CI job
`static-check`); this file holds the judgement calls a reviewer must weigh.

## Shape

- Follow the architecture vocabulary in `docs/design/master/architecture.md`
  §1.1 (test vocabulary in `docs/design/standard/testing.md`; `CONTEXT.md` routes
  language docs): **Data → Calculation → Shell → Seam → Adapter**. Calculations
  are pure (`DataFrame in → DataFrame out`, dbt SQL) and unit-tested; shells own
  workflow and effects and never construct concrete adapters; seams are I/O
  interfaces; adapters perform I/O and are wired by entrypoints/test harnesses.
  The orchestrator is the top-level application shell; CLI/DAG/test entrypoints
  are not orchestrators. A new seam needs real variation (a second adapter);
  otherwise inline it.
- Platform code (`src/data_platform/`) must not import domain packages
  (`shipping`, `finance`); domains must not import each other.
- One shared shell per layer, never per entity. New entities plug data into the
  existing shells or a new core function — not new shells.
- Keep interfaces small and honest: invariants, error modes, and ordering live with
  the module, not in the caller.

## Code

- Match the surrounding style; prefer names from the platform/domain language docs routed by `CONTEXT.md` over synonyms.
- Keep functions short and single-purpose; extract when the same shape repeats,
  not speculatively.
- Fail closed at contract gates (`ContractBreach`); quarantine recoverable row-level
  breaches with a reason code. No silent drops.
- Behaviour or schema changes update the canonical docs in the same PR
  (`docs/design/master/architecture.md` §11 rules, functional FR/AC/TC).

## Tests

- Put a test at the lowest altitude that proves the behaviour (see
  `docs/design/standard/testing.md`): cheapest first — if unit/contract proves
  it, do not add a shell/behavior test for the same thing. Use behavior for
  one job against real temporary Delta (`seam`, `shell`, `streaming`, `dbt`),
  composed pipeline behavior e2e, opt-in service-backed behavior, or reserved
  external live checks only when the cheaper level cannot observe the boundary.
- Assert the observable contract (tables, counts, reason codes, control versions,
  bounds) over implementation details. Do not mock cores, assert dbt CLI
  stdout/log formatting, or test engine internals beyond ADR/TC requirements.
  `MemoryStore` is only the explicit TableStore seam adapter test; behavior and
  pipeline paths use real temporary Delta tables.
- Every functional `TC-N` is cited by its test; new edge cases get a `TC-N` and
  verification coverage before they get a test. Test-case design belongs to the
  functional spec's `coverage/`; design and implementation write/run tests and
  other verification items from it, never inventing expectations later. Keep
  documented test file/function references current.

## Docs

- `AGENTS.md` stays a short pointer file (≤100 lines) and points to
  `docs/REPO_MAP.md`; durable rules go in `docs/design/standard/`, specs in
  `docs/functional/`.
- Update in place; do not leave a stale copy beside the new one.
- Never commit secret files or secret values; static-check rejects tracked
  `.env`/key files and common token patterns.
