# AGENTS.md — modular-data-engineering

Start here: `docs/REPO_MAP.md` — task routes, module boundaries, commands, and doc map.

## Repository rules

- Keep platform mechanics in `src/data_platform/`, `dbt/shared/`, `scripts/`, `.github/`, and `docs/functional/platform/`. Keep domain rules, models, products, and KPIs in `src/<domain>/`, `dbt/<domain>/`, `semantic/<domain>/`, `docs/functional/domains/`, and `docs/design/domains/`. Platform never imports domains; domains never import each other (`test_domain_isolation.py`).
- Use the code architecture principle: **Data → Calculation → Shell → Seam → Adapter** (`docs/design/master/architecture.md` §1.1). Calculations are pure and unit-tested; shells own workflow and effects; the orchestrator is the top-level application shell; seams are I/O interfaces and adapters implement them and perform I/O; entrypoints and test harnesses wire concrete adapters and invoke the orchestrator. Keep business rules out of shells.
- Writes: bronze is immutable append-only batch history; silver is merge-after-audit; gold is merge-on-keys; RT gold is natural-key MERGE. Full rules: `docs/design/master/architecture.md` §6.1.
- Contracts and semantics: ODCS source/product contracts per domain; Avro + Schema Registry for the CDC wire; business rules are enforced by dbt data tests and unit tests at silver/gold, with quarantine as the safety net. Ossie is the canonical semantic model executed by Cube.
- Module vocabulary: platform language in `docs/design/master/architecture.md` §1.1 and `docs/design/standard/testing.md`; domain language in `docs/design/domains/<domain>.md`; `CONTEXT.md` is the router to those docs.

## Testing

Full rules: `docs/design/standard/testing.md`.

- Cheapest altitude first: unit + contract (`tests/unit`, `tests/contract`) → behavior (`tests/behavior`) → pipeline (`tests/pipeline`) → service-backed (`tests/behavior/service`, marker `service`) → external (`live`). If a cheaper test proves the behavior, do not add a shell or behavior test.
- Test our Python logic, shells, dbt SQL/macros/materializations, contracts, configuration, and table/control/checkpoint semantics. Stop at our integration boundary: do not test dbt Core CLI output, dbt-spark adapter internals, or Spark/Delta/UC/Trino/Kafka internals beyond an ADR or `TC-N`.
- Behavior and pipeline tests use real temporary Delta lakes. `MemoryStore` is only the explicit `TableStore` seam adapter (TC-20/TC-31); never use it in behavior/pipeline paths, and never modify `data/lake/`.
- `service` tests run our code against real pinned internal services and skip cleanly when services are down. `live` is reserved for external third-party or production services.
- Every AC has explicit coverage: specs live at `docs/functional/<area>/<spec>/README.md` (`domains`, `platform`, or `skill`) with sibling `coverage/README.md` (`TC-N` + non-test checks). Run cheap checks locally before a PR; heavier behavior/service checks may run in CI; skipped or unrun checks do not count.
- Skill and prompt evals are blind: generation inputs contain only the skill body/inputs and user query; specs, ACs, expected outputs, rubrics, and answer keys live only in assertions/grading.
- Invariants: gold sanity bounds, deterministic seeds, AC/TC traceability, and docs test-reference checks.

## Documentation and workflow

- Authority: `docs/business/` (strategy and ontology), `docs/functional/`, `docs/design/`, and `docs/adr/`; `CONTEXT.md` routes platform and domain language to these docs. `docs/explainers/` is ephemeral; plans live as dated files under `docs/plans/`; verification evidence lives under `docs/verification/`.
- Keep canonical docs fresh in the same change: update the owning functional spec + coverage, design/architecture docs/ADRs, `docs/REPO_MAP.md`, roadmap, and runbooks whenever code, behavior, configuration, boundaries, or evidence changes. A PR that changes documented behavior or procedures without updating its canonical docs is incomplete.
- PR gate: before merge, every claimed issue `AC-N` must have observed passing evidence (local or CI); skipped or unrun checks never count. Do not close or mark the issue done until every verified `AC-N` is checked off with its evidence summary.
- Workflow: `docs/design/standard/plans.md` — integration branch, per-slice PRs, required evidence, and verification under `docs/verification/`.
