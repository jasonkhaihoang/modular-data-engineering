# AGENTS.md — modular-data-engineering

Start here: `docs/REPO_MAP.md` (layout, which doc first, commands).

## Testing doctrine

Full rules: `docs/design/standard/testing.md`. Test our Python logic, shells,
dbt SQL/macros/materializations, contracts, configuration, and table/control/
checkpoint semantics. Stop at our integration boundary: do not test dbt Core
CLI output, dbt-spark adapter internals, or Spark/Delta/UC/Trino/Kafka internals
beyond an ADR or `TC-N`.

- **Cheapest altitude first:** unit + contract (`tests/unit`, `tests/contract`) →
  behavior (`tests/behavior`) → composed pipeline (`tests/pipeline`) →
  service-backed (`tests/behavior/service`, marker `service`) → reserved
  external (`live`). If unit/contract proves it, do not add a shell/behavior test.
- **Real temporary Delta:** behavior and pipeline tests use temp Delta lakes;
  `MemoryStore` only as the explicit `TableStore` seam adapter (TC-20/TC-31),
  never in behavior/pipeline paths; never modify `data/lake/`.
- **Service-backed vs live:** `service` tests run our code against real pinned
  internal services (UC, Trino, UniForm gate, Kafka/Apicurio, Schema Registry,
  Entra/Docker auth) and skip cleanly when services are down; `live` is reserved
  for external third-party/production services.
- **Verification coverage:** functional specs live at
  `docs/functional/<area>/<spec>/README.md` (`<area>` = `domains`, `platform`,
  or `skill`) with `AC-N` and sibling `coverage/` (`TC-N` + non-test checks).
  Every `AC-N` has explicit coverage; cheap/local checks run before a PR,
  heavier behavior/service checks may run in PR CI, and merge waits for every
  required item to pass. Skipped or unrun checks do not count.
- **Blind skill/prompt evals:** generation inputs contain only the skill
  body/inputs and user query; specs, ACs, expected outputs, rubrics, and answer
  keys live only in assertions/grading.
- **Invariants:** gold sanity bounds, deterministic seeds, AC/TC traceability,
  and docs test-reference checks.

## Documentation authority

Canonical sources of truth: `CONTEXT.md`, `docs/business/` (business strategy,
context and ontology, upstream of functional specs), `docs/functional/`,
`docs/design/`, and `docs/adr/`. `docs/explainers/` is ephemeral orientation,
not authoritative. Plans are ephemeral dated files under `docs/plans/`;
verification evidence lives under `docs/verification/`.

## Module vocabulary

See `CONTEXT.md`. Deep modules, small interfaces, real seams (two adapters
minimum). One shared shell per layer, never per entity.

## Platform vs domain

Keep platform/infrastructure separate from domain business logic. Platform owns
shared mechanics and wiring (`src/data_platform/`, `dbt/shared/`,
`docs/functional/platform/`); domains own business rules, products and KPIs
(`src/<domain>/`, `dbt/<domain>/`, `semantic/<domain>/`,
`docs/functional/domains/`, `docs/design/domains/`). Full boundary:
`docs/design/master/architecture.md` § Platform vs domain boundary.

## Mental model: ETL

Functional core + imperative shell, stated as plain ETL:

- Extract + Load (seam): `TableStore.read/write`. No logic.
- Transform (core): pure `DataFrame in → DataFrame out` (SQL for gold). No I/O, no session creation.
- Shell (orchestrator): `pipeline.py`, per-layer shells, Airflow DAG. Reads → transforms → checks → writes. No business if/else.

## Layer write rules

Bronze immutable append-only batch history, silver merge-after-audit, gold
merge-on-keys; RT gold natural-key MERGE. See
`docs/design/master/architecture.md` §6.1 for the full rules.

## Plans and workflow

See `docs/design/standard/plans.md` — integration branch, per-slice PRs into it
for CI, merge only after required evidence passes, and verification evidence
under `docs/verification/`.
