# AGENTS.md — modular-data-engineering

Start here: `docs/REPO_MAP.md` (layout, which doc first, commands).

## Testing doctrine

Test our Python logic, shells, dbt SQL/macros/materializations, contracts,
configuration, and table/control/checkpoint semantics. Do not test dbt Core CLI
stdout/log formatting, dbt-spark adapter internals, or Spark/Delta/UC/Trino/Kafka
internals beyond what an ADR or `TC-N` requires. Full rules:
`docs/design/standard/testing.md`.

- **Unit + contract (`tests/unit`, `tests/contract`):** pure Python logic,
  static config/path/traceability/docs-reference checks, SQL/model logic via
  Spark temp views, ODCS/Avro contracts and YAML-driven gate mutation proofs.
  Fast, no Delta I/O, no services.
- **Behavior (`tests/behavior/{seam,shell,streaming,dbt}`):** one job at a time
  against real temporary Delta tables (`tmp_path`/`tmp_path_factory`, Parquet +
  `_delta_log`) through `DeltaStore`/Spark. Seam = `TableStore` adapters
  (`MemoryStore` only as the explicit seam adapter for TC-20/TC-31); shell =
  bronze/watermark/verify/streaming ingest/generator CLI; streaming = RT SQL
  and the real `stream_rt` job on temp Delta CDF fixtures with checkpoint
  restart/replay; dbt = shipping/finance silver/gold on temp Delta through the
  Thrift Server with shared session fixtures. No `MemoryStore` in behavior paths; `data/lake/` untouched.
- **Pipeline (`tests/pipeline`):** composed pipeline behavior e2e per domain on an
  explicit temp `lake_root` (`run_synthetic`), stage wiring/schema alignment, gold
  invariants, determinism with zero production `data/lake/` changes, `run_verify`
  over the temp lake via `DeltaStore`, and streaming CDF fixtures/temp sinks.
- **Service-backed behavior (`tests/behavior/service`, marker `service`):**
  real pinned internal service containers (UC registration/three-part read,
  Trino reads/bounds/freshness/read-only/no static keys, UniForm V3 gate,
  Kafka/Apicurio roundtrip, Schema Registry alignment, Entra/Docker auth
  denial). Default `pytest` excludes only `live` (`-m "not live"`), so
  service-backed tests are included by default and skip when services are down;
  run them explicitly with `pytest tests/behavior/service -m service` when
  services are up. Pure config halves stay in unit/behavior.
- **Live external (reserved marker `live`):** opt-in checks against real
  third-party/production services we do not control; run with `pytest -m live`.
- **Invariants:** gold sanity bounds (dwell ≥ 0, on-time % ∈ [0,100], TEU > 0),
  determinism under fixed seed, AC/TC traceability, and docs test-reference
  checks.

Functional specs live at `docs/functional/<area>/<spec>/README.md` with
normative verification coverage (test cases `TC-N` + other verification
mechanisms) in the sibling `coverage/` folder — see
`docs/design/standard/testing.md`.

## Documentation authority

Canonical sources of truth are `CONTEXT.md`, `docs/business/` (business
strategy, context and ontology, upstream of functional specs),
`docs/functional/`, `docs/design/`, and `docs/adr/`. Files under
`docs/explainers/` are ephemeral orientation material: they may go stale and
are not authoritative. Use them for context, not for requirements,
architecture, or implementation facts.

## Module vocabulary

See `CONTEXT.md`. Deep modules, small interfaces, real seams (two adapters
minimum). One shared shell per layer, never per entity.

## Platform vs domain

Keep platform/infrastructure changes separate from domain business logic.
Platform owns shared mechanics and wiring (`src/data_platform/`, `dbt/shared/`,
`docs/functional/platform/`); domains own business rules, products and KPIs
(`src/<domain>/`, `dbt/<domain>/`, `docs/functional/domains/`). Full boundary:
`docs/design/master/architecture.md` § Platform vs domain boundary.

## Mental model: ETL

Functional core + imperative shell, stated as plain ETL:

- Extract + Load (seam): `TableStore.read/write`. No logic.
- Transform (core): pure `DataFrame in → DataFrame out` (SQL for gold). No I/O, no session creation.
- Shell (orchestrator): `pipeline.py`, per-layer shells, Airflow DAG. Reads → transforms → checks → writes. No business if/else.

## Layer write rules

Bronze append, silver merge-after-audit, gold merge-on-keys. See
`docs/design/master/architecture.md` §11 for the full rules.

## Plans and workflow

See `docs/design/standard/plans.md` — integration branch, per-slice PRs into it
for CI, and verification evidence under `docs/verification/`.
