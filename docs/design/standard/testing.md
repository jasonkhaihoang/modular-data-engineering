# Testing — modular-data-engineering

Tests are organised by altitude so each test answers one question in our own
scope. Test our Python logic, shells, dbt model SQL, macros, materializations,
contracts, configuration, and table/control/checkpoint semantics. Do not test
dbt Core CLI parsing/output, dbt-spark adapter internals, or Spark/Delta/UC/
Trino/Kafka internals beyond an ADR or `TC-N` requires; service-backed
checks of our configuration and observable outcomes are allowed as opt-in
`service` tests. The canonical vocabulary for behavior tests and verification
coverage is defined in [Vocabulary](#vocabulary) below.

## Layout

```text
tests/
├── contract/                  # ODCS YAML + Avro contract checks
├── unit/                      # pure Python/SQL logic and static checks (fast, no Delta I/O)
├── behavior/
│   ├── seam/                  # TableStore + Delta/Spark seam contracts
│   ├── shell/                 # one Python job: bronze, watermark, verify, streaming ingest, generator CLI
│   ├── streaming/             # real stream_rt job behavior on temp Delta CDF + sink
│   ├── dbt/                   # one dbt pipeline against temp Delta + Thrift Server
│   │   ├── test_shipping_silver.py
│   │   ├── test_shipping_gold.py
│   │   ├── test_finance_silver.py
│   │   ├── test_finance_gold.py
│   │   └── test_delta_cdf_merge.py
│   └── service/               # service-backed behavior: real pinned UC/Trino/Kafka/Apicurio containers
├── pipeline/                  # composed multi-job e2e, real temp Delta
└── live/                      # reserved for future external SaaS/production tests (marker live)
```

Flat dbt test filenames avoid pytest module-name collisions across domain
subdirectories.

## Vocabulary

**Behavior test**: A test that exercises our application shells/jobs against real local dependencies using deterministic synthetic/seeded data (for example real Spark + real temporary Delta tables); includes shell, dbt, pipeline e2e and service-backed behavior tests. Unit and contract tests are separate; behavior tests are not called pipeline behavior tests.

**Synthetic data**: Deterministic seeded fixtures and injected dirty rows used by unit and behavior tests. Synthetic data is test input, not a fake service; there are no fake services today.

**Shell behavior test**: A behavior test exercising one imperative shell/job at a time (raw → bronze ingest, streaming bronze micro-batch, watermark ingest, verify, or one dbt pipeline) against real temporary Delta tables; no external service is needed unless the job crosses that boundary.

**Pipeline e2e behavior test**: A behavior test composing multiple jobs (for example generate → bronze → dbt silver → dbt gold) against an explicit temporary Delta lake root; proves stage wiring, schema alignment, invariants, determinism and zero production-lake changes.

**Service-backed behavior test**: A behavior test that runs our code against real pinned internal service images (Unity Catalog, Trino, Kafka, Apicurio, Postgres) in a controlled Compose world with controlled test data. The service implementation is real, not faked; its lifecycle and state are owned by the test world. Requires Docker/Compose; included in default `pytest` and skips when services are down (marked `service`).

**Live test**: An opt-in test against real external services we do not control (third-party SaaS, production APIs). Requires credentials/network and is marked `live`; reserved for external-only checks. Open-source services we run ourselves are service-backed behavior tests, not live tests.

**Verification coverage**: The plan in a functional spec's `coverage/` folder proving each `AC-N`: normative test cases (`TC-N`) plus other verification mechanisms such as smoke commands, snapshots, mutation proofs, artifact/state assertions and service or manual checks. Tests are one part of verification, not the whole of it.

**Test case**: A numbered scenario (`TC-N`) in a functional spec's `coverage/` folder that pins an edge case and the `AC-N` it defends; test cases are one part of verification coverage alongside smoke commands, snapshots, mutation proofs and other checks. Enforced by traceability tests.

## Targeted test selection

[`test-map.json`](../../../test-map.json) maps changed paths to CI jobs and
pytest targets. `scripts/select_tests.py` resolves changed files (explicit
`--files` or git `--base`/`--head`) into selected jobs/targets and a CI matrix;
`--all` selects everything and `--github-output` emits compact
`jobs`/`targets`/`matrix`/`has_matrix` for CI.
`scripts/run_selected_tests.py <job>` runs one job's selected targets from the
`TEST_TARGETS` JSON. Rules are first-match per file: trivial docs such as
`docs/plans/**`, `docs/roadmap/**` and `docs/adr/**` select no tests; unmatched
paths fall back to all jobs. Tests under `tests/behavior/` run through the `test-behavior` dynamic
matrix: non-service files get one runner per file; service-backed files are grouped by service profile (`serving`, `streaming`, `silo-streaming`, `airflow-silo`, `semantic`) so the selected files in a profile share one runner, Compose stack, seed, and parity snapshot. `tests/behavior/service/test_governance_service.py` runs only in the dedicated `test-governance-service` job selected via `test-map.json`. New files under `tests/behavior/` are discovered automatically, but a new service test file must be assigned to a service profile instead of falling back to `services=all`. Tests under `tests/pipeline/` run through `test-pipeline` with one runner per file.

"Source changes" means files outside the test tree (`src/`, `dbt/`, `cdc/`,
`trino/`, config, etc.). Editing or adding a test file selects that test file
automatically; a source-only change cannot infer test dependencies, so
`test-map.json` maps it to relevant test targets (a test file or a directory
whose tests are discovered). For a source-only change to include a brand-new
test file, point the map rule at it or at its directory.

## Altitudes

**Cheapest altitude first:** prove each behaviour at the lowest/cheapest level
that can observe it — unit/contract before behavior/shell, behavior before
service/live. If a unit or contract test can prove it, do not add a shell or
behavior test for the same thing. Higher-altitude tests exist for wiring, real
temporary Delta, or service boundaries that cheaper tests cannot exercise.

- **Unit + contract (fast logic/static):**
  - `tests/unit/`: pure Python logic (generators, CDC schema/topic helpers,
    trigger bounds, catalog/path/config checks, SQL/model logic via Spark temp
    views, docs/test-reference checks) and static invariants. No Delta I/O and
    no external services.
  - `tests/contract/`: ODCS YAML parse/validate checks, YAML-driven gate
    mutation proofs, ODCS↔Avro alignment/evolution and the producer structural
    gate (Spark DataFrames only, no lake writes).
- **Behavior (one job at a time, real temporary Delta):**
  - `behavior/seam/`: `TableStore` adapters (`DeltaStore` on temp Delta;
    `MemoryStore` only as the explicit seam adapter covered by TC-20/TC-31),
    Delta roundtrip/parameterized SQL (TC-15/TC-16).
  - `behavior/shell/`: one Python job per test — bronze ingest stops at
    bronze, watermark ingestion, `run_verify`, generator CLI/seed artifacts,
    streaming bronze micro-batch (decode/gate/quarantine/CDF/replay). Streaming
    bronze ingestion is separate from the RT transformation job.
  - `behavior/streaming/`: RT product SQL/MERGE on temp Delta CDF fixtures plus
    the real `stream_rt(spark, product, store=..., sink=DeltaRtSink(tmp_path),
    checkpoint_dir=..., available_now=True)` job with seeded snapshots,
    checkpoint restart after a new CDF version, and idempotent replay. No
    Kafka/UC/Iceberg required.
  - `behavior/dbt/`: one dbt pipeline against tiny temp Delta fixtures through
    the Spark Thrift Server. Shipping silver/gold and finance silver/gold are
    split into flat files; shared CDF-window/rerun/full-refresh/SCD2
    materialization cases live in `test_delta_cdf_merge.py`. Assert tables,
    rows, control versions and dbt test pass/fail outcomes — never CLI stdout
    or log formatting.
- **Pipeline (composed wiring):** per-domain pipeline behavior e2e on an explicit temp
  lake root (`tests.synthetic.run_synthetic(spark, domain, lake_root=...)`): `generate →
  bronze → dbt silver → dbt gold`; returns stage frames; `run_verify` tests read
  the same temp lake through `DeltaStore`; determinism checks assert equal frames
  and zero new files under `data/lake/`. The streaming behavior uses
  fixed-version Delta CDF fixtures and temp Delta sinks.
- **Service-backed behavior (included by default, marker `service`):**
  - `tests/behavior/service/`: our code against real pinned internal service
    containers — UC registration/three-part read, Trino reads/bounds, Silo
    streaming RT checkpoints/health/Trino read (`test_streaming_silo.py`),
    Kafka→bronze checkpoint restart on Silo (`test_streaming_silo_kafka.py`),
    block and recovery of the real ingest container (`test_streaming_container.py`),
    Airflow runtime Silo/UC wiring (`test_airflow_silo.py`), Kafka/Apicurio
    topic/partition/Avro roundtrip, Schema Registry alignment, and
    Cube/Superset/Grafana semantic-stack integration contracts. Service tests
    assert only our observable contracts, never third-party service-internal
    behavior (UC auth denial, Trino write rejection, Cube write rejection or
    UniForm V3 capability) and never create/drop tables to replace seeded
    pipeline output; missing seeded data is an explicit skip. Pure config/helper
    halves stay in unit tests.
  - Marker `service` is registered in `pyproject.toml` with `--strict-markers`;
    default `pytest` excludes only external `live` tests (`-m "not live"`), so
    service-backed tests are included by default and skip cleanly when
    Compose/Docker services or seeded tables are down. Run them explicitly with
    `pytest tests/behavior/service -m service` (`make test-service`) when
    services are up. CI matrices start `serving` (Silo/UC/Trino + seed),
    `streaming` (Kafka/Apicurio), `silo-streaming` (Silo + Kafka/Apicurio; its container test builds the
    streaming image itself),
    `airflow-silo` (Silo/UC + Airflow scheduler), `semantic`, or `all`.
- **Live external (reserved, marker `live`):** opt-in checks against real
  third-party/production services we do not control; run with `pytest -m live`.
  Open-source services we run ourselves belong to service-backed behavior, not
  this category.

## Real temp Delta rule

Behavior and pipeline fixtures live under pytest temp directories as real Delta
tables (Parquet data + `_delta_log`), read/written through `DeltaStore`/Spark
Delta with an explicit `AddressLayout(domain, lake_root)` and no global path.

- `data/lake/` is never modified by tests; both shipping and finance
  pipeline behavior determinism tests assert zero production lake changes.
- `MemoryStore` remains only as the explicit `TableStore` seam adapter coverage
  where TC-20/TC-31 require it (`tests/behavior/seam/test_store.py`). No
  `MemoryStore` in behavior/pipeline paths.
- `run_synthetic` requires an explicit `lake_root`, which the caller cleans up. `run_verify` tests receive a `DeltaStore`/temp lake instead of
  reconstructing a `MemoryStore` from frames.

## Functional specs and verification coverage

Each functional spec lives at `docs/functional/<area>/<spec>/README.md`
(`<area>` is `domains`, `platform`, or `skill`). Its normative verification plan lives in
the sibling `coverage/` folder (`coverage/README.md`, split further only if
large). Every `AC-N` in the spec must have at least one verification item in
coverage:

- **Test cases** (`## Test cases` table): each row is a stable global ID
  (`TC-N`, never renumbered), the `AC-N` it defends, the edge case and expected
  outcome, and the test(s) carrying `@pytest.mark.tc("TC-N", ...)` metadata.
- **Other verification mechanisms** alongside test cases when applicable:
  smoke/CLI commands, snapshots/golden outputs, state/artifact assertions,
  mutation/traceability proofs, negative probes, service checks, and manual
  checks. Tests (unit, contract, behavior, pipeline, service) are one part of
  verification, not the whole of it.

Test-case design belongs to the functional-spec phase: `to-spec` authors the
spec `README.md` + `AC-N` and the `coverage/` verification plan before the human
gate. Design and implementation consume `TC-N` and the verification items; they
write/run tests and evidence against them rather than inventing expectations
later. If a gap is found, return to the functional spec/coverage first.

**Verification timing and PRs:** every `AC-N` must have its explicit test case
and verification items before implementation. Run the cheapest checks locally
before raising a PR. Behavior, service-backed, or other resource-heavy checks
may run in PR CI (or the required service environment) when those resources are
unavailable locally; the PR must list each `AC-N` item as locally verified or
pending CI, and must not merge until every required item has an observed passing
result. A skipped or unrun check is never evidence.

**Blind skill/prompt evals:** generation inputs carry only the skill
body/inputs and user query. Functional specs, `AC-N` text, expected outputs,
rubrics, and answer keys live only in eval assertions/grading so a passing run
proves the skill delivers.

Edge-case checklist — each spec's test cases cover the applicable classes:
empty input, null/missing keys, duplicate keys, out-of-order/late data, boundary
values, schema drift (missing/extra columns), contract breach/quarantine reason
codes, replay/rerun/idempotency, external service unavailable (skip or fail closed).

Rules:

- `TC-N` IDs are unique across all specs; every `AC-N` has at least one `TC-N`.
- Every test function defending a test case carries `@pytest.mark.tc("TC-N")`
  metadata (multiple IDs: `@pytest.mark.tc("TC-7", "TC-32")`). The marker is
  registered in `pyproject.toml`; tests run with `--strict-markers`. Metadata
  applies across unit, contract, behavior and pipeline tests:
  ```python
  @pytest.mark.tc("TC-3")
  def test_silver_vessels_quarantine(...):
      ...
  ```
- `tests/unit/test_traceability.py` reads the coverage declarations and test
  metadata to derive TC→test coverage. Every non-pending `TC-N` must be tagged
  on at least one test; pending `TC-N` IDs live in `_PENDING_TC` and must not
  be tagged. Thus tagged IDs are covered and pending IDs are the remaining
  uncovered cases needing a test. Explicitly partial-pending IDs also live in
  `_PARTIAL_PENDING_TC` (currently TC-74: its visual-gate review/fallback-
  decision portion is covered by #44 while its Grafana RT dashboard portion
  stays pending #46); they stay in `_PENDING_TC`, may carry partial-coverage
  metadata, and are not counted as fully covered.
- `tests/unit/test_traceability.py` also enforces AC→design, AC→test, AC→TC,
  unique TC IDs, and that each spec has `coverage/README.md` with a
  `## Test cases` section. Canonical design docs are `docs/design/master/*.md`
  and `docs/design/domains/*.md`. Non-test verification items are checked at the
  evidence walk (rung 5) until automated coverage exists.
- `tests/unit/test_docs_references.py` checks test file/function references in
  functional specs, coverage docs, design docs, the explainer and top-level docs
  resolve to real test files and functions. Skill specs under `docs/functional/skill/`
  are eval-driven; their promptfoo coverage is recorded in `coverage/README.md` and
  held procedurally at rung 5 until eval-case scanning exists.
- No M4 semantic-layer TC IDs remain pending: TC-67..TC-80 are covered with
  `@pytest.mark.tc(...)` metadata (TC-74 spans #44's visual-gate review/fallback
  tests and #46's Grafana RT operations tests; TC-75 is covered by #47's
  stack/runbook tests). Serving auth/catalog config is covered at unit altitude
  (`tests/unit/test_auth.py`, `tests/unit/test_serving_auth.py`,
  `tests/unit/test_trino.py`); Silo STS credential vending, UC token denial and
  Entra ID token propagation are M5 items covered by the governance service gate
  and env-only config tests (ADR 0008/0009).
- Test cases pick one of the altitudes above; they do not add a fifth.

## Fixtures

- Root `tests/conftest.py`: session `spark` (real local Spark via `get_spark`,
  Spark 4 local stability with `spark.default.parallelism=2`), `entra`, and
  shared shipping/finance behavior fixtures on explicit temp lake roots with
  cleanup.
- `tests/behavior/dbt/conftest.py`: session-scoped `base_lake`,
  `incremental_state`, `finance_dbt_lake`, `finance_history_lake` (shared
  helpers in `tests/behavior/dbt/helpers.py`) so splitting dbt tests by
  pipeline does not multiply dbt runs.
- Behavior shell/streaming fixtures use `tmp_path`/`tmp_path_factory` real temp
  Delta lakes via `DeltaStore(lake_root=...)` and `DeltaRtSink(tmp_path)`.
- Service-backed tests live under `tests/behavior/service/` (marked `service`)
  and skip cleanly when Compose/Docker services are down; pure config assertions
  are in unit tests.
- dbt model tests run the shipping and finance dbt projects through the Spark
  Thrift Server against isolated temp Delta fixtures.

## Conventions

- Behavior tests assert tables, counts, reason codes, control versions and
  contract outcomes — never dbt CLI stdout/log formatting or engine internals
  beyond what an ADR/TC requires.
- Quarantine/reject paths asserted, not just happy paths.
- Suite budget: unit + contract suite < 5 min on a laptop (AC-9); moving
  Delta-heavy tests into behavior/pipeline keeps the fast suite fast.
  Behavior/pipeline suites may take longer locally and run in parallel on
  GitHub Actions: `unit-contract` plus the dynamic `test-behavior` and
  `test-pipeline` matrices directly on Linux workers. CI selects only the
  tests matched by `test-map.json` for the changed files; each matrix entry
  is one runner, so non-service files under `tests/behavior/` and
  `tests/pipeline/` run per file while service-backed files grouped by profile
  share one runner and seeded stack. Service tests share session fixtures from
  `tests/behavior/service/conftest.py` for readiness and Trino parity snapshots.
- Local Linux parity: `Dockerfile.test` + `make test-container` runs the
  non-service suite in a plain Linux container on Docker Desktop (Python 3.11 +
  Java 17 + repo deps; no Docker daemon/socket/DinD). Service-backed tests run
  on the host against Docker Desktop service containers; on GitHub Actions the
  same tests run on the Linux host with Compose service containers (UC/Trino or
  Kafka/Apicurio).
