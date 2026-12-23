# Testing — modular-data-engineering

Tests are organised by altitude so each test answers one question in our own
scope. Test our Python logic, shells, dbt model SQL, macros, materializations,
contracts, configuration, and table/control/checkpoint semantics. Do not test
dbt Core CLI parsing/output, dbt-spark adapter internals, or Spark/Delta/UC/
Trino/Kafka internals beyond what an ADR or `TC-N` requires; service-backed
checks of our configuration and observable outcomes are allowed as opt-in
`service` tests. Canonical terminology for behavior tests, shell behavior
tests, pipeline e2e behavior tests, service-backed behavior tests and live
tests is in [`CONTEXT.md`](../../../CONTEXT.md).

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
matrix (one runner per test file, including `tests/behavior/service/`); tests
under `tests/pipeline/` run through `test-pipeline`. New files under either
directory are discovered automatically and become matrix entries without
editing the workflow. Service-backed behavior files carry matrix service
metadata (`serving`, `streaming`, or `all` for a new unclassified service
file), so their runner starts the needed Compose services.

"Source changes" means files outside the test tree (`src/`, `dbt/`, `cdc/`,
`trino/`, config, etc.). Editing or adding a test file selects that test file
automatically; a source-only change cannot infer test dependencies, so
`test-map.json` maps it to relevant test targets (a test file or a directory
whose tests are discovered). For a source-only change to include a brand-new
test file, point the map rule at it or at its directory.

## Altitudes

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
  lake root (`run_synthetic(spark, seed, scale, now, lake_root)`): `generate →
  bronze → dbt silver → dbt gold`; returns stage frames; `run_verify` tests read
  the same temp lake through `DeltaStore`; determinism checks assert equal frames
  and zero new files under `data/lake/`. The streaming behavior uses
  fixed-version Delta CDF fixtures and temp Delta sinks.
- **Service-backed behavior (included by default, marker `service`):**
  - `tests/behavior/service/`: our code against real pinned internal service
    containers — UC registration/three-part read, Trino reads/bounds/read-only/
    no static keys, UniForm freshness and catalog-managed V3 gate, Kafka/
    Apicurio topic/partition/Avro roundtrip, Schema Registry alignment, and
    Entra/Docker auth denial. The service implementations are real (no fake
    service); their lifecycle, versions and test data are controlled by the
    test world. Pure config/helper halves stay in unit/behavior.
  - Marker `service` is registered in `pyproject.toml` with `--strict-markers`;
    default `pytest` excludes only external `live` tests (`-m "not live"`), so
    service-backed tests are included by default and skip cleanly when
    Compose/Docker services are down. Run them explicitly with
    `pytest tests/behavior/service -m service` (`make test-service`) when
    services are up. The UniForm gate writes under `data/lake/_gate` (isolated
    from domain lake paths) and recreates its probe table.
- **Live external (reserved, marker `live`):** opt-in checks against real
  third-party/production services we do not control; run with `pytest -m live`.
  Open-source services we run ourselves belong to service-backed behavior, not
  this category.

## Real temp Delta rule

Behavior and pipeline fixtures live under pytest temp directories as real Delta
tables (Parquet data + `_delta_log`), read/written through `DeltaStore`/Spark
Delta with a `lake_root` override (or a scoped `paths.LAKE_ROOT` in seam tests).

- `data/lake/` is never modified by tests; both shipping and finance
  pipeline behavior determinism tests assert zero production lake changes.
- `MemoryStore` remains only as the explicit `TableStore` seam adapter coverage
  where TC-20/TC-31 require it (`tests/behavior/seam/test_store.py`). No
  `MemoryStore` in behavior/behavior paths.
- `run_synthetic` takes an explicit `lake_root`; when it creates its own temp root it
  cleans it up. `run_verify` tests receive a `DeltaStore`/temp lake instead of
  reconstructing a `MemoryStore` from frames.

## Functional specs and test cases

Every functional spec under `docs/functional/domains/` and
`docs/functional/platform/` carries a `## Test cases` table. Each row is a
normative test case:

- a stable global ID (`TC-N`, never renumbered),
- the `AC-N` it defends,
- the edge case and expected outcome,
- the test(s) carrying `@pytest.mark.tc("TC-N", ...)` metadata.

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
- `tests/unit/test_traceability.py` reads that metadata to derive TC→test
  coverage. Every non-pending `TC-N` must be tagged on at least one test;
  pending `TC-N` IDs live in `_PENDING_TC` and must not be tagged. Thus tagged
  IDs are covered and pending IDs are the remaining uncovered cases needing a
  test. Explicitly partial-pending IDs also live in `_PARTIAL_PENDING_TC`
  (currently TC-74: its visual-gate review/fallback-decision portion is covered
  by #44 while its Grafana RT dashboard portion stays pending #46); they stay
  in `_PENDING_TC`, may carry partial-coverage metadata, and are not counted as
  fully covered.
- `tests/unit/test_traceability.py` also enforces AC→design, AC→test, AC→TC,
  unique TC IDs, and the `## Test cases` section. Canonical design docs are
  `docs/design/master/*.md` and `docs/design/domains/*.md`.
- `tests/unit/test_docs_references.py` checks test file/function references in
  functional specs, design docs, the explainer and top-level docs resolve to
  real test files and functions.
- Pending TC IDs are the remaining M4 semantic-layer cases (TC-74..TC-75) and
  finance semantic edge cases; remove each from `_PENDING_TC` as its test gains
  `@pytest.mark.tc(...)` metadata. TC-67..TC-73, TC-76..TC-80 are covered
  (TC-74 is partial-pending: #44 covers the visual-gate review/fallback decision
  while its Grafana RT dashboard portion is #46; TC-75 awaits #47). Serving-auth
  TC-65/AC-26 is covered; MinIO credential vending and Entra ID token
  propagation remain M5/user-tenant items (ADR 0008/0009).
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
  is one runner, so files under `tests/behavior/` and `tests/pipeline/` run in
  parallel (including service-backed behavior files).
- Local Linux parity: `Dockerfile.test` + `make test-container` runs the
  non-service suite in a plain Linux container on Docker Desktop (Python 3.11 +
  Java 17 + repo deps; no Docker daemon/socket/DinD). Service-backed tests run
  on the host against Docker Desktop service containers; on GitHub Actions the
  same tests run on the Linux host with Compose service containers (UC/Trino or
  Kafka/Apicurio).
