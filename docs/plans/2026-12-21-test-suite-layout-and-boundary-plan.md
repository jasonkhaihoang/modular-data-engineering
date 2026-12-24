# Test-suite layout, real-Delta behavior tests, and ownership boundary

**Date:** 2026-12-21
**Status:** proposed implementation plan
**Scope:** test-suite layout and documentation. Splitting production ingestion and transformation jobs is a separate implementation slice.

## Goal

Restructure tests by altitude so each test answers one question in our own scope: pure logic in unit tests, one job at a time in behavior tests against real temporary Delta tables, composed wiring in pipeline tests, service-backed internal-service behavior tests, and reserved external live tests. This plan aligns the test and document structure with the split ingestion/transformation job model.

## Target layout

```text
tests/
├── contract/                  # ODCS YAML + Avro contract checks
├── unit/                      # pure Python/SQL logic and static checks (fast, no Delta I/O)
├── behavior/
│   ├── seam/                  # TableStore + Delta/Spark seam contracts
│   ├── shell/                 # one Python job: bronze, watermark, verify, streaming ingest
│   ├── streaming/             # real stream_rt job behavior on temp Delta CDF + sink
│   └── dbt/                   # one dbt pipeline against temp Delta + Thrift Server
│       ├── test_shipping_silver.py
│       ├── test_shipping_gold.py
│       ├── test_finance_silver.py
│       ├── test_finance_gold.py
│       └── test_delta_cdf_merge.py
├── pipeline/                  # composed multi-job e2e, real temp Delta
└── live/                      # opt-in UC/Trino/Kafka/Entra/Docker checks
```

Flat dbt test filenames avoid pytest module-name collisions across domain subdirectories.

## Decisions

1. **Real Delta in behavior and pipeline tests.** Behavior/pipeline fixtures live under pytest temp directories as real Delta tables (Parquet data + `_delta_log`), read/written through `DeltaStore`/Spark Delta. No `MemoryStore` in behavior or behavior paths; `data/lake/` remains untouched. `MemoryStore` stays only as an explicit `TableStore` seam adapter test where TC-20/TC-31 require it, unless the adapter is removed and those TCs/docs are updated.
2. **Ownership boundary.** Test our Python logic, shells, dbt model SQL, macros, custom materializations, contracts, configuration, and table/control/checkpoint semantics. Do not test dbt Core CLI parsing/output, dbt-spark adapter internals, or Spark/Delta/UC/Trino/Kafka internals beyond what our contract/ADR/TC requires. Live checks of our configuration and observable outcomes (UC metadata/three-part read, Trino read-only/no static keys/freshness, Kafka topic shape/Avro roundtrip, auth denial) are allowed as opt-in `live` tests.
3. **Split `test_dbt_batch.py`.** Move shipping cases into `test_shipping_silver.py` and `test_shipping_gold.py`; move finance cases into `test_finance_silver.py` and `test_finance_gold.py`; keep shared CDF-window/rerun/full-refresh/SCD2 materialization cases in `test_delta_cdf_merge.py`.
4. **Separate job boundaries.** Ingestion shell tests stop at bronze; streaming bronze ingestion and RT transformation job tests are separate; standard silver/gold dbt tests run per domain/pipeline; `tests/pipeline/` covers composed wiring only.
5. **Test logic at unit altitude.** Add pure Python logic tests and SQL/model logic tests (dbt unit tests or temp-view SQL tests where practical). Behavior tests keep real Delta/dbt wiring, materialization, and end-to-end semantics.
6. **Service-backed behavior tests are included by default; external live tests are reserved.** Register `service` and `live` markers with `--strict-markers` in `pyproject.toml`; default `pytest` excludes only `live` (`-m "not live"`), so service-backed tests are selected by default and skip when services are down. Run them explicitly with `pytest tests/behavior/service -m service` when services are up; reserve `live` for real external/production services. Split mixed files per test: pure config/helper assertions stay in unit/behavior; service calls move to `tests/behavior/service/`.

## Implementation steps

### 1. Reorganize tests by altitude

- **`tests/unit/` — pure/static only:** retain/relocate `test_auth.py`, `test_dag.py`, `test_traceability.py`, `test_domain_isolation.py`, pure topic/connector config, trigger bounds, catalog config checks, and new pure Python/SQL logic tests.
- **`tests/behavior/seam/`:** move `test_store.py` and `test_io.py` Delta roundtrip/parameterized SQL (TC-15/TC-16). Remove the environment-only `test_spark_session` version assertion or move it to live/environment smoke.
- **`tests/behavior/shell/`:** move `test_bronze.py`, `test_watermark_ingest.py`, `test_verify.py`, `test_finance_verify.py`, `test_streaming_ingest.py`; convert `MemoryStore` use to temp `DeltaStore`. Split generator tests: pure generation/faults in `tests/unit/`, CLI/Parquet artifact behavior in `tests/behavior/shell/`.
- **`tests/behavior/dbt/`:** split `tests/unit/test_dbt_batch.py` and move `test_finance_silver.py`/`test_finance_gold.py`:
  - `test_shipping_silver.py`: silver vessels/voyages/container_events quarantine, routing, silver model SQL;
  - `test_shipping_gold.py`: port_performance, voyage_economics, container_journeys, gold model SQL, schema/singular test mutation checks;
  - `test_finance_silver.py`, `test_finance_gold.py`;
  - `test_delta_cdf_merge.py`: CDF-window-only, rerun idempotency, full refresh, no-op rerun, SCD2 snapshot.
  - Move module-scoped fixtures (`base_lake`, `incremental_state`, finance history fixture) into `tests/behavior/dbt/conftest.py` or shared fixture module so splitting files does not multiply dbt runs. Keep root `tests/conftest.py` for `spark` and shared session fixtures.
- **`tests/behavior/streaming/test_streaming_rt_job.py`:** seed real temp Delta CDF fixtures for all required snapshots (shipping `silver_container_events` + `silver_voyages`; finance `silver_presentations`), start `stream_rt(spark, product, store=..., sink=DeltaRtSink(tmp_path), checkpoint_dir=..., available_now=True)`, await termination, append a new CDF version and restart from the same checkpoint, and assert snapshot-view resolution, merged rows/natural-key count, and idempotent replay. No Kafka/UC/Iceberg required.
- **`tests/pipeline/`:** keep composed multi-job e2e on real temp Delta; ensure both shipping and finance determinism tests assert zero new files under `data/lake/`.
- **`tests/behavior/service/`:** move service-backed checks per test function: UC registration/three-part read, Trino reads/bounds/read-only/no static keys, UniForm freshness and V3 gate, Kafka/Apicurio roundtrip, Entra/Docker auth checks. Keep pure halves in unit/behavior; move the Avro registry service check from `tests/contract/` here as well. Note the UniForm gate writes under `data/lake/_gate` and cleans/leaves as appropriate.

### 2. Make `run_synthetic` use real temp Delta

Add an explicit `lake_root` override to `DeltaStore` (or a scoped `paths.LAKE_ROOT` context that restores state), pass it into `run_synthetic`, and use the same temp root for raw Parquet, bronze Delta writes, and `batch.run_dbt(... lake_root=...)` for silver/gold. Return the temp lake path/store alongside frames or update `run_verify` tests to receive a `DeltaStore` instead of reconstructing `MemoryStore` from returned frames. Ensure cleanup on exit and verify `data/lake/` is unchanged. Account for dbt `_prepared_lakes`/`_active_lake` resets when switching lake roots.

### 3. Add logic unit tests

Add focused tests for Python pure functions (validators, generators, contract gates, SQL/transform helpers) and SQL/model logic where practical. Keep them free of Delta I/O and external services. Do not duplicate engine internals.

### 4. Update docs, paths, and config

- Update durable doctrine and specs: `docs/design/standard/testing.md` (new layout, real-temp-Delta rule, boundary rule, altitude reconciliation), `docs/functional/platform/behavior-harness/README.md`, `docs/functional/platform/transformation/README.md`, `docs/functional/platform/serving/README.md`, `docs/functional/platform/ingestion/README.md`, `docs/functional/platform/streaming/README.md`, `docs/design/master/architecture.md` §9 (and testing references), `docs/design/standard/cicd.md`, `docs/roadmap/roadmap.md`, `AGENTS.md`, `CONTEXT.md`, `CODING_STANDARDS.md`.
- Update every `TC-*` test path in functional specs and prose to the new files; add a lightweight docs check only if we can verify file/function references (fix existing stale serving TC path if encountered).
- Update `docs/REPO_MAP.md` test layout/commands and `Makefile` (`test`, `test-streaming`, optional live target); update the uncommitted standalone explainer's verification-harness wording and keep it unlinked from `REPO_MAP.md`.
- Account for working-tree state: `docs/explainers/...` and `tests/unit/test_serving_auth.py` are uncommitted. Commit/land or explicitly handle them before moving; decide whether `AC-26`/`TC-65` remain pending or move to tests that clear them.

## Verification

- `pytest tests/unit tests/contract -q` — fast logic/static/contract suite passes within budget.
- `pytest tests/behavior/seam tests/behavior/shell tests/behavior/dbt tests/behavior/streaming -q` — real temp Delta behavior passes; new `stream_rt` test fails if the batch-session snapshot bug returns.
- `pytest tests/pipeline -q` — composed e2e passes against temp Delta; assert zero production `data/lake` changes for both domains.
- `pytest tests/behavior/service -m service -q` — service-backed checks pass with Compose/Docker services up; default `pytest` includes them and skips when services are down.
- Full default `pytest -q` — no live skips mixed into unit counts; traceability passes after test citations move.
- `make run-shipping` / `make run-finance` smoke still green; re-measure AC-9 after moving Delta-heavy tests out of `tests/unit`.
