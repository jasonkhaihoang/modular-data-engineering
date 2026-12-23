# Platform — Transformation Spec

**Status:** draft · shared across domains

## 1. Goal

Batch and streaming transforms with ODCS gates: dbt SQL models own batch silver/gold, pure PySpark micro-batch functions own ingestion/streaming. Domain rules live in domain specs; this spec owns the shared mechanics.

## 2. Requirements

- **FR-4 Batch transforms (dbt):** one dbt project per domain (`dbt/<domain>/`, e.g. `dbt/shipping/`; `dbt-spark` against a Spark Thrift Server with Delta extensions); dbt owns **silver and gold** batch SQL models. Every scheduled incremental model reads only the upstream Delta CDF change window (`table_changes`), transforms it, runs dbt data tests, routes rejects to quarantine models, and MERGEs into the destination on natural keys; full refresh is an explicit maintenance operation. A control table (`control.dbt_model_versions`) records the last processed Delta version per model/upstream. Standard **gold** tables are written as Delta with **UniForm** metadata (`IcebergCompatV2` + `universalFormat.enabledFormats=iceberg`, column mapping) on the local external-Delta path; the catalog-managed no-HMS path is validated with `IcebergCompatV3` (see [ADR 0008](../../adr/0008-spark4-delta4-uc08-upgrade.md)). Silver/bronze remain plain Delta (CDF enabled).
- **FR-5 Contracts:** ODCS v3.2.0 YAMLs packaged with each domain (source + gold products). CI validates each against the official ODCS JSON schema and checks CDC source contracts align with Avro registry schemas; runtime gates enforce source contracts at ingestion and product contracts at gold; lakehouse business rules are asserted by dbt data tests and unit tests at silver/gold.
- **FR-6 Tests:** every transform gets ≥1 automated test — dbt data/unit tests for batch models, pure logic unit tests and real-temp-Delta behavior tests for ingestion/streaming/shells, plus contract tests; quarantine/reject paths asserted, not just happy paths.
- **FR-8 I/O seams:** ingestion/streaming cores are pure `DataFrame → DataFrame`; batch SQL models are dbt models; no transform reads files, env vars or singletons — I/O lives only in `io/`/ingestion shells and dbt/Spark materialization.

## 3. Non-functional

Local-first: `pip install pyspark` + Java 17, Delta OSS, pytest. Unit + contract suite < 5 min on a laptop; behavior/behaviour suite may run longer (both run locally now, wired into CI/CD later). Deterministic seeds. No credentials needed (CPPI CSV vendored under `data/reference/`).

## 4. Acceptance

- **AC-1 Unit + dbt tests green:** `pytest tests/unit` and `dbt test` pass; every transform (ingestion, silver, gold, streaming micro-batch) has ≥1 test on tiny fixtures.
- **AC-2 Reject paths asserted:** quarantine/reject assertions (reason codes, counts) present for each transform (ingestion shells, dbt quarantine models, streaming) — not happy-paths only.
- **AC-3 Contracts valid:** contract tests pass — every domain's ODCS YAMLs parse and validate against the official ODCS v3.2.0 JSON schema; source contracts align with Avro schemas.
- **AC-8 I/O discipline:** ingestion/streaming Python cores take DataFrames and never import `io`/read files, env or singletons; batch model I/O only through dbt/Spark/Delta.
- **AC-9 Suite budget:** unit + contract suite runs < 5 min on a laptop; deterministic under fixed seeds; the behavior/behaviour suite may run longer (local now, CI/CD later).

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-14 | FR-4, AC-1 | dbt silver/gold models: SQL executes on tiny Delta fixtures, materialized as Delta, dbt tests pass | model rows match expectations; dbt tests pass | `tests/behavior/dbt/test_shipping_silver.py::test_silver_models_sql`, `tests/behavior/dbt/test_shipping_gold.py::test_gold_models_sql`, `tests/behavior/dbt/test_finance_silver.py::test_finance_dbt_schema_tests_pass`, `tests/behavior/dbt/test_finance_gold.py::test_run_lc_exposure` |
| TC-15 | FR-8, AC-8 | parameterized SQL (`:arg`) binding | threshold filter returns expected rows | `tests/behavior/seam/test_io.py::test_parameterized_sql` |
| TC-16 | FR-8, AC-8 | Delta writer/reader roundtrip primitive | rows match after roundtrip | `tests/behavior/seam/test_io.py::test_delta_roundtrip` |
| TC-17 | FR-5, AC-3 | shipping's 5 ODCS contracts: apiVersion, required sections, unique IDs | 5 contracts pass; IDs unique | `tests/contract/test_contracts.py::test_contract_parses_with_required_sections`, `test_contract_ids_unique` |
| TC-18 | FR-5, AC-3 | product gate: valid passes; missing column, negative TEU, unknown contract raise; YAML mutation rejects without code change | `ContractBreach` / `ValueError` raised | `tests/contract/test_contracts.py::test_assert_product_ok_and_missing_column`, `test_assert_product_rejects_negative_teu`, `test_assert_product_unknown_contract`, `test_yaml_drives_product_gate_without_code_change` |
| TC-19 | FR-6, AC-1, AC-2 | reject paths asserted for every transform (reason codes + counts), not happy-path only | ingestion/streaming suites + dbt quarantine tests assert reject reasons | `tests/behavior/shell/test_bronze.py`, `tests/behavior/dbt/test_shipping_silver.py::test_quarantine_models`, `tests/behavior/shell/test_streaming_ingest.py` |
| TC-20 | FR-8, AC-8 | TableStore seam adapters: memory roundtrip, namespace isolation, append/overwrite, merge upsert, duplicate-key rejection; delta roundtrip/merge upsert | adapter behaviour matches contract | `tests/behavior/seam/test_store.py` |
| TC-54 | FR-4, AC-1 | dbt incremental silver/gold model reads only the upstream Delta CDF version window; rerun is idempotent; full refresh rebuilds; additive model-schema changes rebuild from the full upstream snapshot | changed rows processed; no duplicate rows on rerun; full refresh matches; missing columns are rebuilt with current model schema/rows | `tests/behavior/dbt/test_delta_cdf_merge.py::test_incremental_cdf_window`, `test_rerun_idempotent`, `test_full_refresh`, `test_schema_change_rebuilds_destination` |
| TC-55 | FR-4, FR-6, AC-2 | dbt quarantine/reject models route bad rows with reason codes; dbt schema tests fail on breach | quarantine rows carry reason codes; dbt tests pass/fail appropriately | `tests/behavior/dbt/test_shipping_silver.py::test_quarantine_models`, `tests/behavior/dbt/test_shipping_gold.py::test_dbt_schema_tests_pass`, `test_dbt_schema_tests_fail_on_mutation` |
