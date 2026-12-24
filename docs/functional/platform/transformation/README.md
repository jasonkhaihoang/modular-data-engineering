# Platform — Transformation Spec

**Status:** draft · shared across domains

## 1. Goal

Batch and streaming transforms with ODCS gates: dbt SQL models own batch silver/gold, pure PySpark micro-batch functions own ingestion/streaming. Domain rules live in domain specs; this spec owns the shared mechanics.

## 2. Requirements

- **FR-4 Batch transforms (dbt):** one dbt project per domain (`dbt/<domain>/`, e.g. `dbt/shipping/`; `dbt-spark` against a Spark Thrift Server with Delta extensions); dbt owns **silver and gold** batch SQL models. Every scheduled incremental model reads only the upstream Delta CDF change window (`table_changes`), transforms it, runs dbt data tests, routes rejects to quarantine models, and MERGEs into the destination on natural keys; full refresh is an explicit maintenance operation. A control table (`control.dbt_model_versions`) records the last processed Delta version per model/upstream. Standard **gold** tables are written as Delta with **UniForm** metadata (`IcebergCompatV2` + `universalFormat.enabledFormats=iceberg`, column mapping) on the local external-Delta path; the catalog-managed no-HMS path is validated with `IcebergCompatV3` (see [ADR 0008](../../../adr/0008-spark4-delta4-uc08-upgrade.md)). Silver/bronze remain plain Delta (CDF enabled).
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
