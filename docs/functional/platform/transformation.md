# Platform — Transformation Spec

**Status:** draft · shared across domains

## 1. Goal

Pure transform cores behind thin shells: silver cleaning, SQL-first gold products, ODCS gates, and I/O confined to the seam. Domain rules live in domain specs; this spec owns the shared mechanics.

## 2. Requirements

- **FR-4 Gold (Spark SQL):** each product is a SQL string in `gold/queries/*.sql`, executed via a thin Python wrapper (`run_product`) so the SQL itself is under test.
- **FR-5 Contracts:** 5 ODCS v3.2.0 YAMLs in `contracts/` — 2 source (`source_cppi`, `source_container_events`) + 3 gold products. CI validates each against the official ODCS JSON schema; runtime gates enforce them at ingestion and product write.
- **FR-6 Tests:** every transform gets ≥1 unit test on a tiny local-Spark DataFrame; quarantine/reject paths asserted, not just happy paths.
- **FR-8 I/O seams:** transforms are pure `DataFrame → DataFrame` (or `dict[str, DataFrame] → DataFrame` for gold). No transform reads files, env vars, or singletons — I/O lives only in `io/` and `pipeline.py`.

## 3. Non-functional

Local-first: `pip install pyspark` + Java 17, Delta OSS, pytest. Full suite < 5 min on a laptop. Deterministic seeds. No credentials needed (CPPI CSV vendored under `data/reference/`).

## 4. Acceptance

- **AC-1 Unit tests green:** `pytest tests/unit` passes; every transform (bronze ingest, silver clean, gold product) has ≥1 test on a tiny local-Spark DataFrame.
- **AC-2 Reject paths asserted:** quarantine/reject assertions (reason codes, counts) present for each transform — not happy-paths only.
- **AC-3 Contracts valid:** `pytest tests/contract` passes — all 5 ODCS YAMLs parse and validate against the official ODCS v3.2.0 JSON schema.
- **AC-8 I/O discipline:** no transform reads files, env vars, or singletons (I/O only in `io/` and `pipeline.py`).
- **AC-9 Suite budget:** full suite runs < 5 min on a laptop; deterministic under fixed seeds.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-14 | FR-4, AC-1 | `run_product` shell contract: views → SQL file → product contract → gold write; args accepted | product rows written to gold; args kwarg accepted | `tests/unit/test_gold.py::test_run_product_with_args`, `test_run_port_performance` |
| TC-15 | FR-8, AC-8 | parameterized SQL (`:arg`) binding | threshold filter returns expected rows | `tests/unit/test_io.py::test_parameterized_sql` |
| TC-16 | FR-8, AC-8 | Delta writer/reader roundtrip primitive | rows match after roundtrip | `tests/unit/test_io.py::test_delta_roundtrip` |
| TC-17 | FR-5, AC-3 | all 5 ODCS contracts: apiVersion, required sections, unique IDs | 5 contracts pass; IDs unique | `tests/contract/test_contracts.py::test_contract_parses_with_required_sections`, `test_contract_ids_unique` |
| TC-18 | FR-5, AC-3 | product gate: valid passes; missing column, negative TEU, unknown contract raise; YAML mutation rejects without code change | `ContractBreach` / `ValueError` raised | `tests/contract/test_contracts.py::test_assert_product_ok_and_missing_column`, `test_assert_product_rejects_negative_teu`, `test_assert_product_unknown_contract`, `test_yaml_drives_product_gate_without_code_change` |
| TC-19 | FR-6, AC-1, AC-2 | reject paths asserted for every transform (reason codes + counts), not happy-path only | bronze/silver/gold suites assert quarantine reasons | `tests/unit/test_bronze.py`, `tests/unit/test_silver.py`, `tests/unit/test_gold.py` |
| TC-20 | FR-8, AC-8 | TableStore seam adapters: memory roundtrip, namespace isolation, append/overwrite, merge upsert, duplicate-key rejection; delta roundtrip/merge upsert | adapter behaviour matches contract | `tests/unit/test_store.py` |
