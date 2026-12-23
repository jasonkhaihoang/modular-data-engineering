# Finance (Trade Finance) Domain — Functional Spec

**Status:** draft · **Audience:** builder + reviewer

Business context: [Vesper Maritime & Trade Group](../../business/vesper-business-context.md).
Domain requirements for the trade-finance mart on the shared data mesh. Shared mechanics (ingestion, transformation, orchestration, serving, testing harness) live under [`../platform/`](../platform/) and are identical in practice to the shipping domain.

## 1. Goal

Build a small, modular **trade-finance** data mart covering applicants, letters of credit (LCs), and document presentations: testable transforms, SQL-first gold, and ODCS contracts on source and products. It is the second domain on the same platform practice as shipping.

## 2. Scope

**In:**
- Synthetic source generator for `applicants`, `letters_of_credit`, `presentations` with deliberate dirty data.
- Bronze/silver in Python transforms, gold in SQL, 3 gold products, 4 ODCS contracts (1 source + 3 gold), unit test per transform, one-command local run, domain Airflow DAG.
- Storage: raw Parquet landing → Delta Lake for bronze/silver/gold under the `finance` domain namespace.

**Out:** cross-domain joins (separate domain), streaming, BI dashboards, PII, production deploy.

## 3. Sources

```mermaid
flowchart LR
    GEN[Synthetic trade-finance generator<br/>applicants, letters_of_credit, presentations] --> RAW[(raw/ parquet)]
    RAW --> BRONZE[bronze Delta]
```

- **S1 · Synthetic trade-finance events (generated):** corporate applicants, letters of credit, and document presentations with **deliberate dirty data**: null keys, duplicate events, invalid currency, unknown document type, non-positive/null amounts, expiry before issue, bad timestamps.
- Generator is seeded (`--seed`) so dirty rows are reproducible for tests and demos.

## 4. Entities

```mermaid
erDiagram
    APPLICANT ||--o{ LETTER_OF_CREDIT : opens
    LETTER_OF_CREDIT ||--o{ PRESENTATION : receives
    APPLICANT {
        string applicant_id PK
        string applicant_name
        string country
        string credit_rating
    }
    LETTER_OF_CREDIT {
        string lc_id PK
        string applicant_id FK
        string currency
        double amount
        timestamp issue_date
        timestamp expiry_date
    }
    PRESENTATION {
        string presentation_id PK
        string lc_id FK
        string doc_type
        double amount
        timestamp presented_date
        string discrepancy_code
    }
```

## 5. Data products (gold)

| Product | Grain | Key metrics |
|---------|-------|-------------|
| `gold_lc_exposure` | applicant × currency | LC count, total issued, total drawn, utilization % |
| `gold_portfolio_summary` | month × currency | LC count, issued amount, drawn amount, utilization % |
| `gold_document_discrepancies_and_causes` | presentation (`presentation_id`) | `presentation_id`, `presented_date`, `doc_type`, `discrepancy_code`, `discrepancy_reason`; month × doc_type counts/rate and cause slices via Cube semantic views |
| `gold_document_late_presentation_ops_rt` (streaming, native Iceberg) | presentation (`presentation_id`) | focused B/L late-presentation ops queue (`lc_id`, `doc_type`, `amount`, `presented_date`, `discrepancy_code`, `discrepancy_reason`) from Delta CDF; reason updates mutate the row, rows leaving the filter are retracted |

### M4 product changes (aligned business decisions)

- `presentations` adds nullable `discrepancy_reason`: `LATE_PRESENTATION` allows
  `SELLER_PROCESS`, `CARRIER_DELAY`, `PORT_DELAY`, `UNKNOWN`;
  `AMOUNT_MISMATCH` and `MISSING_DOCUMENT` allow `SELLER_PROCESS` or `UNKNOWN`;
  `NONE` has null reason.
- Batch gold becomes presentation-grain
  `gold_document_discrepancies_and_causes` (all presentations, including `NONE`
  rows with null reason) with Cube semantic views `finance_document_discrepancies`
  (month × doc_type) and `finance_discrepancy_causes` (month × doc_type ×
  discrepancy_code × discrepancy_reason).
- RT ops product: native Iceberg `gold_document_late_presentation_ops_rt`
  replaces the retired `gold_document_discrepancies_rt` month × doc_type
  aggregate. It contains only
  `doc_type = BILL_OF_LADING` + `discrepancy_code = LATE_PRESENTATION`, keyed by
  `presentation_id`, preserving `discrepancy_reason` and the relevant
  presentation fields, and is exposed as Cube view
  `finance_document_late_presentation_ops_rt`. A reason update mutates the
  existing row; a presentation leaving the filter (document type or discrepancy
  code update) is retracted; no-change windows, checkpoint restart and replay
  are idempotent. Every row requires buyer waiver (no constant column stored);
  `shipping_line_responsible` is derived from `discrepancy_reason` in the
  semantic view. Batch vs RT grain/feature differences are documented as a
  deliberate M4 decision.
- Acceptance criteria and test cases are updated with the M4 implementation
  tickets.

## 6. Functional requirements

- **FR-11 Generate (finance):** seeded generator emits source rows for `applicants`, `letters_of_credit`, `presentations` + a dirty-data manifest (raw Parquet for batch dev; OLTP Postgres seed for CDC streaming).
- **FR-12 Silver clean (finance rules, dbt SQL models):** dedupe by PK, UTC-normalize timestamps, validate `credit_rating`, `currency ∈ {USD, EUR, GBP, CNY}`, `amount > 0`, `expiry_date ≥ issue_date`, `doc_type ∈ {INVOICE, BILL_OF_LADING, INSURANCE, PACKING_LIST}`, `discrepancy_code` known, and `discrepancy_reason` per code (`NONE` null; `LATE_PRESENTATION` allows `SELLER_PROCESS`, `CARRIER_DELAY`, `PORT_DELAY`, `UNKNOWN`; `AMOUNT_MISMATCH`/`MISSING_DOCUMENT` allow `SELLER_PROCESS`, `UNKNOWN`). Rejects go to `<entity>_quarantine` with a reason code.
- **FR-13 Gold (finance products, dbt SQL models):** three SQL products in finance's dbt project, materialized as Delta with dbt tests and product contract checks.

## 7. Acceptance

- **AC-18 Finance gold non-empty:** all 3 finance gold tables are non-empty after the finance pipeline run.
- **AC-19 Finance gold sane:** spot-checks hold — issued/drawn amounts ≥ 0, utilization % ∈ [0, 100], discrepancy rate % ∈ [0, 100].
- **AC-20 Domain isolation:** the finance pipeline writes only under its own domain namespace (`data/lake/finance/`; catalog `finance_dev` schema `bronze|silver|gold`), leaving shipping artefacts untouched; the two domains' tables coexist without name collisions.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-37 | FR-11, AC-1 | same seed twice vs next seed (finance generator) | raw frames equal for same seed; differ for seed+1 | `tests/unit/test_finance_generate.py::test_deterministic_same_seed`, `test_different_seeds_differ` |
| TC-38 | FR-11, AC-1 | finance dirty-data manifest + CLI artifacts | manifest counts injected faults (null_key, invalid_currency, bad_amount, bad_timestamp, expiry_before_issue, invalid_doc_type); Parquet + manifest written | `tests/unit/test_finance_generate.py::test_faults_injected`, `tests/behavior/shell/test_finance_generate.py::test_cli_writes_parquet_and_manifest` |
| TC-39 | FR-12, AC-2 | applicants: null key, invalid credit rating, duplicate PK | reason-coded quarantine (`null_key`, `invalid_rating`, `duplicate`); valid rows kept | `tests/behavior/dbt/test_finance_silver.py::test_clean_applicants_rejects_and_dedupes` |
| TC-40 | FR-12, AC-2 | letters of credit edge cases: null keys, invalid currency, bad amount, bad timestamp, expiry before issue, duplicate | reason-coded quarantine; valid rows kept | `tests/behavior/dbt/test_finance_silver.py::test_clean_lcs_rejects_all_faults` |
| TC-41 | FR-12, AC-2 | presentations edge cases: null keys, invalid doc type, invalid discrepancy code, bad amount, bad timestamp, duplicate | reason-coded quarantine; valid rows kept | `tests/behavior/dbt/test_finance_silver.py::test_clean_presentations_rejects_all_faults` |
| TC-42 | FR-12, AC-1 | finance silver/quarantine routing via the lake store | clean → finance silver Delta; rejects → quarantine Delta carrying `source_table` | `tests/behavior/dbt/test_finance_silver.py::test_clean_stage_routes_via_store` |
| TC-43 | FR-13, AC-18, AC-19 | finance gold products on tiny silver seed | non-empty; amounts ≥ 0; utilization % and discrepancy rate % ∈ [0, 100]; grains/metrics match | `tests/behavior/dbt/test_finance_gold.py::test_run_lc_exposure`, `test_run_portfolio_summary`, `test_run_document_discrepancies_and_causes` |
| TC-44 | FR-13, AC-1 | finance `run_product` shell contract (views/args) | product written to gold; args accepted | `tests/behavior/dbt/test_finance_gold.py::test_run_product_with_args` |
| TC-45 | FR-5, AC-3 | finance contracts: 4 ODCS YAMLs parse with required sections + unique IDs; product/source gates breach; YAML mutation drives gates | valid YAML; `ContractBreach`/`ValueError` on breach; mutation rejects without code change | `tests/contract/test_finance_contracts.py::test_contract_parses_with_required_sections`, `test_enforce_source_quarantines_bad_currency`, `test_assert_product_rejects_negative_amount`, `test_yaml_drives_gate_without_code_change` |
| TC-46 | FR-11, FR-12, FR-13, AC-4, AC-18 | finance pipeline end-to-end through shared stage code path | all 3 finance gold frames non-empty | `tests/pipeline/test_finance_pipeline.py::test_pipeline_end_to_end` |
| TC-47 | FH-4, AC-18, AC-19 | finance gold invariants in behavior | invariants hold; zero Delta files touched | `tests/pipeline/test_finance_pipeline.py::test_pipeline_gold_invariants`, `test_pipeline_deterministic` |
| TC-48 | FH-3, FH-4, FH-5, AC-16 | finance stage wiring + determinism | schemas line up; two runs with same seed equal frames | `tests/pipeline/test_finance_pipeline.py::test_pipeline_wiring_schemas_line_up`, `test_pipeline_deterministic` |
| TC-49 | FR-9, AC-10 | finance DAG topology + binding | five ordered tasks (generate → bronze → silver → gold → verify); tasks map to finance pipeline callables | `tests/unit/test_dag.py::test_finance_dag_defines_five_ordered_tasks`, `test_finance_dag_tasks_map_to_pipeline_callables` |
| TC-50 | FR-10, AC-12 | finance UC registration + three-part read | tables listed under `finance_dev.gold.*`; Spark reads `finance_dev.gold.uc_probe` | `tests/behavior/service/test_uc.py::test_uc_finance_registered`, `test_uc_finance_three_part_read` |
| TC-51 | FR-10, AC-13 | finance Trino query path | count parity for 3 finance gold products; bounds spot check | `tests/behavior/service/test_trino.py::test_trino_finance_count_matches_lake`, `test_trino_finance_spot_checks` |
| TC-52 | FR-10, AC-20 | two-domain isolation | finance artefacts live only under `finance_dev` / `data/lake/finance/`; shipping under `shipping_dev` / `data/lake/shipping/`; names don't collide | `tests/unit/test_domain_isolation.py::test_catalog_and_path_isolation` |
| TC-53 | FR-7, AC-11 | finance `run_verify` parity/quality check + empty-gold edge | reports row counts + sanity booleans; flags zero rows | `tests/behavior/shell/test_finance_verify.py::test_run_verify_all_ok`, `tests/behavior/shell/test_finance_verify.py::test_run_verify_flags_empty_gold` |
| TC-76 | FR-12, AC-2 | M4 `discrepancy_reason` edge cases: `NONE` with null accepted; `NONE` with non-null reason rejected; non-`NONE` missing/invalid reason rejected; `LATE_PRESENTATION` allows `CARRIER_DELAY`/`PORT_DELAY`; `AMOUNT_MISMATCH`/`MISSING_DOCUMENT` reject carrier/port delay and allow `SELLER_PROCESS`/`UNKNOWN` | valid rows kept with reason; invalid combinations quarantined `invalid_discrepancy_reason`; no invalid row reaches gold | `tests/behavior/dbt/test_finance_silver.py::test_clean_presentations_discrepancy_reason_rules`, `test_presentations_reason_schema_tests_pass`, `tests/unit/test_finance_generate.py::test_presentations_carry_discrepancy_reason`, `tests/contract/test_finance_contracts.py::test_presentations_source_gate_carries_and_validates_discrepancy_reason`, `tests/behavior/shell/test_finance_generate.py::test_bronze_ingest_carries_discrepancy_reason` |
| TC-77 | FR-13, AC-18, AC-19 | M4 `gold_document_discrepancies_and_causes` edge cases: all presentations retained including `NONE` with null reason; duplicate presentation deduped; UTC month boundary; all-discrepancy/all-`NONE` cohorts yield rates 0–100; unique presentation key; all three discrepancy codes present | one row per presentation; rates bounded; `NONE` rows have null reason and no cause slice | `tests/behavior/dbt/test_finance_gold.py::test_run_document_discrepancies_and_causes`, `test_discrepancy_fact_retains_every_presentation`, `test_discrepancy_fact_cohort_rates_bounded`, `tests/contract/test_finance_contracts.py::test_retired_document_discrepancy_contract_removed`, `test_document_discrepancy_fact_contract_and_gate` |
| TC-78 | FR-13, AC-18, AC-19, AC-27 | M4 semantic views `finance_document_discrepancies` and `finance_discrepancy_causes` edge cases: month × doc_type denominator includes `NONE`; all-`NONE` cohort has rate 0 and no cause rows; cause slices reconcile to overall discrepancy count/rate; `NONE` excluded from causes | totals reconcile; rates bounded; cause rows only for non-`NONE` codes and allowed reasons | `tests/contract/test_semantic_models.py::test_document_discrepancy_views_count_all_presentations_including_none`, `tests/contract/test_semantic_models.py::test_all_none_cohort_has_zero_rate_and_no_cause_rows`, `tests/contract/test_semantic_models.py::test_cause_slices_reconcile_with_overall_counts_and_rates`, `tests/contract/test_semantic_models.py::test_discrepancy_views_share_cohort_metric_definitions`, `tests/behavior/service/test_cube_semantic.py::test_finance_discrepancy_views_match_trino_and_reconcile` |
| TC-79 | FR-16, AC-23, AC-25 | M4 `gold_document_late_presentation_ops_rt` / `finance_document_late_presentation_ops_rt` edge cases: only `BILL_OF_LADING` + `LATE_PRESENTATION`; excludes other doc types/codes; reason values preserved; derived `shipping_line_responsible` true only for `CARRIER_DELAY`/`PORT_DELAY`; `requires_buyer_waiver` always true; reason update mutates row; presentation leaving filter does not remain stale; checkpoint restart/replay and no-change CDF window idempotent; old `gold_document_discrepancies_rt` absent | expected queue rows and derived flags; no stale/duplicate rows; only `*_rt` written | `tests/unit/test_streaming_rt.py::test_finance_ops_rt_config_and_schema`, `tests/unit/test_streaming_rt.py::test_rt_sink_retraction_sql_aligned`, `tests/unit/test_rt_sql.py::test_finance_ops_rt_sql_filters_only_bl_late_presentation`, `tests/unit/test_rt_sql.py::test_finance_ops_rt_sql_retracts_only_changed_non_qualifying`, `tests/behavior/streaming/test_streaming_rt.py::test_finance_ops_queue_filter_and_reason_preserved`, `tests/behavior/streaming/test_streaming_rt.py::test_finance_ops_queue_reason_update_mutates_row`, `tests/behavior/streaming/test_streaming_rt.py::test_finance_ops_queue_retraction_removes_rows_leaving_filter`, `tests/behavior/streaming/test_streaming_rt.py::test_finance_ops_queue_no_change_window_leaves_sink_unchanged`, `tests/behavior/streaming/test_streaming_rt_job.py::test_stream_rt_job_finance_checkpoint_restart_and_replay`, `tests/pipeline/test_streaming_pipeline.py::test_rt_examples` |
| TC-81 | FR-12, AC-2 | finance SCD2 applicant history edge: changed attribute closes prior version and inserts new current; unchanged rerun adds no version | one closed + one current row for changed applicant; rerun stable | `tests/behavior/dbt/test_finance_silver.py::test_scd2_applicants_history` |
