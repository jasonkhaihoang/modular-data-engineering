# Platform — Orchestration Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-21 | FR-7, AC-4, AC-5 | full pipeline run through shared stage code path (shipping) | all 3 gold frames non-empty | `tests/pipeline/test_shipping_pipeline.py::test_pipeline_end_to_end` |
| TC-22 | FR-9, AC-10 | shipping batch DAG topology | `shipping_batch_ingest` has batch-ingest only; `shipping_batch_transform` has ordered silver → gold → verify; neither has seed/CDC-bronze/streaming-health tasks | `tests/unit/test_dag.py::test_shipping_batch_dags_topology` |
| TC-23 | FR-9, AC-10 | shipping batch DAG callable binding | ingest binds `run_batch_ingest`; transform binds `run_silver`, `run_gold`, `run_verify`; no `seed_store` | `tests/unit/test_dag.py::test_shipping_batch_dags_bind_pipeline_callables` |
| TC-24 | FR-7, AC-11 | `run_verify` shared parity/quality check (shipping) | reports row counts + sanity booleans; all ok | `tests/behavior/shell/test_verify.py::test_run_verify_all_ok` |
| TC-25 | FR-7, AC-11 | empty-gold edge (shipping) | `run_verify` flags zero gold rows | `tests/behavior/shell/test_verify.py::test_run_verify_flags_empty_gold` |
| TC-82 | FR-2, AC-1 | bronze single-writer boundaries and dbt reset safety | batch ingest rejects CDC-owned bronze entities; dbt `prepare_tables` excludes bronze; catalog reset only allowed for temp/demo lakes | `tests/unit/test_bronze_ownership.py::test_shipping_batch_ingest_rejects_cdc_owned_entities`, `test_finance_batch_preflight_rejects_cdc_owned_entities`, `test_dbt_prepare_tables_excludes_bronze`, `test_catalog_reset_only_for_temp_lakes` |
| TC-85 | FR-9, AC-32 | M5 minimal operations baseline | streaming health topology + restart/status targets exist; `.env.example` has names only; operations runbook documents retention/vacuum, restart, single replica and pending live gates | `tests/unit/test_m5_ops.py::test_secret_hygiene_env_example`, `test_ops_runbook_and_restart_targets`, `test_streaming_health_surface_configured` |
| TC-96 | FR-9, AC-10, AC-11, AC-34 | Airflow DAGs and runtime use the configured Silo lake root and UC serving path | DAG sources read `paths.lake_root_from_env()` and `UNITY_CATALOG_URL` with no `data/lake`; Compose Airflow services use the shared Silo env anchor, `extra_hosts` and UC/Thrift wiring; service-backed Airflow runtime resolves Silo, writes/reads Silo and imports the DAG with the configured catalog | `tests/unit/test_silo_services.py::test_airflow_dags_use_silo_lake_and_uc_path`, `test_airflow_compose_uses_silo_env_and_no_local_lake`, `test_thrift_endpoint_is_selected_per_domain`, `test_dbt_refuses_thrift_server_bound_to_another_catalog`, `tests/behavior/service/test_airflow_silo.py::test_airflow_runtime_uses_silo_and_uc` |
| TC-98 | FR-9, FR-17, AC-10, AC-24 | `shipping_batch_ingest` DAG task runs in the Airflow container on a throwaway Silo prefix and catalog | valid rows from landed `cppi` Parquet reach `bronze_cppi`; a bad `updated_at` is quarantined; `bronze.cppi` is registered in UC | `tests/behavior/service/test_airflow_silo.py::test_ingest_dag_lands_reference_in_bronze` |

## Non-test verification

- **Manual smoke — live Airflow DAG run:** [`docs/runbooks/orchestration-airflow-smoke.md`](../../../../runbooks/orchestration-airflow-smoke.md) covers bringing up the local Compose Airflow stack (`postgres`, `airflow-scheduler`, `airflow-webserver`, plus `spark-thriftserver`) on the Silo lake root and triggering the `shipping_batch_ingest` / `shipping_batch_transform` and finance DAGs to confirm ingest → silver → gold → verify succeed against Silo/UC. The service-backed Airflow test checks the runtime env/Silo/UC wiring and skips cleanly when Airflow is down; live DAG execution remains a runbook/manual check.
