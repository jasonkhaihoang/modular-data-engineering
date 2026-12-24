# Shipping Domain — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; add non-test verification
mechanisms (smoke commands, snapshots, mutation proofs, service/artifact
checks) alongside them when applicable.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-1 | FR-1, AC-9 | same seed twice vs next seed | raw frames equal for same seed; differ for seed+1 | `tests/unit/test_generate.py::test_deterministic_same_seed`, `test_different_seeds_differ` |
| TC-2 | FR-1, AC-1 | dirty-data manifest + CLI artifacts | manifest counts every injected fault (null_key, invalid_locode, TEU ≤ 0, bad timestamp); Parquet + manifest written | `tests/unit/test_generate.py::test_faults_injected`, `tests/behavior/shell/test_generate.py::test_cli_writes_parquet_and_manifest` |
| TC-3 | FR-3, AC-2 | vessels edge cases: duplicate PK, null key, null/zero/negative TEU | duplicate collapsed; null key/bad TEU rows quarantined with reason codes; valid rows kept | `tests/behavior/dbt/test_shipping_silver.py::test_silver_vessels_quarantine` |
| TC-4 | FR-3, AC-2 | voyages edge cases: unknown LOCODE, arrival before departure, null keys, duplicate | each reject quarantined as `invalid_locode` / `arr_before_dep` / `null_key` / `duplicate`; valid rows kept | `tests/behavior/dbt/test_shipping_silver.py::test_silver_voyages_quarantine` |
| TC-5 | FR-3, AC-2 | dirty container events: duplicate, invalid LOCODE, bad TEU, null keys (event_id/voyage_id), bad timestamp | each row quarantined with its reason code and expected counts | `tests/behavior/dbt/test_shipping_silver.py::test_silver_container_events_quarantine` |
| TC-6 | FR-4, AC-5, AC-6 | gold products edge fixtures: duplicate events collapsed; on-time vs late/early arrival; transshipment count; dwell non-negative; utilization/lane bounds; dbt schema test fails on mutated key | product rows match fixture expectations; invariants hold; dbt tests pass/fail as specified | `tests/behavior/dbt/test_shipping_gold.py::test_gold_port_performance`, `tests/behavior/dbt/test_shipping_gold.py::test_gold_voyage_economics`, `tests/behavior/dbt/test_shipping_gold.py::test_gold_container_journeys`, `tests/behavior/dbt/test_shipping_gold.py::test_dbt_schema_tests_pass`, `tests/behavior/dbt/test_shipping_gold.py::test_dbt_schema_tests_fail_on_mutation` |
| TC-7 | FR-3, AC-1 | dbt silver/quarantine routing via the lake store | clean rows → silver Delta; rejects → quarantine Delta carrying `source_table` | `tests/behavior/dbt/test_shipping_silver.py::test_dbt_silver_routing_via_store` |
| TC-80 | FR-16, AC-23, AC-25 | `gold_port_performance_rt` RT edge cases: CDF window recomputes only affected voyage/port-month keys; late-arriving event updates existing row; duplicate events do not double count; no-change CDF window leaves sink unchanged; checkpoint restart/replay is idempotent; only `*_rt` sink written; bounds hold | expected RT counts/metrics; no duplicate keys; standard silver/gold untouched | `tests/behavior/streaming/test_streaming_rt.py::test_cdf_micro_batch_transform`, `tests/behavior/streaming/test_streaming_rt.py::test_standard_silver_and_gold_untouched`, `tests/behavior/streaming/test_streaming_rt_job.py::test_stream_rt_job_shipping_checkpoint_restart_and_replay`, `tests/pipeline/test_streaming_pipeline.py::test_rt_examples`; duplicate/no-change edge tests TBD (M4 implementation) |
