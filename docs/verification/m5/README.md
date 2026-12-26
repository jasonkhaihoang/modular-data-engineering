# M5 governance, serving, orchestration and operations — verification evidence

Scope: tickets #67/#68 and M5 ACs AC-12, AC-26, AC-31, AC-32, AC-33 (plus AC-1/AC-10 bronze/DAG boundaries).
Local evidence is recorded below; service/live items that require Docker/Unity Catalog/Trino/MinIO or a user-supplied Entra tenant are explicitly **pending**, never marked passed.

## Passed locally

- `make static-check` (static_check.py + ruff): passed.
- `.venv/bin/python -m pytest tests/unit tests/contract -q`: **248 passed**.
  - Includes TC-82 bronze ownership/dbt reset safety, TC-22/23/49 batch DAG topology/bindings, TC-83 streaming services/health, TC-84 shared domain rules, TC-85 minimal ops/secret hygiene, TC-86 U2M role matrix/config, traceability/docs-reference/test-map checks.
- Batch/RT parity (TC-84): `tests/pipeline/test_batch_rt_parity.py` shipping and finance parity tests passed on real temp Delta; shared rules equality + mutation tests passed.
- Shipping dbt V2 temp-Delta materialization regression: `tests/behavior/dbt/test_shipping_gold.py::test_dbt_schema_tests_fail_on_mutation` passed after catalog-managed/V2 split changes.
- Bronze shell behavior: `tests/behavior/shell/test_bronze.py` 4 passed.

## Passed in CI

- CI run `51936779732` on commit `f66f3c8` — **all 31 checks passed**:
  - `unit-contract`, `static-check`, all dbt behavior matrices, streaming behavior, pipeline parity, and Compose-backed UC/Trino/Cube/Superset/Grafana service matrices.
  - Proves catalog-managed V3 demo seeding (shipping/finance), UC/Trino serving, streaming RT reading UC-managed silver, semantic dashboards, and service-backed ticket gates.

## Pending (prerequisites absent in this environment)

- **Docker unavailable**: service-backed UC/Trino catalog-managed UniForm V3 gate, Trino-via-UC-Iceberg-REST test, and Compose streaming-service smoke are pending.
- **Entra tenant not supplied**: live U2M BI → Cube → Trino JWT → UC authorization/denial gate is pending; unit role-matrix/config/secret-hygiene tests cover the local contract.
- **MinIO/UC credential vending**: pending until MinIO stack/credentials are configured.
- **Full behavior/pipeline suite**: the combined long-running dbt/behavior bundle exceeded the local 10-minute command window; units/contracts/static and targeted behavior/parity tests above are the observed local evidence.

No skipped or unrun live service test is counted as passed.
