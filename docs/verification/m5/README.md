# M5 governance, serving, orchestration and operations — verification evidence

Scope: tickets #67/#68 and M5 ACs AC-12, AC-26, AC-31, AC-32, AC-33 (plus AC-1/AC-10 bronze/DAG boundaries).
Local and CI evidence is recorded below; skipped or unrun checks are never marked passed.

## Passed locally

- `make static-check` (static_check.py + ruff): passed.
- `.venv/bin/python -m pytest tests/unit tests/contract -q`: **248 passed**.
  - Includes TC-82 bronze ownership/dbt reset safety, TC-22/23/49 batch DAG topology/bindings, TC-83 streaming services/health, TC-84 shared domain rules, TC-85 minimal ops/secret hygiene, TC-86 U2M role matrix/config, traceability/docs-reference/test-map checks.
- Batch/RT parity (TC-84): `tests/pipeline/test_batch_rt_parity.py` shipping and finance parity tests passed on real temp Delta; shared rules equality + mutation tests passed.
- Shipping dbt V2 temp-Delta materialization regression: `tests/behavior/dbt/test_shipping_gold.py::test_dbt_schema_tests_fail_on_mutation` passed after catalog-managed/V2 split changes.
- Bronze shell behavior: `tests/behavior/shell/test_bronze.py` 4 passed.
- **Service-backed governance gate (TC-86/AC-26/AC-33):** `GOVERNANCE_SERVICE=1 .venv/bin/python -m pytest tests/behavior/service/test_governance_service.py -q -m service` — **5 passed** against the local Compose stack (`docker-compose.governance.yml`): OIDC user token exchange and UC grant/denial on gold/clean-silver vs bronze/quarantine/other-domain, Trino JWT principal and unauthenticated rejection, Cube U2M SQL auth passing two distinct user tokens through to Trino `current_user`, Superset/Grafana OIDC login redirects, and UC `s3_compatible_access_key` credential vending to the local pinned Silo MinIO-compatible store with Trino S3 catalog config using vended credentials and no static keys.
- **Live external check — real Entra tenant:** app registration `mde-governance-u2m` and service principal created in tenant `5345c9ed-64bc-45c5-935c-b448f63302dd`; a delegated user token (`api://<app-id>/access_as_user`) exchanged at UC `/api/1.0/unity-control/auth/tokens` and returned HTTP 200 for UC catalogs with the user principal. App credentials remain env-driven, never committed.

## Passed in CI

- CI run `51936779732` on commit `f66f3c8` — **all 31 checks passed**:
  - `unit-contract`, `static-check`, all dbt behavior matrices, streaming behavior, pipeline parity, and Compose-backed UC/Trino/Cube/Superset/Grafana service matrices.
  - Proves catalog-managed V3 demo seeding (shipping/finance), UC/Trino serving, streaming RT reading UC-managed silver, semantic dashboards, and service-backed ticket gates.
- CI job `test-governance-service` runs the committed local OIDC + S3-compatible service-backed gate on every PR (see latest PR run).

## Silo dev storage + STS vending (AC-34 / AC-35, TC-87–TC-91)

Passed locally and in CI against the pinned Silo Compose fixture:

- **CI run `52784800530` on PR #85 head `f6a51a2` — all 32 checks passed**,
  including Silo-backed UC/Trino/governance service jobs, semantic Cube RT probe,
  dbt/pipeline matrices, and static checks; PR #85 merged.

- `.venv/bin/python -m pytest tests/unit tests/contract -q` — **283 passed**
  (including TC-87/TC-88/TC-89 storage path/config/STS env tests and traceability/docs checks).
- `tests/behavior/service/test_uc.py` + `tests/behavior/service/test_trino.py -m service` on Silo —
  **9 passed**: Spark writes probe tables to Silo (`s3://lake` locations), reads by three-part name,
  and Trino gold counts/bounds match both shipping and finance seed tables.
- `GOVERNANCE_SERVICE=1 tests/behavior/service/test_governance_service.py -m service` —
  **5 passed**: OIDC/JWT/Cube/Superset/Grafana gate plus `test_silo_sts_uc_credential_vending`
  (UC accepts `sts_endpoint`/`role_arn`; temporary credentials carry a session token and expiry;
  Trino catalog has vended credentials and no static keys).
- Dev smoke: `make demo-shipping` and `make demo-finance` completed; UC tables report
  `s3://lake/...` locations (catalog-managed silver/gold under `s3://lake/__unitystorage/tables/`);
  `SELECT count(*) FROM shipping_dev.gold.port_performance` via Trino returned `66`.
- Non-service unit/behavior tests keep explicit temporary local Delta roots (the dev pipeline
  env is selected only by Make targets / Compose; pytest fixtures use temp roots).

## Silo environment parity + Airflow/streaming migration (#88 / #89, AC-34 / AC-35, TC-92–TC-96)

Verified locally against the Compose Silo/UC/Trino/Kafka/Airflow stack:

- `make static-check` (static_check.py + ruff): passed.
- `.venv/bin/python -m pytest tests/unit tests/contract -q`: **292 passed**
  (including TC-92 endpoint rendering, TC-93 STS-only config/bootstrap, TC-94
  streaming Silo env/health wiring, TC-96 Airflow Silo/UC wiring, traceability
  and docs-reference checks).
- `.venv/bin/python -m pytest tests/behavior/streaming tests/behavior/shell/test_streaming_ingest.py tests/pipeline/test_streaming_pipeline.py -q`:
  **17 passed** on temporary local Delta roots (non-service tests unchanged).
- Dev stack: `docker compose up -d minio minio-init unitycatalog trino` +
  `make silo-uc-setup` succeeded; rendered Trino catalog carries
  `s3.endpoint=http://silo.localhost:9000` and
  `iceberg.rest-catalog.vended-credentials-enabled=true`; `make demo-shipping`
  and `make demo-finance` completed on `s3a://lake`.
- `tests/behavior/service/test_uc.py tests/behavior/service/test_trino.py -q -m service`:
  **9 passed** on Silo.
- `tests/behavior/service/test_streaming_silo.py -q -m service`: **2 passed**
  (shipping + finance RT transform on Silo write checkpoints + health status on
  Silo, are readable through UC/Trino with matching Spark/Trino rows, and
  shipping survives a restart with idempotent rows).
- `tests/behavior/service/test_streaming_silo_kafka.py -q -m service`: **1 passed**
  (Kafka→bronze on Silo resumes the same checkpoint after a process restart
  with no duplicate rows).
- `tests/behavior/service/test_airflow_silo.py -q -m service`: **1 passed**
  (Airflow scheduler resolves `LAKE_ROOT=s3a://lake`/STS, writes/reads Silo,
  reaches UC, and imports the shipping transform DAG with `shipping_dev`).
- `GOVERNANCE_SERVICE=1 tests/behavior/service/test_governance_service.py -q -m service`:
  **5 passed** on a fresh governance overlay, including STS-backed UC credential
  vending with `sts_endpoint=http://silo.localhost:9000`.
- **CI run `52904216418` on PR #95 head `29aea0b` — all 35 checks passed**:
  `unit-contract`, `static-check`, `test-governance-service`, all dbt/pipeline
  matrices, serving UC/Trino, Silo streaming RT and Kafka checkpoint restart,
  Airflow Silo runtime, and semantic service matrices.

## Pending (prerequisites absent in this environment)

- **Live Airflow DAG runs on Silo (2026-12-31, AC-10/AC-11/AC-34):** isolated Compose
  stack, tiny demo bronze on `s3a://lake`, DAGs triggered through the scheduler and
  dbt run by the per-domain Thrift Servers:
  - `shipping_batch_ingest`: success, from a generated `data/reference/cppi` export.
  - `shipping_batch_transform`: silver, gold and verify succeeded;
    `port_performance_rows=66`, `voyage_economics_rows=55`,
    `container_journeys_rows=207`, all sanity checks true.
  - `finance_batch_ingest`: success (CDC-only domain, no batch entities).
  - `finance_batch_transform`: silver, gold and verify succeeded;
    `lc_exposure_rows=15`, `portfolio_summary_rows=14`,
    `document_discrepancies_and_causes_rows=51`, all sanity checks true.
  - These runs exposed and fixed: Thrift Server without UC settings, missing
    domain catalog on a fresh UC, ignored `DBT_THRIFT_PORT`, unmapped reference
    path, and an arm64-only `JAVA_HOME` in the Airflow image. dbt now refuses a
    Thrift Server bound to another domain's catalog.
- **CI after merging `main` (#93) and the review fixes:** all 28 checks passed on
  `aa84268` and on `eb3807e`; service jobs ran their tests without skips on
  `aa84268` where checked (governance 5, Kafka/Silo 1, Airflow 1, streaming 2).
  See the PR #95 checks for the final head.

- **Production STS live validation (#87 / AC-35):** operator-supplied production
  S3-compatible STS role/endpoint and DNS/TLS hostname are not available here.
  The config/credential path is STS-only and secret-free; live production
  verification command/response is **pending** and must be recorded here once
  the production secrets are supplied. Do not mark it passed while unavailable.
  Verification shape: create the production `s3_compatible_access_key`
  credential with `sts_endpoint` + `role_arn`, request
  `POST /api/2.1/unity-catalog/temporary-path-credentials` for a production
  `s3://...` path and confirm session token + expiry scoped to the path, then
  run a Trino read against the S3-backed table with vended credentials and
  confirm the serving catalog has no static object-store keys.
- **Full combined local behavior/pipeline suite**: targeted local behavior/parity tests and full CI matrices passed; combined local bundle exceeded the 10-minute command window.

No skipped or unrun live service test is counted as passed.
