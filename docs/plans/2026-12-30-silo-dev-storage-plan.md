# Implementation plan — Silo dev batch + serving lake and STS vending (2026-12-30)

Build order:

1. **Storage path + S3 config calculation** (`src/data_platform/io/storage.py`,
   `layout.py`, `paths.py`, `spark.py`, `writers.py`, `delta_store.py`,
   `batch.py`, domain pipelines): URI-aware `AddressLayout` while preserving
   local `Path` behavior; env-driven S3/Silo config; Spark S3A packages/conf;
   writers/readers/UC registration over `s3a://`→`s3://`; dbt `LAKE_ROOT` URI
   propagation. Prove TC-87/TC-88 unit tests, then local batch behavior tests.
2. **Dev Compose + serving wiring** (`docker-compose.yml`,
   `docker-compose.governance.yml`, `trino/catalog/*.properties`,
   `Makefile`, `scripts/start-platform.sh`, CI serving job): pinned Silo in
   base dev Compose, bucket bootstrap, UC S3 credential/external location
   bootstrap, dev Trino S3 catalogs with vended credentials and no static keys.
   Prove dev demo smoke and service-backed UC/Trino Silo tests (TC-88/TC-90).
3. **STS credential vending (#70)** (`src/data_platform/io/uc.py`,
   `src/data_platform/io/storage.py`, `tests/behavior/service/test_governance_service.py`,
   docs): env-driven `S3_STS_ENDPOINT`/`S3_STS_ROLE_ARN` credential creation;
   governance gate asserts STS session-token/expiry shape; secret-hygiene unit
   tests (TC-89/TC-91).
4. **Evidence + PR**: run fast suite, static checks, relevant behavior/pipeline,
   service-backed Silo/STS gates; record per-AC evidence and open PR closing
   #70 and #84.

Per-AC verification commands:

- AC-34 / TC-87/88: `pytest tests/unit/test_storage.py tests/unit/test_paths.py tests/unit/test_trino.py tests/unit/test_governance_fixture.py -q`
- AC-34 / TC-90: Compose Silo + UC + Trino; `make demo-shipping`/`demo-finance`; `pytest tests/behavior/service/test_uc.py tests/behavior/service/test_trino.py -q -m service`
- AC-35 / TC-89: `pytest tests/unit/test_storage.py tests/unit/test_m5_auth_policy.py tests/unit/test_serving_auth.py -q`
- AC-35 / TC-91: `GOVERNANCE_SERVICE=1 pytest tests/behavior/service/test_governance_service.py -q -s -m service`
