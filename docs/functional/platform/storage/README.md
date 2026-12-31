# Platform — Storage Spec

**Status:** draft · shared across domains

## 1. Goal

Run the batch and serving lake on a single S3-compatible store — pinned **Silo** in
local dev/prod — while keeping unit and non-service behavior tests on explicit
temporary local Delta roots. Service-backed tests exercise Silo. Unity Catalog
vends short-lived STS credentials for serving reads rather than static keys.

## 2. Requirements

- **FR-11 S3-compatible lake storage:** dev/qa/prod use one Silo deployment shape
  behind the S3 API and the logical lake layout `s3://lake/<domain>/<layer>/<entity>`
  (Spark uses `s3a://` paths; UC/Trino use `s3://` locations). The store holds raw,
  bronze, silver, gold, control, checkpoint and streaming health artefacts. Dev uses
  the stable DNS endpoint `silo.localhost` (host resolves via loopback; containers
  map it with Compose `extra_hosts: silo.localhost:host-gateway`); qa/prod override
  the hostname/TLS endpoint through the same env contract, with no host LAN-IP
  detection. Trino keeps one catalog template per `<domain>_<env>` and renders
  `s3.endpoint` from `TRINO_S3_ENDPOINT` (or `S3_UC_ENDPOINT_URL`) at startup.
  Local unit and non-service behavior tests keep explicit temporary local Delta
  roots; service-backed UC/Trino tests use Silo.
- **FR-12 STS credential vending:** Unity Catalog stores an env-driven
  `s3_compatible_access_key` credential with required `sts_endpoint` and `role_arn`,
  calls the store's STS AssumeRole endpoint, and vends short-lived session
  credentials scoped to the requested path and privilege to Trino. Serving
  catalogs contain no standing object-store keys. Static-key vending is not a
  dev/qa/prod mode; UC bootstrap requires `S3_STS_ENDPOINT` + `S3_STS_ROLE_ARN`
  and fails explicitly when absent. Root/bootstrap S3 credentials remain
  environment values (local dev fixture defaults live only in Makefile/Compose
  and are overridden in qa/prod); real secrets stay in environment variables,
  never the repository.

## 3. Acceptance

- **AC-34 Silo dev/qa/prod batch + serving lake:** dev Compose starts the pinned
  Silo service and bucket bootstrap at the stable `silo.localhost` DNS endpoint
  (host Spark resolves it via loopback; containers map it via `extra_hosts` to
  `host-gateway`; production overrides the hostname/TLS without code changes).
  `make demo-shipping` / `make demo-finance` write raw, bronze, silver and gold
  to Silo (`s3a://lake` paths, `s3://lake` UC locations); Unity Catalog
  registers/reads the tables with `s3://lake` storage locations; Trino renders
  its serving-catalog `s3.endpoint` from environment config and reads gold
  through UC Iceberg REST with vended credentials and no static keys. Airflow
  DAG tasks and streaming ingest/transform services use the same env-configured
  Silo root, checkpoints and health artefacts. Unit and non-service behavior
  tests keep explicit temporary local Delta roots; service-backed UC/Trino and
  streaming/Airflow tests use Silo, not local files.
- **AC-35 Short-lived S3 credentials via STS:** UC
  `s3_compatible_access_key` credential configuration requires env-driven
  `sts_endpoint` and `role_arn`; `temporary-path-credentials` returns
  short-lived session credentials (`access_key_id`, `secret_access_key`,
  `session_token`, `expiration_time`) scoped to the requested path/privilege.
  The governance service gate validates STS-backed Silo vending; Trino serving
  catalogs use vended credentials and contain no static keys. The STS env
  contract is documented and secret-free; unit/config checks pin it, reject
  missing STS vars and reject static credentials in serving catalogs. No
  static-key vending mode remains in dev/qa/prod. Production live validation
  requires an operator-deployed production STS role/endpoint and stays pending
  until supplied (recorded in `docs/verification/m5/README.md`).

## 4. Implementation notes

- Local filesystem roots remain the default for `pytest` fixtures and
  `run_synthetic`; dev Make targets select `LAKE_ROOT=s3a://lake` and host S3
  configuration (`SILO_ENDPOINT=http://silo.localhost:9000`).
- Silo is pinned by immutable tag + digest in Compose; no MinIO CE or RustFS
  fixture remains. Compose maps `silo.localhost:host-gateway` for UC, Trino,
  Spark Thrift Server, Airflow and streaming services; `S3_ENDPOINT_URL` /
  `S3_UC_ENDPOINT_URL` / `S3_STS_ENDPOINT` share that endpoint in dev.
- Trino catalog templates (`trino/catalog/*.properties`) carry
  `s3.endpoint=${TRINO_S3_ENDPOINT}`; `scripts/render-trino-catalogs.sh`
  (invoked by `scripts/trino-entrypoint.sh`) renders them into the container
  catalog directory before launching Trino. There is one template set (no
  duplicate `catalog-s3` copies).
- Production uses the same S3-compatible contract and STS env names with a
  managed S3-compatible service and its own DNS/TLS endpoint; no repository
  code path assumes Silo.
