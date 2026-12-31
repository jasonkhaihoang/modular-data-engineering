# Platform — Storage Spec

**Status:** draft · shared across domains

## 1. Goal

Run the batch and serving lake on a single S3-compatible store — pinned **Silo** in
local dev/prod — while keeping unit and non-service behavior tests on explicit
temporary local Delta roots. Service-backed tests exercise Silo. Unity Catalog
vends short-lived STS credentials for serving reads rather than static keys.

## 2. Requirements

- **FR-11 S3-compatible lake storage:** dev and prod use Silo behind the S3 API
  and the logical lake layout `s3://lake/<domain>/<layer>/<entity>` (Spark uses
  `s3a://` paths; UC/Trino use `s3://` locations). The store holds raw, bronze,
  silver, gold, control and checkpoint artefacts. Local unit and non-service
  behavior tests keep explicit temporary local Delta roots; service-backed
  UC/Trino tests use Silo.
- **FR-12 STS credential vending:** Unity Catalog stores an env-driven
  `s3_compatible_access_key` credential with `sts_endpoint` and `role_arn`,
  calls the store's STS AssumeRole endpoint, and vends short-lived session
  credentials scoped to the requested path and privilege to Trino. Serving
  catalogs contain no standing object-store keys. A static-key fallback remains
  explicit for local fixture tests only; real secrets stay in environment
  variables, never the repository.

## 3. Acceptance

- **AC-34 Silo dev batch + serving lake:** dev Compose starts the pinned Silo
  service and bucket bootstrap. `make demo-shipping` / `make demo-finance` write
  raw, bronze, silver and gold to Silo (`s3a://lake` paths, `s3://lake` UC
  locations); Unity Catalog registers/reads the tables with `s3://lake` storage
  locations; Trino reads gold through UC Iceberg REST with vended credentials
  and no static keys. Unit and non-service behavior tests keep explicit
  temporary local Delta roots; service-backed UC/Trino tests use Silo, not
  local files.
- **AC-35 Short-lived S3 credentials via STS:** UC
  `s3_compatible_access_key` credential configuration supports env-driven
  `sts_endpoint` and `role_arn`; `temporary-path-credentials` returns
  short-lived session credentials (`access_key_id`, `secret_access_key`,
  `session_token`, `expiration_time`) scoped to the requested path/privilege.
  The governance service gate validates STS-backed Silo vending rather than
  only static-key mode; Trino serving catalogs use vended credentials and contain
  no static keys. The STS env contract is documented and secret-free; unit/config
  checks pin it and reject static credentials in production serving catalogs;
  the static-key fallback remains explicit for local fixture tests.

## 4. Implementation notes

- Local filesystem roots remain the default for `pytest` fixtures and
  `run_synthetic`; dev Make targets select `LAKE_ROOT=s3a://lake` and host S3
  configuration.
- Silo is pinned by immutable tag + digest in Compose; no MinIO CE or RustFS
  fixture remains.
- Production uses the same S3-compatible contract and STS env names with a
  managed S3-compatible service; no repository code path assumes Silo.
