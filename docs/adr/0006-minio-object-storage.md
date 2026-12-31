# 0006 — S3-compatible object storage as the lakehouse target

**Status:** accepted; dev/prod target is pinned Silo (S3-compatible), local temp FS for non-service tests

MinIO Community Edition is archived/unavailable as a free target. The decision below is for the S3-compatible object-storage API; dev/prod use the pinned Silo S3-compatible store (`docker.io/pgsty/silo:RELEASE.2026-12-26T00-00-00Z@sha256:4689ceceda2aa0fd266c3c25036442a5c3af47abff78598a29c6df567c0942b8`, refreshed explicitly). Unity Catalog vends short-lived STS session credentials via env-driven `sts_endpoint`/`role_arn`; static-key vending remains an explicit local fixture fallback only.

The Delta lake currently lives on the local filesystem for speed, but production-like Compose/Kubernetes deployments and distributed Spark/Trino workers need shared object storage.

**Decision:** use the pinned **Silo** S3-compatible store for the dev/prod lakehouse storage layer, holding Delta tables, checkpoints and streaming/dbt artefacts behind a configurable storage root (`s3://lake/<domain>/<layer>/<entity>`; Spark writes via `s3a://`, UC/Trino use `s3://`). Spark, dbt, Unity Catalog and Trino are configured for the same root so all engines read the same lake. Unit and non-service behavior tests keep explicit temporary local Delta roots; service-backed UC/Trino tests use Silo. Production uses the same S3-compatible contract with a managed/self-hosted S3-compatible service; no code assumes Silo specifically.

**Considered options:** local filesystem only — rejected: does not model shared object storage or scale beyond one node; cloud object storage directly — deferred: the local/CI Silo fixture gives the same S3 API without cloud dependencies.

**Consequences:** storage paths become configurable URIs instead of hard-coded paths; Trino needs S3 filesystem configuration; tests continue to use local/temp paths through the storage-root abstraction. Hot/cold data tiering (fast SSD/S3-compatible hot bucket vs cold archive, driven by partition age/access policy with separate roots/buckets) is planned in the roadmap; the local laptop SSD simulates tiers with separate roots/buckets and lifecycle rules.
