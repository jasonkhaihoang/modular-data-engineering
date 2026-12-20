# 0006 — MinIO as the lakehouse object storage target

**Status:** accepted

The Delta lake currently lives on the local filesystem for speed, but production-like Compose/Kubernetes deployments and distributed Spark/Trino workers need shared object storage.

**Decision:** keep the local filesystem (`file://data/lake`) for local dev and unit/fake-world tests now; add **MinIO** (S3-compatible object storage) as the lakehouse storage layer for the Compose/K8s target, holding Delta tables, checkpoints and streaming/dbt artefacts behind a configurable storage root (`s3://lake/<domain>/<layer>/<entity>` on MinIO; cloud object storage later). Spark, dbt, Unity Catalog and Trino are configured for the same root so all engines read the same lake.

**Considered options:** local filesystem only — rejected: does not model shared object storage or scale beyond one node; cloud object storage directly — deferred: MinIO gives the same S3 API locally without cloud dependencies.

**Consequences:** storage paths become configurable URIs instead of hard-coded paths; Trino needs S3 filesystem configuration; tests continue to use local/temp paths through the storage-root abstraction. Hot/cold data tiering (fast SSD/MinIO hot bucket vs cold archive, driven by partition age/access policy with separate roots/buckets) is planned in the roadmap; the local laptop SSD simulates tiers with separate roots/buckets and lifecycle rules.
