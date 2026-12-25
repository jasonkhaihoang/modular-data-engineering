# 0005 — Kubernetes namespaces (platform-* + domain-*) as the deployment target

**Status:** accepted

Local development runs on Docker Compose today; the target state must isolate domains and shared platform services as the data mesh grows and the repo splits into shipping and finance repos.

**Decision:** Docker Compose remains the local runtime for M2–M5; the target deployment for M6 is Kubernetes with namespaces:
- `platform-data` — Kafka, Schema Registry, Debezium/Kafka Connect, MinIO (no Spark execution)
- `platform-orchestration` — Airflow scheduler/webserver + metadata DB
- `platform-serving` — Unity Catalog, Trino (+ per-catalog file-metastore PVC), Cube
- `platform-bi` — Superset, Grafana
- `domain-shipping` — shipping OLTP Postgres, streaming Spark jobs, shipping Spark Thrift Server, shipping dbt runner/project
- `domain-finance` — finance OLTP Postgres, streaming Spark jobs, finance Spark Thrift Server, finance dbt runner/project

Airflow triggers dbt runners in the domain namespace; the runner sends SQL to the **domain's own Spark Thrift Server** (Spark execution and storage credentials stay domain-scoped), which writes Delta to MinIO and registers tables in UC. Trino keeps its own per-catalog metastore (file metastore/PVC now, Hive metastore later) with the same table locations and reads Delta files directly from MinIO — OSS UC is not an HMS for Trino's Delta connector.

Environments use namespace suffixes or separate clusters (`-dev`, `-test`, `-prod`). Cross-namespace traffic is explicit; secrets stay namespace-local. A future split into shipping and finance repos carries each domain's namespace manifests with its domain repo; platform manifests stay shared practice.

**Considered options:** keep Compose only — rejected: no namespace isolation or scaling story; platform-repo vs domain-repo split — rejected: the split is by domain, each domain repo follows the same platform practice.

**Consequences:** each domain namespace owns its database, Spark compute (Thrift Server + streaming jobs), checkpoints/config and dbt runner — so execution, quotas and credentials are domain-scoped rather than sharing a multi-tenant Spark service; shared messaging/storage live once per environment; Trino metadata/data-path separation (local metastore + direct MinIO reads) is explicit; migrations to K8s happen in M6. GitHub-hosted CI and service-backed tests stay on Docker Compose and do not run Kubernetes.
