# 0005 — Kubernetes namespaces (platform-* + domain-*) as the deployment target

**Status:** accepted

Local development runs on Docker Compose today; the target state must isolate domains and shared platform services as the data mesh grows and the repo splits into shipping and finance repos.

**Decision:** Docker Compose remains the local runtime for M2–M4; the target deployment is Kubernetes (Docker Desktop Kubernetes locally, kind/k3s where Docker-in-Docker is needed in CI) with namespaces:
- `platform-data` — Kafka, Schema Registry, Debezium/Kafka Connect, Spark Thrift Server, MinIO
- `platform-orchestration` — Airflow scheduler/webserver + metadata DB
- `platform-serving` — Unity Catalog, Trino, Cube
- `platform-bi` — Superset, Grafana
- `domain-shipping` — shipping OLTP Postgres, streaming Spark jobs, dbt jobs/project
- `domain-finance` — finance OLTP Postgres, streaming Spark jobs, dbt jobs/project

Environments use namespace suffixes or separate clusters (`-dev`, `-test`, `-prod`). Cross-namespace traffic is explicit; secrets stay namespace-local. A future split into shipping and finance repos carries each domain's namespace manifests with its domain repo; platform manifests stay shared practice.

**Considered options:** keep Compose only — rejected: no namespace isolation or scaling story; platform-repo vs domain-repo split — rejected: the split is by domain, each domain repo follows the same platform practice.

**Consequences:** each domain namespace owns its databases/jobs/checkpoints; shared services live once per environment; migrations to K8s happen in M5.
