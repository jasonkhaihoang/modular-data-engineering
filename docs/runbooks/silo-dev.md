# Silo dev storage

Silo is the pinned S3-compatible lake for dev/prod (`s3://lake/<domain>/<layer>/<entity>`).
Unit and non-service behavior tests keep explicit temporary local Delta roots; service-backed
tests and dev pipelines use Silo.

## Start and seed

```bash
make platform-up                 # starts Silo, UC, Trino, Cube, Superset, Grafana; configures UC
make demo-shipping               # raw → bronze → silver → gold on s3a://lake
make demo-finance
```

`platform-up` runs `make silo-uc-setup` after UC is healthy. The setup script creates the
UC `s3_compatible_access_key` credential and `s3://lake` external location from env; the
Makefile detects a host-reachable `SILO_HOST_IP` so host Spark and container Trino reach
the same Silo endpoint.

## S3/STS env contract (names only; no secrets in repo)

| Variable | Purpose |
|---|---|
| `S3_ENDPOINT_URL` | Client S3 endpoint (host Spark: `http://localhost:9000`; containers: `http://minio:9000`) |
| `S3_UC_ENDPOINT_URL` | Endpoint UC vends to Spark/Trino clients (host-reachable in dev) |
| `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | S3 identity used by Spark/dbt and to sign UC AssumeRole; env/local fixture only |
| `S3_REGION`, `S3_PATH_STYLE_ACCESS` | S3 client settings (`us-east-1`, path-style for Silo) |
| `S3_STS_ENDPOINT`, `S3_STS_ROLE_ARN` | UC AssumeRole endpoint and ARN-shaped role for short-lived vended credentials |

By default `make silo-uc-setup` creates an STS-backed credential against the local Silo
(`arn:aws:iam:::role/uc-tables`); the static-key fixture mode remains explicit fallback.
Production supplies its own deployed STS role/endpoint via the same env names.

## Tests

- Unit and non-service behavior tests: local temporary Delta roots.
- Service-backed UC/Trino/governance tests: Silo (`make test-service` sets the Silo env;
  governance overlay adds OIDC/JWT/Iceberg REST).
- `make demo-shipping` / `make demo-finance` verify UC tables use `s3://lake` locations and
  Trino `SHOW TABLES FROM <domain>_dev.gold` / `SELECT count(*)` reads Silo-backed gold.
