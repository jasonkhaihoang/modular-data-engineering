# Silo dev storage

Silo is the pinned S3-compatible lake for dev/qa/prod (`s3://lake/<domain>/<layer>/<entity>`).
Unit and non-service behavior tests keep explicit temporary local Delta roots; service-backed
tests and dev pipelines use Silo.

## Start and seed

```bash
make platform-up                 # starts Silo, UC, Trino, Cube, Superset, Grafana; configures UC
make demo-shipping               # raw → bronze → silver → gold on s3a://lake
make demo-finance
```

`platform-up` runs `make silo-uc-setup` after UC is healthy. The setup script creates the
UC `s3_compatible_access_key` credential (with required `sts_endpoint` + `role_arn`) and the
`s3://lake` external location from env.

## Stable endpoint (host and containers)

Dev uses one canonical DNS endpoint, `http://silo.localhost:9000`:

- Host Spark/CLI resolve `silo.localhost` via loopback.
- Containers map it with Compose `extra_hosts: ["silo.localhost:host-gateway"]` (UC, Trino,
  Spark Thrift Server, Airflow and streaming services).
- There is no host LAN-IP detection (`SILO_HOST_IP` is removed).
- qa/prod supply their own DNS/TLS hostname through the same env variables (for example
  `TRINO_S3_ENDPOINT=https://silo.example.internal:9443`), with no code changes.

Trino keeps one catalog template per domain (`trino/catalog/<domain>_<env>.properties`) with
`s3.endpoint=${TRINO_S3_ENDPOINT}`; `scripts/trino-entrypoint.sh` renders it at container
startup.

## S3/STS env contract (names only; no secrets in repo)

| Variable | Purpose |
|---|---|
| `LAKE_ROOT` | Lake root (`s3a://lake` in dev/qa/prod; local temp roots for non-service tests) |
| `S3_ENDPOINT_URL` | Client S3 endpoint (dev: `http://silo.localhost:9000`) |
| `S3_UC_ENDPOINT_URL` | Endpoint UC vends to Spark/Trino clients (dev: `http://silo.localhost:9000`) |
| `TRINO_S3_ENDPOINT` | Rendered into Trino serving catalogs' `s3.endpoint` |
| `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | Root/bootstrap S3 identity (env values; local dev fixture defaults only in Makefile/Compose, overridden in qa/prod) |
| `S3_REGION`, `S3_PATH_STYLE_ACCESS` | S3 client settings (`us-east-1`, path-style for Silo) |
| `S3_STS_ENDPOINT`, `S3_STS_ROLE_ARN` | Required UC AssumeRole endpoint and ARN-shaped role for short-lived vended credentials |
| `STREAMING_HEALTH_DIR` | Optional streaming health status root; defaults to `<LAKE_ROOT>/_ops/streaming` |

`S3Config.load()` and `scripts/configure_silo_uc.py` require `S3_STS_ENDPOINT` +
`S3_STS_ROLE_ARN` whenever S3 is configured and fail explicitly when absent. There is no
static-key vending mode in dev/qa/prod Compose. Production supplies its own deployed STS
role/endpoint and DNS/TLS hostname via the same env names.

## Streaming and Airflow artefacts

- Streaming checkpoints: `<LAKE_ROOT>/<domain>/_streaming/checkpoints` (Silo in dev/qa/prod).
- Streaming health status: `<LAKE_ROOT>/_ops/streaming/<job>.json` (or `STREAMING_HEALTH_DIR`);
  container healthchecks run `python -m data_platform.streaming.health_cli --job <job> --max-age 120`.
- Airflow DAG tasks use `LAKE_ROOT` and `UNITY_CATALOG_URL` (`<domain>_<env>`), and reach dbt
  through `spark-thriftserver`; Compose has no local `data/lake` wiring.

## Tests

- Unit and non-service behavior tests: local temporary Delta roots.
- Service-backed UC/Trino/streaming/Airflow tests: Silo (`make test-service` sets the Silo env;
  governance overlay adds OIDC/JWT/Iceberg REST). Streaming RT/health/Trino coverage is in
  `tests/behavior/service/test_streaming_silo.py`, Kafka→bronze checkpoint restart in
  `test_streaming_silo_kafka.py`, block and recovery of the real ingest container in
  `test_streaming_container.py`, and Airflow runtime wiring in `test_airflow_silo.py`.
- `make demo-shipping` / `make demo-finance` verify UC tables use `s3://lake` locations and
  Trino `SHOW TABLES FROM <domain>_dev.gold` / `SELECT count(*)` reads Silo-backed gold.
- Production STS live verification remains pending until the operator supplies the production
  role/endpoint/secrets; record the command/response in `docs/verification/m5/README.md`.
