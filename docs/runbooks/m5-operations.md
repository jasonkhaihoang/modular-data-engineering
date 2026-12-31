# M5 operations runbook — streaming, retention and restart

Minimal M5 operations baseline. Full lineage, alert routing, backup/DR and maintenance automation are M6.

## Streaming service lifecycle

- Services: `shipping_stream_ingest`, `finance_stream_ingest`, `shipping_stream_transform`, `finance_stream_transform`.
- **Single active replica per job** (one active replica only). Never start a second replica against the same checkpoint; Spark Structured Streaming checkpoints assume a single active writer. Replay is idempotent through Delta transaction ids and natural-key MERGE, but two active drivers can corrupt checkpoints.
- Process crash: Compose `restart: unless-stopped` restarts the service; it resumes from the durable checkpoint under the configured Silo lake root `<LAKE_ROOT>/<domain>/_streaming/checkpoints` (`s3a://lake/...` in dev/qa/prod).
- Stalled-but-alive process: Grafana/health heartbeat goes stale; restart manually with:
  ```bash
  make stream-restart DOMAIN=shipping MODE=ingest
  # or: docker compose --profile streaming restart shipping_stream_ingest
  ```
- Checkpoints must remain on durable storage. Do not run `docker compose down -v` unless you intentionally reset checkpoints/lake state.
- CDC bootstrap (`make cdc-setup DOMAIN=...`) is one-time/idempotent deployment tooling (topics, Schema Registry alignment, Debezium connector); it is not a recurring Airflow task.

## Health and checks

- Streaming services write heartbeat/status JSON under `<LAKE_ROOT>/_ops/streaming/<job>.json` on the Silo lake root (or `STREAMING_HEALTH_DIR` when set), refreshed independently of micro-batches; `make stream-status` prints them and container healthchecks run `python -m data_platform.streaming.health_cli --job <job> --max-age 120`.
- Grafana monitors streaming heartbeat/checkpoint/health via the minimal health surface; batch DAG status remains in Airflow.
- Freshness/quarantine checks come from `run_verify` and streaming status; quarantine tables remain restricted at UC (not analyst-visible).

## Retention and vacuum policy

- Bronze: append-only history; retain raw/bronze per environment policy; CDF retention configured per table (local default 7 days; tune for downstream CDF consumers).
- Silver/Gold (standard): retain current Delta tables plus history needed for time travel/rollback; run Delta `VACUUM` only after confirming no active readers or CDF windows depend on older files; never vacuum below the CDF/checkpoint retention window.
- RT native Iceberg tables: retain snapshots needed for operational replay; expiration/compaction is M6 automation for now.
- Control tables and checkpoints: retain while jobs are active; removing checkpoints forces a fresh start/replay.

## Secrets and pending live gates

- Secrets live only in deployment env/secret stores; `.env.example` contains variable names only, never values.
- Live Entra U2M, UC OPA denial, production STS credential vending and production Silo endpoint/TLS validation require user-supplied tenant/production configuration. Record them as pending when unavailable; never mark skipped as passed.
