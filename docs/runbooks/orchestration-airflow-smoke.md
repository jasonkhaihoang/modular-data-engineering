# Orchestration — manual Airflow DAG smoke runbook

How to manually smoke the per-domain Airflow DAGs against the local Compose
stack on the Silo lake root. This is a **runbook/manual smoke**, not a pytest
acceptance test: `tests/unit/test_dag.py` and `tests/unit/test_silo_services.py`
assert DAG topology/callable bindings and Silo/UC wiring, and the skippable
service-backed `tests/behavior/service/test_airflow_silo.py` checks the Airflow
runtime env/Silo/UC path when Airflow is running and runs the
`shipping_batch_ingest` task on a throwaway lake prefix and catalog. Live
execution of the other DAGs is not faked or asserted in tests. The functional contract lives in
`docs/functional/platform/orchestration/README.md` and the architecture in
`docs/design/master/architecture.md`.

## 1. Prerequisites

- Docker Desktop running with the Compose services.
- Java 17 on the host and repo dependencies resolved once (`.dbt_deps/ivy`
  mounted into the Airflow image), plus a populated `data/reference/` (vendored).
- Airflow Compose services from `docker-compose.yml`: `postgres` (Airflow
  metadata DB), `airflow-scheduler`, `airflow-webserver` (`http://localhost:8080`),
  and one Thrift Server per domain: `spark-thriftserver` (shipping, host port
  10000) and `spark-thriftserver-finance` (finance, host port 10001). Airflow containers use the shared Silo env contract
  (`LAKE_ROOT=s3a://lake`, `S3_ENDPOINT_URL=http://silo.localhost:9000`,
  `UNITY_CATALOG_URL=http://unitycatalog:8080`, `DBT_THRIFT_HOST_SHIPPING=spark-thriftserver`,
  `DBT_THRIFT_HOST_FINANCE=spark-thriftserver-finance`).
- On a memory-constrained Docker Desktop VM (≈4 GB), stop `trino`,
  and streaming services while the batch DAG runs (keep `unitycatalog`: dbt needs it), or raise the
  VM memory (see `docs/REPO_MAP.md`).

## 2. Start the Airflow stack

```bash
make platform-up
docker compose up -d --build postgres airflow-scheduler airflow-webserver spark-thriftserver
docker compose up -d spark-thriftserver-finance   # only for finance DAGs
docker compose ps
```

The DAGs read existing bronze, so seed first if the lake is empty:
`make demo-shipping`, and `DBT_THRIFT_PORT_FINANCE=10001 make demo-finance`.
`shipping_batch_ingest` also needs a parquet export at `data/reference/cppi`.

Wait until `postgres`, `spark-thriftserver` and `unitycatalog` are healthy and
the webserver is reachable at `http://localhost:8080` (default local admin
credentials come from the stock Airflow image; DAG definitions are in
`dags/shipping_batch_ingest.py`, `dags/shipping_batch_transform.py`,
`dags/finance_batch_ingest.py` and `dags/finance_batch_transform.py`).

## 3. Trigger a domain DAG

New DAGs start paused: run `airflow dags unpause <dag-id>` in the scheduler first.

Trigger the batch DAGs for one domain (`shipping` or `finance`):

```bash
docker compose exec airflow-scheduler airflow dags trigger shipping_batch_ingest
docker compose exec airflow-scheduler airflow dags trigger shipping_batch_transform
docker compose exec airflow-scheduler airflow dags list-runs -d shipping_batch_transform
```

The transform DAG chain is `silver >> gold >> verify`; ingest is the separate
`shipping_batch_ingest` DAG. `finance_batch_ingest` validates batch sources and
`finance_batch_transform` runs the same `silver >> gold >> verify` chain.

Check task states from the Airflow UI (`http://localhost:8080`) or CLI:

```bash
docker compose exec airflow-scheduler \
  airflow tasks states-for-dag-run shipping_batch_transform <run-id>
```

## 4. Verify observable outputs

- Every batch task in the triggered run finishes `success`.
- Gold tables are written on the Silo lake root (`s3a://lake/<domain>/gold/`,
  registered in Unity Catalog under `<domain>_dev.gold.*`): `port_performance`,
  `voyage_economics`, `container_journeys` for shipping; `lc_exposure`,
  `portfolio_summary`, `document_discrepancies_and_causes` for finance.
- `verify` reports non-zero row counts and sanity booleans all true; a false or
  zero-row flag fails the task.
- For a local baseline comparison (same seed/scale via the shared pipeline
  callables), run `make run-shipping` / `make run-finance` and compare row
  counts and sanity bounds. DAG-vs-local output parity is a manual comparison
  here, not a pytest assertion.

## 5. Stop / clean up

```bash
docker compose stop airflow-scheduler airflow-webserver spark-thriftserver spark-thriftserver-finance
```

Leave `postgres` volumes in place unless you intend to reset Airflow metadata
(`docker compose down` removes the Compose network; `-v` removes volumes).
