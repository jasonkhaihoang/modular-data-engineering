# Orchestration — manual Airflow DAG smoke runbook

How to manually smoke the per-domain Airflow DAGs against the local Compose
stack. This is a **runbook/manual smoke**, not a pytest or CI acceptance test:
`tests/unit/test_dag.py` only asserts our DAG definition topology and the
task-to-`pipeline.py` callable bindings. Live Docker/Airflow execution is not
faked or asserted in tests. The functional contract lives in
`docs/functional/platform/orchestration/README.md` and the architecture in
`docs/design/master/architecture.md`.

## 1. Prerequisites

- Docker Desktop running with the Compose services.
- Java 17 on the host and repo dependencies resolved once (`.dbt_deps/ivy`
  mounted into the Airflow image), plus a populated `data/reference/` (vendored).
- Airflow Compose services from `docker-compose.yml`: `postgres` (Airflow
  metadata DB), `airflow-scheduler`, `airflow-webserver` (`http://localhost:8080`),
  and `spark-thriftserver` (or let the DAG's `data_platform.batch` shell start a
  local Thrift Server inside the task container).
- On a memory-constrained Docker Desktop VM (≈4 GB), stop `trino`,
  `unitycatalog`, and streaming services while the batch DAG runs, or raise the
  VM memory (see `docs/REPO_MAP.md`).

## 2. Start the Airflow stack

```bash
docker compose up -d postgres airflow-scheduler airflow-webserver spark-thriftserver
docker compose ps
```

Wait until `postgres` and `spark-thriftserver` are healthy and the webserver is
reachable at `http://localhost:8080` (default local admin credentials come from
the stock Airflow image; the DAG definitions are in `dags/shipping.py` and
`dags/finance.py`).

## 3. Trigger a domain DAG

Trigger the batch DAG for one domain (`shipping` or `finance`):

```bash
docker compose exec airflow-scheduler airflow dags trigger shipping
docker compose exec airflow-scheduler airflow dags list-runs -d shipping
```

The DAG chain is:

```text
generate >> bronze >> silver >> gold >> verify >> streaming
```

`streaming` is a health check over streaming-owned `*_rt` tables and may report
`not_materialized` until the streaming CLI has produced the RT table; the batch
stages `generate → bronze → silver → gold → verify` must all succeed.

Check task states from the Airflow UI (`http://localhost:8080`) or CLI:

```bash
docker compose exec airflow-scheduler \
  airflow tasks states-for-dag-run shipping <run-id>
```

Use the `finance` DAG for the finance domain:
`docker compose exec airflow-scheduler airflow dags trigger finance`.

## 4. Verify observable outputs

- Every batch task in the triggered run finishes `success`.
- Gold tables are written under the mounted lake (`data/lake/<domain>/gold/`
  for the five batch stages, e.g. `port_performance`, `voyage_economics`,
  `container_journeys` for shipping; `lc_exposure`, `portfolio_summary`,
  `document_discrepancies_and_causes` for finance).
- `verify` reports non-zero row counts and sanity booleans all true; a false or
  zero-row flag fails the task.
- For a local baseline comparison (same seed/scale via the shared pipeline
  callables), run `make run-shipping` / `make run-finance` and compare row
  counts and sanity bounds. DAG-vs-local output parity is a manual comparison
  here, not a pytest assertion.

## 5. Stop / clean up

```bash
docker compose stop airflow-scheduler airflow-webserver spark-thriftserver
```

Leave `postgres` volumes in place unless you intend to reset Airflow metadata
(`docker compose down` removes the Compose network; `-v` removes volumes).
