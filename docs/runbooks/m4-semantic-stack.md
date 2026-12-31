# M4 semantic stack — local runbook

How to generate the semantic layer, start the local Compose stack, reach the
Superset/Grafana dashboards, verify it, and clean up. This runbook covers the
M4 slices (#37–#47); the architecture lives in `docs/design/master/architecture.md`
and the functional contract in `docs/functional/platform/semantic-layer/README.md`.

## 1. Prerequisites

- Python 3.11 virtualenv at `.venv` (`make install`) and Java 17 for Spark-based
  tests (`export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home`,
  `PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH`).
- Docker Desktop running with the Compose services.
- Gold/RT data on the Silo lake (`s3a://lake`, dev endpoint `silo.localhost`) and registered in Unity Catalog (`make run-shipping`, `make run-finance`, and the streaming RT product when exercising RT). The semantic stack is read-only over the lake; dashboard provisioning does not rewrite Delta tables.

## 2. Generate models and dashboard definitions

Versioned inputs are domain-owned; generated files are build artifacts:

```text
semantic/<domain>/<view>.ossie.yaml     domain Ossie models (metric formulas live here)
semantic/<domain>/contract.yaml         required views/dimensions/metrics coverage contract
dashboards/<domain>/prototype.yaml      thin visual-gate dashboard (#44)
dashboards/<domain>/governed.yaml       full governed Superset KPI dashboards (#45)
dashboards/<domain>/operations_rt.yaml  Grafana RT operations dashboards (#46)
```

Generate both domains' Cube models and Grafana dashboard JSON before starting
the stack (also run automatically by `make semantic-up`):

```bash
make semantic-models        # -> build/cube/model (gitignored; never commit)
make bi-grafana-dashboards  # -> build/grafana/dashboards/*.json (gitignored)
```

Useful inspection commands:

```bash
PYTHONPATH=src .venv/bin/python -m data_platform.bi render --kind governed --json
PYTHONPATH=src .venv/bin/python -m data_platform.bi render --kind rt --json
PYTHONPATH=src .venv/bin/python -m data_platform.bi render-grafana --output /tmp/m4-grafana
```

The generated Cube model is deterministic and derived solely from
`semantic/<domain>/`; `build/cube/model` and `build/grafana/dashboards` are
gitignored.

## 3. Start the stack and provision dashboards

```bash
make semantic-up
```

`semantic-up` runs `semantic-models` and `bi-grafana-dashboards`, then starts:

| Service | Host endpoint | Role |
|---|---|---|
| Unity Catalog | `http://localhost:8082` | catalog / Iceberg REST source for Trino |
| Trino | `http://localhost:8081` | read-only query engine (`shipping_dev`, `finance_dev`) |
| Cube | REST/GraphQL `http://localhost:4000`; SQL `localhost:15432` | semantic query layer; PostgreSQL-wire SQL API for BI |
| Superset | `http://localhost:18088` | governed KPI dashboards (local admin `admin`/`admin`) |
| `superset-provision` | one-shot Compose service | idempotently imports `dashboards/*/governed.yaml` at startup through Superset's REST API |
| Grafana | `http://localhost:3000` | RT operations dashboards (local admin `admin`/`admin`) |

Startup/provisioning details:

- **Superset governed dashboards:** the `superset` service uses
  `conf/superset/Dockerfile` (`apache/superset:4.1.2` + `psycopg2-binary`); the
  one-shot `superset-provision` service uses `conf/provision/Dockerfile`
  (`python:3.11-slim` + pinned `PyYAML`/`sqlglot` matching the repo) and runs
  `python -m data_platform.bi provision --kind governed --tool superset`.
  Re-running `make bi-governed-provision` (or recreating the one-shot service)
  updates dashboards/charts in place; slugs/IDs stay stable.
- **Grafana RT dashboards:** `conf/grafana/provisioning/datasources/cube.yml`
  defines the only datasource (`uid: cube-sql`, PostgreSQL-wire `cube:15432`);
  `conf/grafana/provisioning/dashboards/dashboards.yml` loads deterministic
  JSON from `/var/lib/grafana/dashboards` (mounted from
  `build/grafana/dashboards`). After regenerating dashboard JSON, restart
  Grafana or wait for the 30 s file-provider refresh.
- **No direct Trino in BI:** Superset charts and Grafana panels reference Cube's
  SQL API semantic views and `MEASURE(...)` only; metric formulas live in
  `semantic/<domain>/*.ossie.yaml`.

Dashboard inventory:

- Superset (governed): 7 dashboards / 39 charts covering every semantic view in
  both contracts — shipping port performance, voyage economics, container
  journeys, shipping RT port; finance exposure/portfolio, document
  discrepancies/causes, late-presentation operations.
- Grafana (RT operations): `shipping-rt-operations` and
  `finance-rt-operations` (including derived `shipping_line_responsible` on
  finance; every finance queue row implies buyer waiver without a stored or
  exposed flag).

Check health after startup:

```bash
curl -fsS http://localhost:4000/readyz
curl -fsS http://localhost:18088/health
curl -fsS http://localhost:3000/api/health
curl -fsS -u admin:admin 'http://localhost:3000/api/search?type=dash-db'
```

## 4. Verify the semantic path

Offline checks need no services (Ossie validation, deterministic generation,
offline dashboard/render checks, traceability):

```bash
JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH \
PYTHONPATH=src .venv/bin/python -m pytest tests/unit tests/contract -q

make semantic-test   # focused offline semantic tests
```

Service-backed semantic checks run against the stack and skip cleanly when a
service is unavailable:

```bash
JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH \
PYTHONPATH=src .venv/bin/python -m pytest \
  tests/behavior/service/test_cube_semantic.py \
  tests/behavior/service/test_superset_governed_dashboards.py \
  tests/behavior/service/test_grafana_rt_dashboards.py \
  tests/behavior/service/test_semantic_stack.py \
  -m service -q
```

To verify explicit skips, run the same command with closed endpoints, e.g.
`CUBE_API_URL=http://localhost:9 SUPERSET_URL=http://localhost:9
GRAFANA_URL=http://localhost:9 TRINO_URL=http://localhost:9
UNITY_CATALOG_URL=http://localhost:9 ...`; every service test reports a skip
with the unreachable endpoint and exits quickly.

Service fixtures require seeded pipeline gold and native Iceberg `*_rt` tables and
skip with an explicit message when data is missing; they never create or drop
tables. Seed them before the service tests (the tiny finance seed includes a
deterministic `BILL_OF_LADING` + `LATE_PRESENTATION` row for the RT queue):

```bash
make run-shipping
make run-finance
make streaming-rt DOMAIN=shipping PRODUCT=gold_port_performance_rt
make streaming-rt DOMAIN=finance PRODUCT=gold_document_late_presentation_ops_rt
```

The Cube no-cache check inserts and deletes only an isolated `ZZPRB` probe row
in `shipping_dev.gold.port_performance_rt`, leaving seeded rows untouched.
Evidence for the current run is recorded in `docs/verification/m4/README.md`.

## 5. Visual-gate reproduction and cleanup

The thin Superset-vs-Metabase visual gate (#44) remains reproducible as an
opt-in prototype stack (ports `18089`/`18090`), separate from the permanent
Superset/Grafana services:

```bash
make bi-prototype-up          # build/start prototype Superset + Metabase
make bi-prototype-provision   # provision thin prototype dashboards
make bi-prototype-status
make bi-prototype-cleanup     # remove prototype containers + scratch volumes only
```

The decision and captured evidence are in
`docs/verification/m4/visual-gate.md`: Superset is the governed KPI surface;
Metabase is the prototype-only fallback and is not part of the permanent stack.
The prototype uses the same Cube SQL API and generated dashboard specs; it
never queries Trino directly.

## 6. Stop / clean up

```bash
make semantic-down             # stop cube, superset, grafana
docker compose down            # stop/remove the remaining local stack containers (volumes kept unless -v)
```

`make clean` removes local build/test scratch directories, not the Silo lake data.
Use `make run-shipping` / `make run-finance` to rebuild lake data deliberately.

## 7. Known M5/M6 limits (not faked locally)

- **Entra ID OIDC / token propagation:** local auth uses placeholder Cube JWTs
  (`CUBEJS_API_SECRET`, default `local_cube_dev_secret`), Superset local admin
  credentials, and Grafana local admin credentials. Entra ID U2M/M2M and token
  propagation through Cube → Trino → UC are env-driven fixture code only
  (ADR 0009) and are not wired into the local stack; no real tenant secrets are
  committed. UC token denial and Trino write rejection are UC/Trino service
  behavior, documented as M5 limitations rather than asserted by local service
  tests (our auth contract is the secret-free env config in `tests/unit/test_auth.py`).
- **Silo credential vending:** Trino reads Silo-backed tables through Unity
  Catalog Iceberg REST with UC-vended short-lived credentials and no standing
  object-store keys (ADR 0006/0007). Dev uses the stable `silo.localhost` DNS
  endpoint; qa/prod override hostname/TLS and STS role via env.
- **Governance / isolation:** local Compose is a single-host development stack;
  Kubernetes namespace isolation, per-domain quotas and a production identity
  plane are M6 work. M5 keeps Docker Compose orchestration and focuses on
  Silo/STS credential vending/Entra ID governance.
- **Data freshness:** `*_rt` views reflect the seeded/streamed native Iceberg
  tables; the stack does not start Kafka/Spark streaming jobs. Run the
  streaming jobs separately when exercising live RT updates. Standard gold
  conversion freshness is reported by `uc.uniform_freshness` (Delta-vs-sidecar
  metadata lag); live Trino conversion freshness remains an M5/ADR limitation
  (ADR 0008).
