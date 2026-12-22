# CI/CD — modular-data-engineering

CI/CD is delivery process, not a functional capability: it has no spec under
`docs/functional/`. Standards live here.

## Current guardrails

- Direct pushes to `main` are blocked (`.git/hooks/pre-push` → `scripts/pre-push.sh`).
  Changes land via branch + PR + merge.
- Pre-commit hygiene: `scripts/pre-commit.sh` runs `git diff --cached --check`
  (whitespace/conflict markers); install with `make install-hooks`.
- `pytest tests/` is the pre-merge gate with `service` and `live` markers
  registered and default excluding only `live` (`--strict-markers -m "not live"`):
  unit + contract logic/static/contract suites, behavior suites against real
  temporary Delta (seam, shell, streaming, dbt), composed pipeline behavior
  e2e, service-backed tests (which skip cleanly when Compose/Docker services
  are down), AC/TC traceability (`tests/unit/test_traceability.py`) and
  docs/test-reference checks (`tests/unit/test_docs_references.py`).
- `pytest tests/behavior/service -m service` (`make test-service`) runs the
  service-backed behavior gate for real pinned internal services (UC/Trino/
  UniForm gate/Kafka/Apicurio/Entra-Docker auth) with services up. `live`
  remains reserved for future real external/production services.
- `make run-shipping` / `make run-finance` is the real smoke gate (needs Unity
  Catalog for UC registration; set `UNITY_CATALOG_URL=` to skip).
- Local macOS parity: `Dockerfile.test` + `make test-container` runs the default
  non-service suite in a plain Linux container on Docker Desktop (no Docker
  daemon inside, no socket, no DinD). Service-backed tests run on the host
  against Docker Desktop service containers (pre-pull images once; UC, Trino,
  Kafka, Apicurio).
- Hosted CI lives in `.github/workflows/ci.yml` on `ubuntu-latest` workers; tests
  run directly on the Linux runner (no test container or DinD). Each job creates
  `.venv` (matching local `make` defaults) and installs `.[dev,dbt,streaming]`
  (streaming job uses `.[dev,streaming]`).
  - parallel `unit-contract`, `behavior-shell-streaming`, `behavior-dbt`, `pipeline`
  - `behavior-service-serving`: Compose `unitycatalog` + `trino`, seed `make run-shipping`/`make run-finance`, then host `pytest tests/behavior/service/test_{uc,trino,uniform_gate,serving_auth}.py -m service`
  - `behavior-service-streaming`: Compose `kafka` + `apicurio`, then host `pytest tests/behavior/service/test_{kafka_cdc,avro_registry}.py -m service`

## Non-goals

- Functional acceptance criteria (`AC-N` / `TC-N`) do not live here — see
  `docs/functional/` and `docs/design/standard/testing.md`.
