# CI/CD — modular-data-engineering

CI/CD is delivery process, not a functional capability: it has no spec under
`docs/functional/`. Standards live here.

## Current guardrails

- Direct pushes to `main` are blocked (`.git/hooks/pre-push` → `scripts/pre-push.sh`).
  Changes land via branch + PR + merge.
- Multi-ticket delivery uses an integration branch: each completed slice is
  pushed and opened as a PR **into the integration branch** so CI runs per slice;
  the integration branch keeps a draft PR into `main` and is marked ready only
  after every slice's checks and verification evidence are complete. See
  `docs/design/standard/plans.md`.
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
  - `select-tests`: resolves changed files through [`test-map.json`](../../../test-map.json) using `scripts/select_tests.py` and exposes selected `jobs`/`targets`/`matrix` outputs; every test job has `needs: select-tests` and runs only when selected. Trivial docs changes select no jobs; unmatched paths fall back to all jobs.
  - `test-behavior`: dynamic matrix over every selected test file under `tests/behavior/` (including `tests/behavior/service/`); each matrix entry gets its own runner, and service-backed entries start the needed Compose services (`serving`, `streaming`, or `all` for a new unclassified service file). New test files under `tests/behavior/` are discovered automatically.
  - `test-pipeline`: dynamic matrix over every selected test file under `tests/pipeline/`; new test files are discovered automatically.
  - `unit-contract`: explicit unit/contract job
- PR concurrency: workflow group `ci-${{ github.workflow }}-${{ github.ref }}` with `cancel-in-progress: true` cancels any superseded in-progress run for the same PR/branch when a new commit is pushed.

## Non-goals

- Functional acceptance criteria (`AC-N` / `TC-N`) do not live here — see
  `docs/functional/` and `docs/design/standard/testing.md`.
