# CI/CD — modular-data-engineering

CI/CD is delivery process, not a functional capability: it has no spec under
`docs/functional/`. Standards live here.

## Current guardrails

- Direct pushes to `main` are blocked (`.git/hooks/pre-push` → `scripts/pre-push.sh`).
  Changes land via branch + PR + merge.
- `pytest tests/` is the pre-merge gate with the `live` marker registered and
  excluded by default (`--strict-markers -m "not live"`): unit + contract
  logic/static/contract suites, behavior suites against real temporary Delta
  (seam, shell, streaming, dbt), composed pipeline fake-world e2e, AC/TC
  traceability (`tests/unit/test_traceability.py`) and docs/test-reference
  checks (`tests/unit/test_docs_references.py`).
- `pytest tests/live -m live` is the opt-in live gate for UC/Trino/UniForm
  gate/Kafka/Apicurio/Entra/Docker checks; tests skip cleanly when Compose or
  Docker services are down. `make test-live` runs the same command.
- `make run` / `make run-finance` is the real smoke gate (needs Unity Catalog
  for UC registration; set `UNITY_CATALOG_URL=` to skip).
- Hosted CI is not wired yet; when added it must run the same default
  `pytest tests/` and `make run` gates, with the live suite as an optional or
  nightly job when services are available.

## Non-goals

- Functional acceptance criteria (`AC-N` / `TC-N`) do not live here — see
  `docs/functional/` and `docs/design/standard/testing.md`.
