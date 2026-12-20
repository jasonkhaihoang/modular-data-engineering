# CI/CD — modular-data-engineering

CI/CD is delivery process, not a functional capability: it has no spec under
`docs/functional/`. Standards live here.

## Current guardrails

- Direct pushes to `main` are blocked (`.git/hooks/pre-push` → `scripts/pre-push.sh`).
  Changes land via branch + PR + merge.
- `pytest tests/` is the pre-merge gate: unit/shell altitudes, fake-world e2e,
  contract schema validation, AC/TC traceability (`tests/unit/test_traceability.py`),
  and live UC/Trino checks (skipped when Compose services are down).
- `make run` is the real smoke gate (needs Unity Catalog for UC registration;
  set `UNITY_CATALOG_URL=` to skip).
- Hosted CI is not wired yet; when added it must run the same `pytest tests/` and
  `make run` gates.

## Non-goals

- Functional acceptance criteria (`AC-N` / `TC-N`) do not live here — see
  `docs/functional/` and `docs/design/standard/testing.md`.
