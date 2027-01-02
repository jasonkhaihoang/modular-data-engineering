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
- Raising a PR is allowed while heavier behavior/service-backed `AC-N` checks
  are pending PR CI when the required services or resources are unavailable
  locally; cheap checks still run locally before the PR. Merge requires every
  required `AC-N` evidence item to pass in CI or the required environment; a
  skipped or unrun check does not count as verification.
- Pre-commit hygiene: `scripts/pre-commit.sh` runs `git diff --cached --check`
  (whitespace/conflict markers); install with `make install-hooks`.
- Static standards gate: `make static-check` runs `scripts/static_check.py`
  (dependency-free rules derived from `CODING_STANDARDS.md`: Python parse +
  platform/domain import boundaries, `AGENTS.md` ≤100-line pointer check,
  tracked-secret hygiene) and `ruff check src scripts tests` (rules in
  `pyproject.toml`, pinned `ruff==0.14.10`). CI job `static-check` runs this on
  every PR (plus manual `workflow_dispatch`) without selecting tests or needing services.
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
  run directly on the Linux runner (no test container or DinD). It triggers on
  `pull_request` and manual `workflow_dispatch` only — no post-merge `push` →
  `main` run, since PR checks already validate the change and duplicate `main`
  runs waste runner capacity. Use `workflow_dispatch` to re-check `main` manually
  when needed. Test jobs restore/create `.venv` through the shared
  `.github/actions/setup-python-env` action and install `.[dev,dbt,streaming]`;
  `static-check` runs on the runner Python with only the pinned `ruff` installed.
  - `select-tests`: resolves changed files through [`test-map.json`](../../../test-map.json) using `scripts/select_tests.py` and exposes selected `jobs`/`targets`/`matrix` outputs; every test job has `needs: select-tests` and runs only when selected. Trivial docs changes select no jobs; unmatched paths fall back to all jobs.
  - `test-behavior`: dynamic matrix of non-service behavior test files (one runner per file) plus one grouped runner per service profile (`serving`, `streaming`, `silo-streaming`, `airflow-silo`, `semantic`). Service-backed files are mapped to a profile in `test-map.json`; each profile gets one runner/stack/seed instead of one per file (`silo-streaming` also builds the streaming image for its container test), and an unprofiled service test fails selection instead of falling back to `services=all`. The semantic profile seeds batch gold + native Iceberg RT tables once (`make streaming-rt` for shipping/finance), generates Cube models + Grafana dashboards, and starts Cube, Superset, `superset-provision` and Grafana before running its selected test files.
  - `test-governance-service`: dedicated governance overlay job selected through `test-governance-service` in `test-map.json` (`GOVERNANCE_SERVICE=1`); `test_governance_service.py` is never added to the generic `test-behavior` matrix. Unrelated/docs-only changes skip it.
  - `test-pipeline`: dynamic matrix over every selected test file under `tests/pipeline/`; new test files are discovered automatically.
  - `unit-contract`: explicit unit/contract job.
  - Shared setup: `unit-contract`, `test-behavior`, `test-governance-service`, and `test-pipeline` use `.github/actions/setup-python-env`, which installs Python 3.11 and restores a cached `.venv` keyed by Python version + `pyproject.toml`; `static-check` keeps runner Python + pinned `ruff` only.
  - `static-check`: always-on lint/coding-standard job (`scripts/static_check.py`
    + `ruff==0.14.10`); no test-selection dependency, app dependencies or services.
- `@claude` mentions: `.github/workflows/claude.yml` runs Claude Code when the repo owner, a member or a collaborator mentions `@claude` in an issue or PR. It needs the Claude GitHub App and the `CLAUDE_CODE_OAUTH_TOKEN` repository secret; it is not a merge gate.
- AI review: `.github/workflows/ai-review.yml` has Claude Code review each PR when it opens ready for review or leaves draft, then posts one comment with a verdict, problems to fix, suggested improvements and the status of each linked-issue criterion.
  - Verdicts: **Ready to merge** (no problems and no unmet criterion), **Changes recommended** (at least one of either), **Could not review** (incomplete or failed, with the reason). The verdict is advice, not a merge gate or a GitHub approval.
  - Later pushes do not re-run it. To get another review, comment `@claude review this PR`. Both paths follow `.github/ai-review.md`; `claude.yml` adds it to Claude's instructions, so it also applies on branches that lack the file.
  - Claude runs with a read-only token and returns structured findings. A separate job runs `scripts/ai_review.py`, which works out the verdict, and posts the comment. PR text and code are treated as material to review, not as instructions.
  - CI test results are evidence. The review waits up to 45 minutes for CI, then `scripts/ci_results.py` gives Claude the state of each job and the run's results file (below). Failed CI means **Changes recommended**. If CI is still running at the limit, was cancelled, never started or has no readable results, the review goes ahead and says so. The comment names the reviewed commit and the CI result.
  - For each criterion, Claude gives the kind of evidence and the full test names. `scripts/ai_review.py` looks them up: a failed test makes it *not met*; a skipped, missing or unnamed test makes a "met" *not verifiable*; a manual check is always *not verifiable*. The comment shows each correction. Whether a test really covers the criterion stays Claude's judgement.
  - A requested review does not wait, and Claude posts it directly, so its statuses are not corrected by the script.
  - Fork PRs are skipped because they get no secrets. The workflow is separate from `ci.yml`, so a slow or failed review cannot affect the tests.
- CI test results: each test job saves the outcome of every test (`scripts/pytest_ci_results.py`), also when tests fail. The last job, `test-results`, combines them (`scripts/combine_test_results.py`) into the `ci-results` artifact and the run page. `test-results-comment` then creates or replaces one PR comment with the same results. It is the only CI job that can write to the PR, runs no repository code and cannot fail CI. The AI review reads the artifact, never the comment, because people can edit comments. Fork PRs get no comment.
- PR concurrency: workflow group `ci-${{ github.workflow }}-${{ github.ref }}` with `cancel-in-progress: true` cancels any superseded in-progress run for the same PR/ref when a new commit is pushed.

## Non-goals

- Functional acceptance criteria (`AC-N` / `TC-N`) do not live here — see
  `docs/functional/` and `docs/design/standard/testing.md`.
