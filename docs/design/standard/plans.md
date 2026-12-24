# Plans and workflow — modular-data-engineering

## Implementation plans

Plans are the implementer's build plan: build order, worktrees, per-AC
verification. Approval-relevant scaffolding/topology decisions go in the ticket
body or design doc, not the plan.

- Keep ephemeral implementation plans in a dedicated plans folder, separate
  from canonical docs under `docs/design`.
- For multi-ticket work, use one integration branch and one branch per
  ticket/slice. Each slice branches from the integration branch and merges the
  current integration tip before reporting done.
- Push each finished slice branch and open a PR **into the integration branch**
  so CI validates the slice in isolation; merge only after its checks pass.
  Cheap/local checks run before opening the PR; heavier behavior/service checks
  that need CI resources may be verified by PR CI and must be green before
  merge.
- Keep a draft PR from the integration branch to `main` with closing references
  for the parent and slice tickets. Mark it ready only when all slices are
  verified; direct pushes to `main` remain blocked.
- Record verification evidence per slice in the milestone verification log
  (`docs/verification/<milestone>/README.md`) and comment the evidence on the
  ticket issue. For service-backed slices, start the Compose service platform
  and record commands, URLs, observable counts/responses, and screenshots where
  useful; service-down checks must skip cleanly. Update the integrated PR
  Evidence section from these records before marking ready.

## Worktree environment and Compose isolation

- After creating a linked worktree, run `scripts/worktree-setup.sh` (or
  `make worktree-setup`). It links the main checkout's `.venv` into the
  worktree and verifies the interpreter; it never overwrites an existing
  `.venv` and never starts services.
- The shared `.venv` is editable-installed from the main checkout, so use
  `make` targets (the Makefile exports `<worktree>/src` on `PYTHONPATH`) or set
  `PYTHONPATH="$PWD/src"` for direct Python commands. A fresh worktree should
  otherwise be treated as read-only with respect to `.venv`.
- Use `make` targets or `scripts/worktree-compose.sh` for Compose; never run
  the base Compose project directly from a ticket worktree. The wrapper sets a
  unique `COMPOSE_PROJECT_NAME` (`mde-wt-<worktree>`) and injects
  `docker-compose.worktree.yml`, which replaces the host ports with isolated
  defaults: UC `18082`, Trino `18081`, Cube `14000`/`15433`, Superset `28088`,
  Grafana `13000`, Spark Thrift `11000`, Kafka `19092`, Apicurio `18084`,
  Debezium `18083`, OLTP `15434`/`15435`, Airflow `18080`, prototype Metabase
  `28090`. Override via `WORKTREE_*_PORT` env vars if needed.
- **Single shared-stack resource budget:** the local Docker Desktop target is
  4 vCPU / 6 GB RAM, which fits one active service stack plus at most one
  Spark-heavy job, not one stack per worktree. The wrapper refuses to start a
  second heavy stack while another stack is running (`ALLOW_CONCURRENT_STACKS=1`
  is an explicit emergency override only). Worktrees may run offline/temp-Delta
  tests concurrently, but serialize service-backed and Spark-heavy implementers
  one at a time; stop the active stack before switching worktrees.

## Tooling

Keep workflows tool-agnostic; any specific tool is optional, never required.
