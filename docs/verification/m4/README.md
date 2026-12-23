# M4 semantic layer — verification evidence

Durable verification record for M4 tickets #37–#47 and integrated PR #48.
Each completed slice records focused/offline checks and, where the slice touches
services, the service platform state, commands, URLs and observable results.
Service-backed semantic checks must run when the Compose stack is up and skip
cleanly when it is down.

## Evidence formats

Prefer reproducible, text-first evidence over video unless motion itself is the
thing being verified:

- **Command + observed output:** exact test/CLI command and pass/fail output,
  including failing-before/passing-after output for bug fixes.
- **Data/state snapshots:** table row counts, bound/invariant query results,
  UC/Trino metadata, control/checkpoint versions, and JSON/CSV outputs from
  Cube SQL/REST/GraphQL and Trino HTTP queries.
- **Service endpoints and health:** Compose service list/health, URLs, and
  response status for the running platform.
- **Static visual snapshots:** Superset/Grafana dashboard screenshots or PNGs
  saved under `docs/verification/m4/` (or attached to the PR), with the semantic
  query values shown in the record so a reviewer can compare what was rendered
  against the underlying data.
- **Deterministic rerun / replay:** identical output hashes or row snapshots
  across reruns, plus checkpoint/replay outcomes.
- **Artifact links:** PR/issue comments, verification log entries, and any
  published artifact report; keep each slice's record tied to its ticket ID.

## Ticket #40 — shipping RT edge-case hardening

- **Status:** merged into `m4-semantic-layer` (ticket branch `ticket-40`).
- **Offline/behavior checks:**
  - `tests/unit/test_rt_sql.py` — duplicate event dedupe, changed-key scoping, empty/unrelated change window
  - `tests/behavior/streaming/test_streaming_rt.py` — duplicate events do not double-count; empty CDF window leaves Delta RT sink history unchanged
  - `tests/behavior/streaming/test_streaming_rt_job.py` — shipping checkpoint restart, late update and replay idempotency
  - `tests/unit/test_traceability.py`, `tests/unit/test_docs_references.py`
- **Observed:** 12 unit/RT SQL/docs checks pass; shipping RT behavior file 3 passed; both streaming job tests 2 passed; integration unit suite 67 passed.
- **Service-backed evidence:** pending platform stack verification pass for final M4 completion.
