# M4 semantic layer — verification evidence

Durable verification record for M4 tickets #37–#47 and integrated PR #48.
Each completed slice records focused/offline checks and, where the slice touches
services, the service platform state, commands, URLs and observable results.
Service-backed semantic checks must run when the Compose stack is up and skip
cleanly when it is down.

## Ticket #40 — shipping RT edge-case hardening

- **Status:** merged into `m4-semantic-layer` (ticket branch `ticket-40`).
- **Offline/behavior checks:**
  - `tests/unit/test_rt_sql.py` — duplicate event dedupe, changed-key scoping, empty/unrelated change window
  - `tests/behavior/streaming/test_streaming_rt.py` — duplicate events do not double-count; empty CDF window leaves Delta RT sink history unchanged
  - `tests/behavior/streaming/test_streaming_rt_job.py` — shipping checkpoint restart, late update and replay idempotency
  - `tests/unit/test_traceability.py`, `tests/unit/test_docs_references.py`
- **Observed:** 12 unit/RT SQL/docs checks pass; shipping RT behavior file 3 passed; both streaming job tests 2 passed; integration unit suite 67 passed.
- **Service-backed evidence:** pending platform stack verification pass for final M4 completion.
