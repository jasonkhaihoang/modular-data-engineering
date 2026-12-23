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

## Ticket #37 — finance silver discrepancy_reason validation

- **Status:** merged into `m4-semantic-layer` via PR #49.
- **Offline/behavior checks:**
  - `tests/unit/test_finance_generate.py`, `tests/unit/test_traceability.py`, `tests/unit/test_docs_references.py`
  - `tests/contract/test_finance_contracts.py`, `tests/contract/test_avro_contracts.py`
  - `tests/behavior/shell/test_finance_generate.py`, `tests/behavior/dbt/test_finance_silver.py`
- **Observed:** focused suite **38 passed**; per-slice PR #49 CI **12/12 checks passed**.
- **AC/TC evidence:** TC-76 tagged; allowed/invalid code-reason combinations, NONE/non-null reason rejection (`invalid_discrepancy_reason`), and existing reject paths covered.
- **Service-backed evidence:** source/generator/silver tests are local temp-Delta; service-platform verification pass follows in the final M4 verification.

## Ticket #40 — shipping RT edge-case hardening

- **Status:** merged into `m4-semantic-layer` (ticket branch `ticket-40`).
- **Offline/behavior checks:**
  - `tests/unit/test_rt_sql.py` — duplicate event dedupe, changed-key scoping, empty/unrelated change window
  - `tests/behavior/streaming/test_streaming_rt.py` — duplicate events do not double-count; empty CDF window leaves Delta RT sink history unchanged
  - `tests/behavior/streaming/test_streaming_rt_job.py` — shipping checkpoint restart, late update and replay idempotency
  - `tests/unit/test_traceability.py`, `tests/unit/test_docs_references.py`
- **Observed:** 12 unit/RT SQL/docs checks pass; shipping RT behavior file 3 passed; both streaming job tests 2 passed; integration unit suite 67 passed.
- **Service-backed evidence:** pending platform stack verification pass for final M4 completion.

## Ticket #41 — platform Ossie validation + deterministic Cube generation + shipping model

- **Status:** committed on `ticket-41` and merged into `m4-semantic-layer`.
- **Converter provenance:** `apache-ossie-cube` (`apache/ossie-converters`, `cube/`)
  pinned at commit `fb84844e4a24c2db009b94573c3584e628661fc1` in `pyproject.toml`;
  recorded in `src/data_platform/semantic/__init__.py` and verified against the
  installed distribution's `direct_url.json` by
  `tests/contract/test_semantic_models.py::test_pinned_converter_commit_is_recorded_and_installed`.
- **Offline/contract checks (no services, no Spark):**
  - `tests/contract/test_semantic_models.py` — shipping Ossie coverage of all 4 gold/RT
    datasets, dimensions, KPI metrics and AI context; missing/unknown/duplicate/broken
    references and malformed/unsupported input fail validation; converter pin.
  - `tests/unit/test_semantic_generation.py` — domain-prefixed views/cubes, env resolution
    (`shipping_dev`/`_test`/`_prod` literal catalogs), metric-to-Ossie-definition mapping,
    no pre-aggregations/caching, byte-stable generation across fresh processes, and
    generation failure before writing Cube models.
  - `tests/unit/test_traceability.py`, `tests/unit/test_docs_references.py`,
    `tests/unit/test_test_map.py` — TC-67/TC-68/TC-69 de-pended, doc references resolve,
    test-map routing selects the semantic tests.
- **Observed:** `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH PYTHONPATH=$PWD/src .venv/bin/python -m pytest tests/unit tests/contract -q` → 132 passed.
  Focused semantic + traceability selection: 62 passed.
  CLI: `PYTHONPATH=$PWD/src .venv/bin/python -m data_platform.semantic generate --domain shipping --env dev --output <tmp>` emits 4 cube files + 4 view files (domain-prefixed) + manifest; unknown domain exits 1 with a clear error.
- **AC-27 evidence:** recorded in `docs/design/domains/shipping.md` §6/§7 and the
  `docs/functional/platform/semantic-layer.md` TC-67/TC-68/TC-69 test references.
- **Service-backed evidence:** not applicable to this slice (offline generation only);
  Cube runtime/pushdown service checks follow in #43.

## Ticket #42 — finance Ossie semantic model and finance semantic views

- **Status:** implemented on `ticket-42`; merged into `m4-semantic-layer` on completion.
- **Domain input:** `semantic/finance/contract.yaml` + five environment-agnostic
  Ossie models covering `gold_lc_exposure`, `gold_portfolio_summary`,
  `gold_document_discrepancies_and_causes` and
  `gold_document_late_presentation_ops_rt`, with domain-prefixed views
  `finance_lc_exposure`, `finance_portfolio_summary`,
  `finance_document_discrepancies`, `finance_discrepancy_causes` and
  `finance_document_late_presentation_ops_rt`.
- **Encoded finance semantic rules:**
  - `finance_document_discrepancies` / `finance_discrepancy_causes` share the same
    cohort metric definitions: `presentation_count = COUNT(*)` (all presentations
    including `NONE`), `discrepancy_count = SUM(CASE WHEN discrepancy_code <> 'NONE' ...)`,
    `discrepancy_rate_pct` with a 0 guard for empty cohorts and bounded to `[0, 100]`.
  - `finance_discrepancy_causes` maps `NONE` to null in its derived
    `discrepancy_code` dimension so cause rows exclude `NONE`; all-`NONE` cohorts
    produce rate 0 and no cause rows.
  - `finance_document_late_presentation_ops_rt` derives
    `shipping_line_responsible` from `discrepancy_reason` (`CARRIER_DELAY` /
    `PORT_DELAY` → true; `SELLER_PROCESS` / `UNKNOWN` / null → false) and
    `requires_buyer_waiver` as always true — neither is stored in the RT queue.
- **Offline/contract checks (no services, no Spark):**
  - `tests/contract/test_semantic_models.py` — finance coverage of all four gold/RT
    datasets, required dimensions, KPI metrics and AI context; missing
    view/dataset/dimension/metric and malformed/unsupported references fail
    validation; utilization zero-safety/bounds; derived RT flags; TC-78 cohort
    rules (NONE denominator, all-NONE cohort, cause reconciliation, allowed
    reasons) evaluated against SQLite over the authored metric SQL.
  - `tests/unit/test_semantic_generation.py` — finance domain-prefixed cubes/views,
    `finance_dev`/`_test`/`_prod` environment resolution, metric/mapping checks,
    no pre-aggregations/caching, byte-stable generation across fresh processes,
    derived RT flags in the generated cube, and malformed/missing finance
    references failing before any Cube model is written.
  - `tests/unit/test_traceability.py` — TC-78 removed from `_PENDING_TC`
    (TC-79 and TC-70..75/77 remain pending).
  - `tests/unit/test_docs_references.py` — documented test references resolve.
- **Observed:**
  - `PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/contract/test_semantic_models.py tests/unit/test_semantic_generation.py tests/unit/test_traceability.py tests/unit/test_docs_references.py -q` → 80 passed.
  - `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/unit tests/contract -q` → 167 passed.
  - CLI: `PYTHONPATH="$PWD/src" .venv/bin/python -m data_platform.semantic generate --domain finance --env dev --output <tmp>` emits 5 domain-prefixed cubes + 5 views + manifest; two fresh-process runs are byte-identical; no `pre_aggregations`/`cache`/`refresh_key` entries; `sql_table` values resolve to `finance_dev.gold.*`.
- **AC-27 evidence:** finance coverage and semantic-rule tests above, the finance
  contract/view inventory in `docs/design/domains/finance.md` §2/§6/§7 and the
  TC-67/TC-78 test references in `docs/functional/platform/semantic-layer.md`
  and `docs/functional/domains/finance.md`.
- **Service-backed evidence:** not applicable to this slice (offline
  validation/generation only); Cube service query verification is completed by
  the #43 runtime slice.
