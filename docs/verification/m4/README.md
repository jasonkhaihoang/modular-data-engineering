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
  `docs/functional/platform/semantic-layer/README.md` TC-67/TC-68/TC-69 test references.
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
    `PORT_DELAY` → true; `SELLER_PROCESS` / `UNKNOWN` / null → false). The
    always-true `requires_buyer_waiver` flag was removed as redundant: the
    queue filter already implies every row requires buyer waiver; neither value
    is stored in the RT queue.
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
  TC-67/TC-78 test references in `docs/functional/platform/semantic-layer/README.md`
  and `docs/functional/domains/finance/README.md`.
- **Service-backed evidence:** not applicable to this slice (offline
  validation/generation only); Cube service query verification is completed by
  the #43 runtime slice.

## Ticket #43 — Cube runtime in local stack + Trino pushdown and read-only verification

- **Status:** implemented on `ticket-43`; merges into `m4-semantic-layer` on completion.
- **Runtime wiring:** pinned `cubejs/cube:v1.7.0` service in `docker-compose.yml`
  (REST/GraphQL `4000`, SQL/Postgres wire `15432`), generated models mounted
  read-only from `build/cube/model` (`make semantic-models` / `make semantic-up` /
  `scripts/start_cube.sh`; 9 domain-prefixed views + 9 cubes for `shipping_dev` +
  `finance_dev` generated from `semantic/<domain>/`, build artifacts never
  committed). One read-only Trino connection (`CUBEJS_DB_TYPE=trino`,
  `shipping_dev` default catalog, fully qualified `sql_table` names for both
  catalogs); `conf/cube.js` forces `cache: 'no-cache'` on every REST/GraphQL/SQL
  query and disables background cache renewal; no pre-aggregations are generated
  or loaded.
- **Offline/contract checks (no services, no Spark):**
  - `tests/unit/test_semantic_runtime.py` — Cube image pinned ≥ 1.7, REST/GraphQL
    + SQL ports, read-only generated-model mount, `conf/cube.js` no-cache rewrite,
    one read-only Trino connection, caching/pre-aggregation flags disabled, shared
    model output carries shipping + finance domain-prefixed files.
  - `tests/unit/test_test_map.py` — `tests/behavior/service/test_cube_semantic.py`
    selects `behavior-service-semantic` with `services: semantic` and `-m service`.
  - `tests/unit/test_traceability.py` — TC-70/TC-71/TC-72 de-pended now that tagged
    service tests exist; TC-75 remains pending (dashboard services absent); TC-78
    remains covered.
  - `tests/unit/test_docs_references.py` — TC-70/71/72/78 documented test
    references resolve.
- **Observed offline:** `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/unit tests/contract -q` → **182 passed**
  (final count after merging the `m4-semantic-layer` tip with #38 finance batch gold; focused semantic + test-map + traceability + docs run included the new tests).
  `docker compose config` → exit 0; cube service resolved with read-only
  `build/cube/model` + `conf/cube.js` mounts.
- **Service-backed checks (Compose UC/Trino/Cube up, seeded `make run-shipping`/`make run-finance`, models generated):**
  - Command: `JAVA_HOME=... PATH=... PYTHONPATH="$PWD/src" TRINO_URL=http://localhost:18081 UNITY_CATALOG_URL=http://localhost:18082 CUBE_API_URL=http://localhost:4000 .venv/bin/python -m pytest tests/behavior/service/test_cube_semantic.py -m service -q`
    (alternate host ports used for an isolated worktree stack against the same
    pinned Compose services; CI uses the default `8081`/`8082`/`4000`/`15432`).
  - Result: **8 passed**. Rerun after merging the `m4-semantic-layer` tip (#38
    batch gold; `make run-finance` populated `finance_dev.gold.document_discrepancies_and_causes`
    with 50 rows, exercised by the TC-78 service test) → **8 passed**.
  - Tests tagged TC-70/TC-71/TC-72/TC-78 cover:
    - TC-70 model load (`/cubejs-api/v1/meta` lists all 9 domain-prefixed views +
      9 cubes, zero pre-aggregations), and SQL/REST/GraphQL KPI parity vs Trino for
      shipping gold (`port_performance` by locode; voyage/container totals), finance
      gold (`finance_lc_exposure`, `finance_portfolio_summary`), and both `*_rt`
      products (`shipping_port_performance_rt`, `finance_document_late_presentation_ops_rt`).
    - TC-71 `/cubejs-api/v1/sql` preview compiles `FROM shipping_dev.gold.port_performance`
      and `FROM finance_dev.gold.portfolio_summary` with `preAggregations: []` and
      `external: false`; updating a native Iceberg RT row is visible on the next
      Cube REST, SQL and GraphQL query (no stale cache; `conf/cube.js` no-cache rewrite).
    - TC-72 Cube SQL API rejects `CREATE/INSERT/UPDATE/DELETE/DROP/CREATE VIEW`
      with `Unsupported Error: Unsupported query type` / table error; Cube metadata
      has no pre-aggregations; Delta log versions and UC table listings are unchanged.
    - TC-78 finance discrepancy views match Trino per `doc_type` (REST + SQL), the
      cause view shares the cohort denominator, cause slices exclude `NONE` and keep
      only allowed `discrepancy_code`/`discrepancy_reason` pairs, reconcile to the
      overall discrepancy count/rate, and an all-`NONE` cohort has rate 0 with no
      cause rows.
  - **Skip behavior:** stopping the Compose services and rerunning
    `pytest tests/behavior/service/test_cube_semantic.py -m service -q` → **8 skipped**
    (explicit Cube/Trino/UC unavailable skips; no Spark/Java startup, offline suite
    stays fast).
- **AC-28 evidence:** model load + pushdown/no-cache freshness + SQL/REST/GraphQL
  KPI parity including `*_rt` + read-only boundary + finance semantic-view edge
  queries above; Cube SQL preview compiled SQL targets Trino read-only catalogs;
  `conf/cube.js` forces `cache: no-cache`; TC-70/71/72/78 test references recorded
  in `docs/functional/platform/semantic-layer/README.md` and `docs/functional/domains/finance/README.md`.
- **TC-75 backend portion:** complete for the Cube backend slice (pinned Compose
  service, generation/mount wiring, service-backed semantic tests run when services
  are up and skip cleanly when down, offline semantic tests service-free). TC-75
  stays pending because Superset/Grafana dashboard services and provisioning
  (#44–#46) are not present yet.

## Ticket #44 — BI visual gate: thin Superset vs Metabase prototypes

- **Status:** implemented on `ticket-44`; merges into `m4-semantic-layer` on completion.
- **Deliverables:** thin shipping (`shipping_port_performance`) and finance
  (`finance_document_discrepancies` / `finance_discrepancy_causes`) prototype
  dashboards described once in semantic terms under `dashboards/<domain>/prototype.yaml`
  and provisioned into Superset and Metabase over Cube's SQL API (Postgres wire)
  with no duplicated metric formulas; pin-versioned prototype-only services in
  `docker-compose.prototype.yml` (`bi-prototype` profile: Superset
  `apache/superset:4.1.2` + pinned `psycopg2-binary==2.9.10` via
  `conf/superset/Dockerfile`, Metabase `metabase/metabase:v0.58.48`); platform
  adapters/CLI in `src/data_platform/bi/` (`python -m data_platform.bi
  render|provision|status`); repeatable lifecycle/provisioning/cleanup via
  `scripts/bi_prototype.sh` and Makefile targets
  `bi-prototype-up|provision|status|down|cleanup`; versioned
  `conf/superset/superset_config.py`.
- **Decision recorded:** see
  [`docs/verification/m4/visual-gate.md`](visual-gate.md). **Superset remains the
  governed KPI tool; Metabase stays prototype-only as the fallback** (not a
  permanent stack dependency). Implementer decision from the recorded visual
  review; no separate user approval is claimed. Recorded in
  `docs/design/master/architecture.md` §8.1, `docs/functional/platform/semantic-layer/README.md`
  §5/TC-74, and `docs/adr/0004-ossie-first-cube-semantic-layer.md`.
- **Service-backed evidence (isolated project `ticket-44-bi`, alternate host
  ports; baseline UC/Trino on 8081/8082 untouched):** both prototype dashboards
  rendered real data in both tools; Cube SQL KPI values matched Trino gold
  (`shipping`: 80 vessel calls, 158 TEU, 3097.3611111111 avg dwell, 100 on-time;
  `finance`: 50 presentations, 19 discrepancies, 38% rate) and matched the
  rendered Superset/Metabase surfaces (screenshots under
  `docs/verification/m4/visual-gate/`: `superset-shipping.png`,
  `superset-finance.png`, `metabase-shipping.png`, `metabase-finance.png`).
  Provisioning was idempotent on rerun (6 panels/cards per domain).
- **Offline/contract checks (no services):**
  - `tests/unit/test_bi_prototype.py` — prototype spec validation (semantic
    members only, unknown metric/view/dimension/filter/order/label rejection),
    generated Cube SQL contains only `MEASURE(<metric>)` and no metric formula
    tokens, Superset/Metabase payloads over `cube:15432` (no Trino, no
    duplicate formulas), prototype Compose pins/profile/ports and Metabase
    prototype-only placement, repeatable script/Makefile/selector wiring, and
    recorded visual-gate decision/screenshots.
  - `tests/unit/test_traceability.py` — TC-74 tagged only for the visual-gate
    portion and kept pending as partial-pending (`_PARTIAL_PENDING_TC`) until
    #46 covers Grafana; TC-73/TC-75 and other tickets' pending metadata unchanged.
  - `tests/unit/test_docs_references.py`, `tests/unit/test_test_map.py` —
    documented TC-74 test references resolve; new `platform-bi-prototype`
    selector rule routes the specs/config/CLI paths to the new unit test.
- **Observed (offline):**
  - `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/unit/test_bi_prototype.py tests/unit/test_traceability.py tests/unit/test_docs_references.py tests/unit/test_test_map.py -q` → **48 passed**.
  - `JAVA_HOME=... PATH=... PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/unit tests/contract -q` → **206 passed**.
  - `docker compose -f docker-compose.prototype.yml config -q` → exit 0; merged
    `docker-compose.yml` + `docker-compose.prototype.yml` + isolation override
    config → exit 0.
- **AC-29/TC-74 gate evidence:** one thin dashboard per domain ran in both
  Superset and Metabase via Cube SQL API with displayed semantic KPI values and
  no duplicated formulas; repeatable provisioning/cleanup documented; visual
  comparison reviewed and decision recorded. TC-74 is partial-pending (visual
  gate portion covered; Grafana RT portion is #46); AC-29 remains pending until
  full Superset/Grafana dashboards (#45/#46).
- **Cleanup:** prototype containers and isolated semantic stack for the worktree
  stopped/removed after capture; baseline UC/Trino on 8081/8082 untouched;
  `data/lake` left populated; screenshots retained under
  `docs/verification/m4/visual-gate/`.

## Ticket #45 — governed Superset KPI dashboards and provisioning

- **Status:** implemented on `ticket-45`; merges into `m4-semantic-layer` on completion.
- **Deliverables:**
  - Versioned governed dashboard specs `dashboards/shipping/governed.yaml` and
    `dashboards/finance/governed.yaml` covering every semantic view in each
    domain contract (7 dashboards, 39 charts: port performance, voyage
    economics, container journeys, shipping RT, finance exposure/portfolio,
    document discrepancies/causes, finance late-presentation ops). Every chart
    references semantic dimensions and `MEASURE(<metric>)` only; no
    hand-authored metric formulas.
  - `src/data_platform/bi/`: governed spec loading/validation in `spec.py`
    (required readable labels, unique dashboard/chart titles, complete semantic
    contract view coverage), governed source-kind slugs/UUIDs in the Superset
    payloads, and CLI `render/provision --kind governed` (governed default tool
    is Superset).
  - Permanent stack wiring in `docker-compose.yml`: pinned `superset` service
    (`mde-superset:local`, `apache/superset:4.1.2` + `psycopg2-binary==2.9.10`,
    host port `18088`) and one-shot `superset-provision` service using
    `conf/provision/Dockerfile` (`python:3.11-slim` + pinned
    `PyYAML==6.0.2`/`sqlglot==30.41.0`) that idempotently imports the versioned
    governed specs at startup. `make semantic-up` starts both and
    `make bi-governed-render`/`bi-governed-provision` support local iteration.
  - Tests: `tests/unit/test_bi_governed.py` (specs/coverage/labels, negative
    validation, payloads, CLI, startup wiring), `tests/behavior/service/test_superset_governed_dashboards.py`
    (`@pytest.mark.tc("TC-73")`: idempotent provisioning + chart params semantic
    SQL, Cube SQL/Trino/gold value parity; skips cleanly when services are
    down). TC-73 removed from pending sets; TC-74/TC-75 remain pending.
- **Offline/contract checks:**
  - `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/unit tests/contract -q` → **211 passed** (after merge with integration tip).
  - Focused: `tests/unit/test_bi_governed.py tests/unit/test_bi_prototype.py tests/unit/test_traceability.py tests/unit/test_docs_references.py tests/unit/test_test_map.py -q` → **53 passed**.
  - `docker compose config -q` → exit 0; `python -m data_platform.bi render --kind governed --json` → both domains, 7 dashboards, semantic SQL only.
- **Service-backed evidence (TC-73):**
  - Superset governed service on host port `18088` (image build + configured
    Cube SQL API datasource) against the baseline Cube/Trino/UC stack:
    `SUPERSET_URL=http://localhost:18088 CUBE_API_URL=http://localhost:4000 TRINO_URL=http://localhost:8081 UNITY_CATALOG_URL=http://localhost:8082 PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/behavior/service/test_superset_governed_dashboards.py -m service -q`
    → **2 passed** (71.59s): provisioning twice returned identical dashboard
    IDs/chart lists with unique governed slugs/charts; chart params contain
    semantic `MEASURE(...)` only; Cube SQL KPIs matched Trino gold
    (`shipping_port_performance` vessel calls and finance discrepancy cohort
    counts/rate by doc type).
  - Skip behavior: rerunning the same command with
    `SUPERSET_URL=http://localhost:9` → **2 skipped** with
    `Superset not reachable at http://localhost:9` in 0.05s.
  - Startup provisioning command (`mde-bi-provision:local`, same mounts/env as
    `superset-provision`) → exit 0, reports 7 governed dashboards and 39 charts
    provisioned idempotently.
- **AC-29 / TC-73 evidence:** versioned governed dashboards provisioned through
  Cube's SQL API only, idempotent reprovisioning verified live and by payload
  tests, Cube/Trino/gold value parity verified, startup wiring tested; AC-29
  remains pending overall in traceability until #46/#47 complete the M4
  surface and close-out.
- **Cleanup:** temporary Superset container/volume and provisioning image were
  used for isolated verification; baseline UC/Trino/Cube left running on their
  default ports; no production `data/lake/` mutation from dashboard tests.

## Ticket #46 — Grafana RT operations dashboards and provisioning

- **Status:** implemented on `ticket-46`; merges into `m4-semantic-layer` on completion.
- **Deliverables:**
  - Versioned RT specs `dashboards/shipping/operations_rt.yaml` and
    `dashboards/finance/operations_rt.yaml` for
    `shipping_port_performance_rt` and
    `finance_document_late_presentation_ops_rt` (shipping port operations;
    finance late-presentation queue with derived `shipping_line_responsible`).
    Every chart is semantic `MEASURE(...)` only.
  - `src/data_platform/bi/grafana.py`: deterministic Grafana dashboard JSON
    renderer (stat/table/barchart panels, all targets Cube SQL API datasource
    `cube-sql` type postgres) and `write_grafana_dashboards` atomic writer.
    CLI `render-grafana` and `render --kind rt`; `spec.py` adds
    `operations_rt.yaml` loading (`source_kind="rt"`).
  - Versioned Grafana provisioning files:
    `conf/grafana/provisioning/datasources/cube.yml` (Postgres-wire
    `cube:15432`, `uid: cube-sql`, editable false) and
    `conf/grafana/provisioning/dashboards/dashboards.yml` (file provider over
    `/var/lib/grafana/dashboards`). Permanent `grafana` service pinned to
    `grafana/grafana:11.6.0` in `docker-compose.yml`; `make semantic-up` runs
    `bi-grafana-dashboards` before starting Grafana so dashboard JSON is loaded
    at startup.
  - Semantic bug fixed while exercising the live dashboard: the finance RT
    model's `requires_buyer_waiver` expression `true` compiled to a column
    reference (`table.true`) in Cube SQL; the always-true derived flag was
    subsequently removed as redundant (every queue row already implies buyer
    waiver), leaving `shipping_line_responsible` as the only derived product
    rule.
  - Tests: `tests/unit/test_bi_grafana.py` (RT specs, deterministic rendering,
    semantic-only SQL, negative validation, CLI, Compose/provisioning wiring)
    and `tests/behavior/service/test_grafana_rt_dashboards.py`
    (`@pytest.mark.tc("TC-74")`: versioned Grafana provisioning/datasource
    assertions, RT parity vs Cube/Trino + derived flags, idempotent file
    re-render; skips cleanly when Grafana is down). TC-74 removed from pending
    sets; TC-75 remains pending for #47 close-out.
- **Offline/contract checks:**
  - `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/unit tests/contract -q` → **217 passed**.
  - Focused: `tests/unit/test_bi_grafana.py tests/unit/test_bi_governed.py tests/unit/test_bi_prototype.py tests/unit/test_traceability.py tests/unit/test_docs_references.py tests/unit/test_test_map.py -q` → **59 passed**.
  - `docker compose config -q` → exit 0; `python -m data_platform.bi render --kind rt --json` and `render-grafana` emit both domain dashboards.
- **Service-backed evidence (TC-74):**
  - Grafana 11.6.0 with versioned provisioning mounts against the baseline
    Cube/Trino/UC stack:
    `JAVA_HOME=... PATH=... GRAFANA_URL=http://localhost:3000 CUBE_API_URL=http://localhost:4000 TRINO_URL=http://localhost:8081 UNITY_CATALOG_URL=http://localhost:8082 PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/behavior/service/test_grafana_rt_dashboards.py -m service -q`
    → **2 passed** (15.65s): both RT dashboards provisioned with one entry each;
    every panel target uses `cube-sql` Postgres datasource and semantic SQL;
    Grafana datasource is Cube `cube:15432` (no Trino); shipping RT vessel calls
    and finance late-presentation counts/amounts + derived responsibility/waiver
    flags matched Cube/Trino native Iceberg seed tables.
  - Skip behavior: same command with `GRAFANA_URL=http://localhost:9` →
    **2 skipped** (`Grafana not reachable at http://localhost:9`) in 0.04s.
- **AC-29 / TC-74 evidence:** Grafana RT operations dashboards are versioned,
  provisioned at startup from deterministic rendered JSON, query Cube SQL API
  only, and match Cube/Trino RT data including semantic-derived flags; visual-
  gate/fallback decision remains covered by #44. AC-29 stays pending in
  traceability until #47 closes out M4.
- **Cleanup:** standalone verification Grafana container removed; baseline
  Cube/Trino/UC left on default ports; no production `data/lake/` mutation from
  dashboard tests (the service fixture seeds and drops only absent RT tables).

## Ticket #47 — M4 semantic stack runbook + end-to-end verification

- **Status:** implemented on `ticket-47`; merges into `m4-semantic-layer` on completion.
- **Runbook:** `docs/runbooks/m4-semantic-stack.md` covers prerequisites, local
  Cube/Grafana generation (`make semantic-models`, `make bi-grafana-dashboards`,
  `render --kind governed|rt`, `render-grafana`), `make semantic-up` services
  and ports (UC `8082`, Trino `8081`, Cube REST `4000`/SQL `15432`, Superset
  `18088`, Grafana `3000`), Superset startup provisioning and Grafana file
  provisioning, governed/RT dashboard inventory, offline/service/skip
  verification commands, visual-gate reproduction/cleanup
  (`bi-prototype-up/provision/status/cleanup`), stop commands, and known M5
  limits (Entra ID OIDC/token propagation and MinIO credential vending are not
  faked locally). `docs/REPO_MAP.md` and the architecture link the runbook.
- **Traceability close-out:** `tests/unit/test_traceability.py` now has empty
  `_PENDING_AC`, `_PENDING_TC` and `_PARTIAL_PENDING_TC`; AC-27..AC-30 are cited
  by the design docs and test-covered TC-67..TC-80 carry `@pytest.mark.tc(...)`
  metadata. Added `tests/unit/test_semantic_stack.py` and
  `tests/behavior/service/test_semantic_stack.py` (`@pytest.mark.tc("TC-75")`).
  `docs/functional/platform/semantic-layer/README.md` TC-75 references the new tests;
  M4 is marked `done` in `docs/roadmap/roadmap.md` (#37–#47).
- **Clean local stack run:**
  - `make semantic-up` regenerated both domains' Cube models and Grafana JSON
    and started `unitycatalog`, `trino`, `cube`, `superset`,
    `superset-provision` and `grafana`; Compose reported all long-running
    services healthy and `superset-provision` exited **0** after provisioning
    7 governed dashboards / 39 charts. Endpoints observed: Cube `/readyz` →
    `{"health":"HEALTH"}`, Superset `/health` → `OK`, Grafana `/api/health` →
    `{"database":"ok","version":"11.6.0"}`, Grafana search listed
    `shipping-rt-operations` and `finance-rt-operations`.
- **Offline/contract verification (all 220 passed):**
  - `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/unit tests/contract -q` → **220 passed** (14.35s), including Ossie validation/generation, BI governed/RT/Grafana payloads and wiring, TC-75 static checks, traceability, docs references and test-map routing.
  - Focused TC-75/traceability selection (`tests/unit/test_semantic_stack.py`,
    `tests/unit/test_traceability.py`, `tests/unit/test_docs_references.py`,
    `tests/unit/test_test_map.py`, `tests/unit/test_bi_grafana.py`,
    `tests/unit/test_bi_governed.py`) → **38 passed**.
- **Service-backed semantic verification (13 passed):**
  - `JAVA_HOME=... PATH=... CUBE_API_URL=http://localhost:4000 TRINO_URL=http://localhost:8081 UNITY_CATALOG_URL=http://localhost:8082 SUPERSET_URL=http://localhost:18088 GRAFANA_URL=http://localhost:3000 PYTHONPATH="$PWD/src" .venv/bin/python -m pytest tests/behavior/service/test_cube_semantic.py tests/behavior/service/test_superset_governed_dashboards.py tests/behavior/service/test_grafana_rt_dashboards.py tests/behavior/service/test_semantic_stack.py -m service -q -rs` → **13 passed** (148.98s). This covered Cube model load/pushdown/no-cache parity/read-only boundary/finance edge cohorts, governed Superset provisioning + KPI parity, Grafana RT provisioning + Cube/Trino parity + derived flags, and TC-75 health/dashboard checks.
  - Explicit skip check: same command with all endpoints set to `http://localhost:9` → **13 skipped** in **0.05s** (every test reported the unreachable service).
  - No batch lake mutation: SHA-256 snapshot over `data/lake/shipping` + `data/lake/finance` files was identical before and after service verification (`b4020f3c402e05cf8fb1a356528e0a6567cc1251`); no `*_rt` directories remained after the transient service fixtures. Production batch tables were read-only.
- **AC-27..AC-30 / TC-67..TC-80 evidence:** all M4 ACs are mapped in design and covered by tagged TCs; TC-75 and AC-30 evidence is this clean stack run, the offline/runbook checks and the full service-backed semantic suite; M4 roadmap entry is `done`.
- **M5 boundary:** local auth remains placeholder Cube JWT / Superset/Grafana admin, Entra ID OIDC/token propagation and MinIO credential vending stay env-driven/M5 as documented in the runbook.
