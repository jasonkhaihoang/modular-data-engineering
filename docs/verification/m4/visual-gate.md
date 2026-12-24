# M4 visual gate — thin Superset vs Metabase prototypes (ticket #44)

**Status:** implemented on `ticket-44`; visual review and tool decision recorded
before full dashboards (#45/#46). **Scope:** AC-29 visual-gate portion and the
TC-74 visual-quality review / Metabase fallback-decision portion. The Grafana
RT operations dashboard portion of TC-74 remains pending (#46), and full
Superset/Grafana dashboards remain #45/#46.

## Decision (recorded before full dashboards)

- **Chosen governed KPI tool:** **Superset** (primary governed KPI surface).
- **Metabase:** **prototype-only fallback**; Metabase is not a permanent stack
  dependency (`docker-compose.prototype.yml`, `bi-prototype` profile only).
- **Basis:** implementer visual review of the captured surfaces for **balanced
  clarity and readability**, backed by Cube SQL KPI parity evidence below. This
  report records the implementer decision from the visual review; **no separate
  user approval is claimed** here (if user sign-off is wanted, note it on the
  ticket/PR). There is no invented approval or sign-off.
- **Recorded in canonical docs:** [master architecture](../../design/master/architecture.md)
  §8.1 visual-gate outcome, [semantic-layer spec](../../functional/platform/semantic-layer/README.md)
  §5 decision, and [ADR 0004](../../adr/0004-ossie-first-cube-semantic-layer.md)
  M4 visual-gate validation.

## Thin prototype content (one dashboard per domain)

Both dashboards are described once in versioned domain specs and provisioned
into both tools; charts reference semantic dimensions/metrics only and the
Cube SQL is generated as `MEASURE(<metric>)` over the domain-prefixed view, so
there are **no hand-authored duplicate metric formulas** in either BI tool.

| Domain | Spec | Semantic view(s) | Panels |
|---|---|---|---|
| shipping | [`dashboards/shipping/prototype.yaml`](../../../dashboards/shipping/prototype.yaml) | `shipping_port_performance` | 4 KPI cards (`vessel_calls`, `total_teu`, `avg_dwell_hrs`, `on_time_pct`), port performance table by `locode`, monthly TEU bar by `month` |
| finance | [`dashboards/finance/prototype.yaml`](../../../dashboards/finance/prototype.yaml) | `finance_document_discrepancies`, `finance_discrepancy_causes` | 3 KPI cards (`presentation_count`, `discrepancy_count`, `discrepancy_rate_pct`), discrepancy-rate bar by `doc_type`, cohort table by `doc_type`, non-`NONE` cause table by `doc_type`/`discrepancy_code`/`discrepancy_reason` |

The platform adapters (`src/data_platform/bi/`) generate:
- Superset: physical datasets over the Cube SQL API (`public` schema), adhoc
  metrics `MEASURE(<metric>)`, KPI `big_number_total`, table and
  `echarts_timeseries_bar` charts, and a dashboard whose `json_metadata.positions`
  associates the panels.
- Metabase: Postgres engine connection to the Cube SQL API, native SQL cards
  with the same generated `MEASURE(<metric>)` SQL, human-readable column titles
  and a full-width KPI/table/bar dashboard layout.

## Stack, pins and repeatable provisioning/cleanup

- **Cube:** `cubejs/cube:v1.7.0` (from #43, shared semantic stack).
- **Superset (governed KPI candidate):** `apache/superset:4.1.2` via
  `conf/superset/Dockerfile`, adding pinned `psycopg2-binary==2.9.10` for
  Cube's Postgres-wire SQL API; versioned `conf/superset/superset_config.py`
  (SQLite prototype metadata inside the disposable container, `NullCache`, local
  placeholder admin/secret, no real credentials committed).
- **Metabase (prototype-only fallback):** `metabase/metabase:v0.58.48` with
  embedded H2 metadata in the disposable container.
- **Compose profile:** `docker-compose.prototype.yml` services are opt-in under
  the `bi-prototype` profile; Metabase is absent from `docker-compose.yml` and
  is not a permanent stack dependency. Default host ports `18089` (Superset)
  and `18090` (Metabase); Cube SQL is the only data connection (no Trino
  configuration in the BI services).
- **Evidence-run isolation:** the worktree ran an isolated Compose project
  (`ticket-44-bi`) with alternate host ports (UC `18082`, Trino `18081`, Cube
  REST/GraphQL `14000`, Cube SQL `15433`) so the baseline UC/Trino containers
  on `8081`/`8082` were never touched; Superset (`18089`) and Metabase
  (`18090`) reached Cube internally at `cube:15432`.

Repeatable runbook (default stack ports):

```bash
make semantic-up                 # generate Cube models + UC/Trino/Cube
make bi-prototype-up             # build/start prototype Superset + Metabase
make bi-prototype-provision      # provision both domains into both tools
make bi-prototype-status         # list provisioned dashboards/cards
make bi-prototype-cleanup        # remove prototype containers + scratch volumes
```

Offline rendering and targeted tests need no services:

```bash
scripts/bi_prototype.sh render --json
make test-bi-prototype
```

`scripts/bi_prototype.sh cleanup` removes only the prototype containers
(`compose rm -sf superset metabase`) and any legacy prototype-only scratch
volumes; it never runs `down --volumes` against the semantic stack and never
touches the lake. `COMPOSE_FILE` / `COMPOSE_PROJECT_NAME` can add an isolation
override (as used for the evidence run).

## Evidence: provisioning, KPI parity and observed values

Provisioning command (isolated evidence run, `CUBE_API_URL=http://localhost:14000`,
`CUBE_SQL_PORT=15433`, `METABASE_URL=http://localhost:18090`):

```bash
PYTHONPATH="$PWD/src" .venv/bin/python -m data_platform.bi provision --tool both
```

Observed result: Superset dashboards `http://localhost:18089/superset/dashboard/1/`
(shipping) and `.../2/` (finance); Metabase dashboards
`http://localhost:18090/dashboard/1` (shipping) and `.../2` (finance); each
domain provisioned 6 panels (4 KPI + 2 charts for shipping, 3 KPI + 3 charts
for finance) and rerunning `provision` kept 6 dashcards (idempotent).

Cube SQL API values (semantic KPI queries) vs Trino gold parity and the
displayed BI values:

| Domain KPI | Cube SQL (`MEASURE`) | Trino gold | Superset rendered | Metabase rendered |
|---|---|---|---|---|
| shipping `vessel_calls` | `80.0` | `80` | `80` | `80` |
| shipping `total_teu` | `158.0` | `158` | `158` | `158` |
| shipping `avg_dwell_hrs` | `3097.3611111111` | `3097.3611111111` | `3.1k` (SMART_NUMBER) | `3,097.36` |
| shipping `on_time_pct` | `100.0` | `100.000000` | `100` | `100` |
| finance `presentation_count` | `50.0` | `50` | `50` | `50` |
| finance `discrepancy_count` | `19.0` | `19` | `19` | `19` |
| finance `discrepancy_rate_pct` | `38.0` | `38.0000000000000000` | `38` | `38` |

Supporting slice values observed identically in both tools and Cube SQL:
- Shipping ports: `CNSHA` 9 calls / 19 TEU / 2974.57 dwell / 100 on-time;
  `CNNGB` 8 / 13 / 3527.71 / 100; `USLAX` 7 / 14 / 3461.5 / 100; 15 port rows.
- Finance by document type: `BILL_OF_LADING` 17 presentations / 5 discrepancies /
  29.41%; `INSURANCE` 10 / 4 / 40%; `INVOICE` 9 / 4 / 44.44%; `PACKING_LIST`
  14 / 6 / 42.86%.
- Finance causes (non-`NONE`): 11 cause slices reconcile to 19 discrepancies;
  top slices include `INVOICE`/`MISSING_DOCUMENT`/`SELLER_PROCESS` 3,
  `BILL_OF_LADING`/`MISSING_DOCUMENT`/`UNKNOWN` 3,
  `INSURANCE`/`MISSING_DOCUMENT`/`SELLER_PROCESS` 3.

Metabase card query API output for the KPI cards: `Vessel calls [[80.0]]`,
`Total TEU [[158.0]]`, `Average dwell (hrs) [[3097.3611111111]]`,
`On-time arrivals (%) [[100.0]]`, `Presentations [[50.0]]`,
`Discrepancies [[19.0]]`, `Discrepancy rate (%) [[38.0]]`.

### Screenshots (durable evidence)

Superset shipping:

![Superset shipping port performance prototype](visual-gate/superset-shipping.png)

Superset finance:

![Superset finance document discrepancies prototype](visual-gate/superset-finance.png)

Metabase shipping:

![Metabase shipping port performance prototype](visual-gate/metabase-shipping.png)

Metabase finance:

![Metabase finance document discrepancies prototype](visual-gate/metabase-finance.png)

Raw screenshots: `docs/verification/m4/visual-gate/superset-shipping.png`,
`superset-finance.png`, `metabase-shipping.png`, `metabase-finance.png`.
Screenshots show the live surfaces rendered from Cube SQL API data; the table
below records the values visible in each capture.

## Visual evaluation — balanced clarity and readability

Criteria: balanced clarity (are the KPI values and slice tables easy to scan
without clutter?) and readability (labels, precision, table/chart density,
surfaces usable by a non-author reviewer).

- **Superset observed:** light workspace; compact KPI cards (80 / 158 / 3.1k /
  100 and 50 / 19 / 38) and dense, clean tables. Measure labels are readable
  (`Vessel calls`, `Total TEU`, `Avg dwell (hrs)`, `On-time arrivals (%)`,
  `Presentations`, `Discrepancies`, `Discrepancy rate (%)`) via adhoc metric
  labels. Dimension headers stay technical (`locode`, `doc_type`,
  `discrepancy_code`, `discrepancy_reason`) because API-created chart column
  labels are not configurable through `column_config`; `SMART_NUMBER`
  abbreviates `3097.36` to `3.1k`. Bars sorted chronologically for `month`
  via ECharts x-axis sort; finance rate bars sorted alphabetically by
  `doc_type`. Table cell bars were disabled for readability. Provisioning
  required two Superset API specifics: dashboard slices are associated from
  `json_metadata.positions` (not `position_json` alone), and saved chart
  `query_context` is generated by the frontend on first view (direct
  `/api/v1/chart/<id>/data` returns 400 until then) — charts render on the
  dashboard regardless.
- **Metabase observed:** dark client theme in the headless captures (browser
  `prefers-color-scheme`; not a server setting). Human-readable column titles
  (`Port`, `Vessel calls`, `Total TEU`, `Avg dwell (hrs)`, `On-time arrivals
  (%)`, `Document type`, `Discrepancy code`, `Discrepancy reason`,
  `Presentations`, `Discrepancies`, `Discrepancy rate (%)`) via
  `column_settings`, full-precision values (`3,097.36`), full-width cards and
  a per-card row-count footer. Month bars order chronologically automatically.
  **Material prototype caveat:** Metabase schema sync against the Cube SQL API
  stayed `initial_sync_status=incomplete` (Cube's `information_schema` was not
  enough for Metabase's sync queries), so native SQL cards work and render
  values, but Metabase's table browser/metadata picker would not expose Cube
  views without a sync workaround. Card heights also needed manual sizing to
  avoid whitespace.
- **Balanced outcome:** both surfaces display the same semantic KPI values with
  no duplicated metric formulas; Superset is denser and more dashboard-like for
  governed KPIs, matches ADR 0004's primary surface, and has no schema-sync
  caveat; Metabase has friendlier labels/precision but requires native SQL
  cards and leaves metadata sync incomplete. **Recommendation/decision:
  Superset remains the governed KPI tool; Metabase stays prototype-only as the
  fallback.** No separate user approval is claimed; this is the implementer
  decision from the recorded visual review.

## TC-74 / AC-29 gate evidence and cleanup

- **AC-29 gate portion:** one thin shipping dashboard and one thin finance
  dashboard ran in both Superset and Metabase over the Cube SQL API with the
  same semantic dimensions/metrics and displayed KPI values matching Cube/Trino
  (`80`/`158`/`3097.3611111111`/`100`; `50`/`19`/`38`); prototype provisioning
  and cleanup are repeatable and documented; the visual-quality/Metabase
  fallback decision is recorded above and in the canonical docs. Full
  Superset/Grafana dashboards are #45/#46, so AC-29 remains open overall.
- **TC-74 partial coverage:** the visual-quality review and Metabase fallback
  decision portion is tagged on
  `tests/unit/test_bi_prototype.py::test_visual_gate_decision_artifact_records_review_and_fallback`
  and `tests/unit/test_bi_prototype.py::test_prototype_provisioning_and_cleanup_are_repeatable`;
  TC-74 stays pending in `_PENDING_TC` (as a partial-pending ID) until the full
  dashboard ticket #46 covers the Grafana RT operations dashboard portion.
- **Offline checks (no services):** `tests/unit/test_bi_prototype.py` validates
  the specs, generated Cube SQL (no formulas), Superset/Metabase payloads,
  pinned/opt-in prototype Compose/config, repeatable script/Makefile/selector
  wiring and the decision/screenshot artifacts. Focused selection
  (`tests/unit/test_bi_prototype.py`, `tests/unit/test_traceability.py`,
  `tests/unit/test_docs_references.py`, `tests/unit/test_test_map.py`) →
  **48 passed**; full `tests/unit tests/contract` → **206 passed**;
  `docker compose -f docker-compose.prototype.yml config -q` → exit 0. See
  `docs/verification/m4/README.md` Ticket #44 for exact commands/results.
- **Cleanup status:** the baseline `modular-data-engineering` UC/Trino
  containers on `8081`/`8082` were left untouched; the prototype containers
  (`ticket-44-bi-superset-1`, `ticket-44-bi-metabase-1`) and the isolated
  semantic stack for this worktree were stopped and removed after capture
  (`make bi-prototype-cleanup` + isolated project cleanup); `data/lake` in the
  worktree stays populated (shipping + finance gold/RT inputs) as requested.
- **Risks / limits:** Metabase sync caveat above; Superset API provisioning
  quirks above; prototype SQLite/H2 metadata and placeholder local credentials
  are disposable (no auth boundary; Entra ID stays M5); Cube pushdown query
  latency (~3s) is visible in dashboard loads; full governed dashboards and
  Grafana RT work remain #45/#46.
