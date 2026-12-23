# M4 semantic layer — implementation build plan

Ephemeral implementer plan. Canonical design: [master architecture](../design/master/architecture.md),
[semantic-layer spec](../functional/platform/semantic-layer.md), and domain designs.
Tickets: GitHub #36 (parent), #37–#47. Delivery: one integrated PR.

## Build order and worktrees

| Order | Ticket | Worktree / branch | Blocked by |
|---|---|---|---|
| 1 | #37 Finance silver `discrepancy_reason` | `.worktrees/ticket-37` / `ticket-37` | — |
| 1 | #40 Shipping RT edge cases | `.worktrees/ticket-40` / `ticket-40` | — |
| 1 | #41 Ossie validation + generation + shipping model | `.worktrees/ticket-41` / `ticket-41` | — |
| 2 | #38 Finance batch discrepancy fact | `.worktrees/ticket-38` / `ticket-38` | #37 |
| 2 | #39 Finance RT late-presentation queue | `.worktrees/ticket-39` / `ticket-39` | #37 |
| 3 | #42 Finance Ossie model + views | `.worktrees/ticket-42` / `ticket-42` | #38, #39, #41 |
| 4 | #43 Cube runtime + pushdown/read-only tests | `.worktrees/ticket-43` / `ticket-43` | #41, #42 |
| 5 | #44 Superset vs Metabase visual gate | `.worktrees/ticket-44` / `ticket-44` | #43 |
| 6 | #45 Superset KPI dashboards | `.worktrees/ticket-45` / `ticket-45` | #44 |
| 6 | #46 Grafana RT ops dashboards | `.worktrees/ticket-46` / `ticket-46` | #44 |
| 7 | #47 Runbook + end-to-end verification | `.worktrees/ticket-47` / `ticket-47` | #45, #46 |

Each implementer confirms its worktree is based on `m4-semantic-layer`, implements the
ticket via TDD, tags tests with `@pytest.mark.tc("TC-N")`, removes completed IDs from
`_PENDING_TC`, commits on its ticket branch, and merges the current integration tip
before reporting done. Merge completed ticket branches into `m4-semantic-layer`;
advance only tickets whose blockers are merged.

## Per-AC verification

- **AC-2 / TC-76:** finance source → bronze → silver tests show valid reason combos kept,
  invalid/non-null/`NONE` reason quarantined as `invalid_discrepancy_reason`, existing
  reject paths unchanged; source/CDC contract tests green.
- **AC-18 / AC-19 / TC-77:** finance gold fact has one row per `presentation_id`, includes
  `NONE`/null reason, dedupes duplicates, rate bounds and UTC month edges; contract,
  pipeline/verify, UC/Trino parity green; old aggregate retired.
- **AC-23 / AC-25 / TC-79:** finance RT ops queue filters to `BILL_OF_LADING` +
  `LATE_PRESENTATION`, updates reason, removes rows leaving filter, replay/no-change
  idempotent, old RT aggregate absent, only `*_rt` written.
- **AC-23 / AC-25 / TC-80:** shipping RT duplicate events do not double-count, late update
  affects only its port-month, no-change window leaves sink unchanged, replay idempotent,
  bounds hold.
- **AC-27 / TC-67–69:** shipping and finance Ossie models validate/cover all gold/RT
  products; malformed/unknown/duplicate/broken references fail before writes; generation
  is deterministic with the pinned converter, domain-prefixed, no pre-aggregations/cache.
- **AC-27 / TC-78:** finance cohort denominator includes `NONE`, all-`NONE` rate 0 with no
  cause rows, cause slices reconcile, derived responsibility/waiver flags correct.
- **AC-28 / TC-70–72 / TC-78 service:** Cube SQL/REST/GraphQL matches Trino/gold including
  RT; pushdown/no-cache freshness; read-only boundary; service tests execute or skip
  cleanly; finance semantic-view queries reconcile.
- **AC-29 / TC-73–74:** visual gate decision recorded; Superset KPI dashboards and Grafana
  RT ops dashboards provision repeatably from versioned config via Cube SQL API with no
  duplicated formulas.
- **AC-30 / TC-75:** offline Ossie/generation suite runs without services; local semantic
  stack starts and service-backed tests skip cleanly when absent; runbook covers generation,
  startup, provisioning, and M5 limits; roadmap/traceability pending sets updated.

## Verification commands

```bash
JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH \
.venv/bin/python -m pytest tests/unit tests/contract -q

JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
PATH=/opt/homebrew/opt/openjdk@17/bin:$PATH \
.venv/bin/python -m pytest tests/behavior tests/pipeline -q

.venv/bin/python -m pytest tests/behavior/service -m service -q
```

Service-backed semantic tests require `docker compose up` for UC/Trino/Cube/Superset/Grafana;
when services are stopped they must skip cleanly. No production `data/lake/` mutation.
