# Platform — Semantic Layer & Visualization Spec

**Status:** draft · **Audience:** builder + reviewer · shared across domains

Domain gold products are exposed through one governed semantic layer and BI
surface: each domain authors its semantic model once in Apache Ossie, Cube
executes it with pushdown to Trino, Superset serves governed KPI dashboards and
Grafana serves near-real-time operations dashboards.

Related: [business context](../../../business/vesper-business-context.md) ·
[master architecture](../../../design/master/architecture.md) ·
[serving spec](../serving/README.md) · [shipping design](../../../design/domains/shipping.md) ·
[finance design](../../../design/domains/finance.md) · [ADR 0004](../../../adr/0004-ossie-first-cube-semantic-layer.md)

## Platform vs domain boundary

This is a **platform** functional spec. The platform owns the shared semantic
capability and wiring: Ossie validation/transpilation, Cube runtime and
pushdown to Trino, Superset/Grafana service integration, local stack and test
harness. Domain specs and designs own the domain inputs and content: shipping
and finance Ossie model contents, KPI definitions, business rules and dashboard
content. Business context is upstream in
[`docs/business/vesper-business-context.md`](../../../business/vesper-business-context.md).

## 1. Scope

**In:**

- Platform validation and transpilation of domain-owned Ossie semantic models
  (first domain inputs: shipping and finance) covering gold and `*_rt` products,
  dimensions, measures, relationships and metric definitions.
- Deterministic validation and transpilation of Ossie models into Cube models.
- Cube execution with pushdown to Trino read-only catalogs, no caching and no
  pre-aggregations.
- Superset KPI dashboards for shipping and finance; Grafana operations
  dashboards for `*_rt` products; DBeaver remains the raw Trino client.
- Local Compose stack, generation/provisioning commands, tests and runbook.

**Out:**

- Cube pre-aggregations, caching or scheduled metric snapshots.
- Power BI/Fabric semantic-model export (later milestone).
- Entra ID token propagation and MinIO credential vending (M5);
  Kubernetes deployment (M6).
- Alerting, on-call routing or domain-specific dashboard design beyond the
  governed KPI products.

```mermaid
flowchart LR
    OSSIE[Ossie canonical models<br/>per domain YAML] --> GEN[Validate + transpile]
    GEN --> MODELS[Cube models]
    MODELS --> CUBE[Cube semantic layer<br/>SQL / REST / GraphQL<br/>pushdown · no cache]
    TRINO[Trino read-only catalogs<br/>domain gold + RT] --> CUBE
    SUP[Superset KPI dashboards] -->|Cube SQL API| CUBE
    GRAF[Grafana RT ops dashboards] -->|Cube SQL API| CUBE
    DBEAVER[DBeaver ad hoc] -->|Trino SQL| TRINO
    CUBE -. pushdown SQL .-> TRINO
```

## 2. Requirements

- **FR-17 Canonical Ossie models:** each domain owns its Apache Ossie semantic
  model covering all of its gold products (`gold_*` and `gold_*_rt`), including
  datasets, fields, dimensions, relationships, metrics and AI context; the
  platform defines and validates that model contract. Metric names, grains and
  formulas come from the domain designs and gold product contracts. Ossie is
  the single source of truth; Cube models and dashboard definitions do not
  hand-author duplicate metric formulas.
- **FR-18 Ossie validation and Cube generation:** platform validation rejects
  malformed Ossie, unknown dataset/field references, missing relationships and
  missing required domain metrics before generation. A deterministic build-time
  generator, using the pinned Apache Ossie Cube converter, produces Cube model
  configuration from each domain's Ossie input for its Trino catalog
  (`<domain>_<env>`; local `shipping_dev` / `finance_dev`); generated models
  contain no pre-aggregations or caching.
- **FR-19 Cube execution and Trino pushdown:** Cube exposes SQL (Postgres wire),
  REST and GraphQL APIs backed by the generated domain models. Every query
  pushes down SQL to Trino read-only catalogs; Cube keeps no cache and writes
  nothing to Trino, Unity Catalog or the lake. KPI query results match Trino and
  gold-table values, including near-real-time `*_rt` products.
- **FR-20 Governed dashboards:** Superset provides shipping and finance KPI
  dashboards using Cube's SQL API and semantic dimensions/metrics. Grafana
  provides near-real-time operations dashboards for `gold_*_rt` products via
  Cube's SQL API. Dashboard provisioning is repeatable from versioned
  configuration imported at startup. Dashboards do not reimplement metric
  formulas. Before full dashboard work, a thin visual comparison (one
  representative dashboard per domain) is built in Superset and Metabase and
  reviewed for balanced clarity and readability; the chosen tool decision is
  recorded. DBeaver remains available for raw Trino exploration.
- **FR-21 Local stack, test harness and docs:** pinned Cube, Superset and Grafana
  services run in local Compose alongside the existing serving stack. Commands
  generate Cube models and provision dashboards. Unit/contract tests cover Ossie
  validation and transpilation without services; service-backed behavior tests
  cover model loading, pushdown/no-cache, KPI parity and dashboard queries, and
  skip cleanly when services are absent. The [M4 semantic stack runbook](../../../runbooks/m4-semantic-stack.md)
  documents local generation, stack start, dashboard provisioning, visual-gate
  reproduction/cleanup and known M5/M6 limits.

## 3. Acceptance

- **AC-27 Canonical semantic models:** shipping and finance each have a valid
  Ossie model covering every gold product, key dimensions and required KPI
  metrics; validation passes and regenerated Cube models are deterministic and
  derived solely from Ossie.
- **AC-28 Cube pushdown and metric parity:** Cube serves SQL/REST/GraphQL over
  the generated domain models; queries push down to Trino read-only catalogs
  with no pre-aggregations/caching; shipping and finance KPI results match
  Trino/gold values, including `*_rt` products; no writes occur to the lake or
  catalog.
- **AC-29 Governed dashboards:** Superset shipping and finance dashboards use
  the Cube SQL API and display the semantic KPI values without duplicated metric
  formulas; Grafana shows near-real-time RT operations metrics; dashboard
  provisioning is repeatable and the visual-quality/Metabase fallback decision
  is recorded.
- **AC-30 Semantic-layer test harness:** unit/contract tests validate Ossie and
  Cube generation offline; service-backed tests verify Cube model load,
  pushdown/no-cache, metric parity and dashboard queries against the local
  stack and skip cleanly when services are down; local runbook covers generation
  and dashboard provisioning.

## 5. Resolved design decisions

- **Cube topology and naming:** one shared Cube deployment serves both domain
  models. Generated cubes and semantic views are domain-prefixed (`shipping_*`,
  `finance_*`), for example `shipping_port_performance_rt` and
  `finance_document_late_presentation_ops_rt`. Environment is resolved at
  generation time: domain Ossie models stay environment-agnostic and generation
  targets `<domain>_<env>` for the selected environment.
- **Ossie conversion:** use the official Apache Ossie Cube converter
  (`apache-ossie-cube` from `apache/ossie-converters/cube`) pinned as a Git
  dependency at a recorded commit. Cube model generation is build-time only;
  generated Cube files are build artifacts, not committed to git. Build/start
  regenerates from the domain-owned `semantic/<domain>/` Ossie source, and CI
  verifies conversion, validation and runtime behavior.
- **Governed dashboards:** dashboard definitions are versioned configuration
  imported at startup. Grafana RT dashboards query Cube's SQL API, not Trino
  directly. The visual tool gate is a thin Superset vs Metabase prototype (one
  dashboard per domain: shipping port performance and finance document
  discrepancies) evaluated for balanced clarity and readability before full
  dashboards.
- **Visual-gate decision (M4 #44):** the thin shipping
  (`shipping_port_performance`) and finance
  (`finance_document_discrepancies` / `finance_discrepancy_causes`) prototypes
  ran in both Superset and Metabase over Cube's SQL API with no duplicated
  metric formulas; captured screenshots, rendered KPI parity and the evaluation
  are in
  [`docs/verification/m4/visual-gate.md`](../../../verification/m4/visual-gate.md).
  **Decision: Superset remains the governed KPI tool; Metabase stays
  prototype-only as the fallback and is not a permanent stack dependency.**
  This is the implementer decision from the visual review; no separate user
  approval is claimed. The short runbook note is:
  `make semantic-up && make bi-prototype-up && make bi-prototype-provision`
  (status `make bi-prototype-status`; cleanup `make bi-prototype-cleanup`).
- **Governed Superset surface (M4 #45):** each domain has
  `dashboards/<domain>/governed.yaml` declaring full governed KPI dashboards
  over every semantic view in its contract (including the finance
  late-presentation ops queue and both RT views). Superset is the permanent
  stack service (`docker-compose.yml`, host port `18088`) and
  `superset-provision` idempotently imports the versioned governed specs at
  startup via `python -m data_platform.bi provision --kind governed --tool
  superset`. Charts reference Cube SQL API semantic `MEASURE(...)` queries only;
  the service-backed checks verify provisioning idempotence and KPI parity
  with Cube/Trino gold.
- **Grafana RT operations surface (M4 #46):** each domain has
  `dashboards/<domain>/operations_rt.yaml` for its near-real-time semantic view
  (`shipping_port_performance_rt`, `finance_document_late_presentation_ops_rt`).
  `python -m data_platform.bi render-grafana` renders deterministic dashboard
  JSON into build output; Grafana loads it at startup through the versioned
  file provider in `conf/grafana/provisioning/`, and its only datasource is the
  Postgres-wire Cube SQL API (`cube:15432`) — never direct Trino. The finance
  dashboard surfaces the derived `shipping_line_responsible` flag;
  `make semantic-up` renders dashboards and starts the pinned Grafana service.
- **Scope:** both shipping and finance, all gold and RT products. Finance domain
  M4 changes (see finance spec/design and business context) include the
  presentation-grain batch table `gold_document_discrepancies_and_causes`,
  domain-prefixed batch semantic views, and replacement of
  `gold_document_discrepancies_rt` with the operational
  `gold_document_late_presentation_ops_rt` queue.
- **Authentication boundary:** local development uses read-only Trino/Cube
  catalogs with no fake auth; Entra ID token propagation Cube → Trino → UC
  remains M5. Batch vs RT grain/feature differences are documented explicitly.
