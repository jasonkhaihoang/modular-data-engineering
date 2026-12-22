# 0004 — Apache Ossie is the canonical semantic model; Cube executes it

**Status:** accepted

KPI definitions must be vendor-neutral and reusable across BI tools and AI consumers, while the serving path needs an executable semantic layer that pushes queries down to Trino.

**Decision:** author each domain's semantic model in **Apache Ossie** (incubating; formerly Open Semantic Interchange, OSI) YAML as the single source of truth for datasets, fields, relationships, metrics and AI context. **Cube** imports the Ossie model for execution (Cube's Ossie converter supports import and export), exposes SQL (Postgres wire), REST and GraphQL APIs, and pushes all queries down to Trino — no pre-aggregations or caching for now. BI connects to Cube's SQL API: **Superset** primary for governed dashboards, **Metabase** as fallback if Superset aesthetics are insufficient, **Grafana** for near-real-time operations dashboards on `*_rt` tables, DBeaver for ad hoc. Later, the same Ossie model generates Power BI/Fabric semantic models (TMSL/TMDL) via the Apache Ossie Microsoft converter.

**Considered options:** Cube YAML as source of truth — rejected: locks definitions to one tool; dbt Semantic Layer — overlaps with Cube and dbt is only the batch transform engine; handwriting separate Power BI datasets — rejected: duplicated metric definitions drift.

**Consequences:** Ossie YAML files live with each domain and become part of the reviewed design; Cube model generation is a build step; changes to KPI definitions happen once in Ossie.
