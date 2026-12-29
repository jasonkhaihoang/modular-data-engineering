# 0004 — Apache Ossie is the canonical semantic model; Cube executes it

**Status:** accepted

**Context:** KPI definitions must be vendor-neutral and reusable across BI tools and AI consumers, while serving needs an executable semantic layer pushing down to Trino.

**Decision:** author each domain's semantic model in Apache Ossie YAML as the single source of truth; Cube executes the generated model and pushes every query down to Trino with no pre-aggregations or caching. Superset is the governed KPI surface; Grafana is the RT operations surface; Metabase is prototype-only/fallback; DBeaver provides ad hoc SQL. Semantic-layer wiring and dashboard evidence are in `docs/functional/platform/semantic-layer/README.md` and `docs/verification/m4/`; the visual-gate outcome is recorded in `docs/verification/m4/visual-gate.md`.

**Considered options:** Cube YAML as source of truth (tool lock-in); dbt Semantic Layer (overlaps Cube); handwriting separate Power BI datasets (duplicated metrics drift).

**Consequences:** Ossie YAML lives with each domain and is reviewed as design; Cube model generation is a build step; KPI changes happen once in Ossie.
