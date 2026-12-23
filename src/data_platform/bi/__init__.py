"""Platform BI prototype provisioning (M4 visual gate, FR-20 / AC-29).

One thin representative dashboard per domain is described once in
``dashboards/<domain>/prototype.yaml`` in semantic terms and provisioned into
both governed-candidate BI surfaces:

- Superset (governed KPI dashboard candidate) via its REST API;
- Metabase (prototype-only fallback candidate) via its REST API.

Both adapters query Cube's SQL API (Postgres wire) and reference semantic
``MEASURE(<metric>)`` measures / dimensions only — no metric formula is
authored in either tool or in this package.
"""

from __future__ import annotations

from .common import BiClientError, ProvisionResult
from .metabase import MetabaseProvisioner
from .spec import (
    DASHBOARDS_ROOT,
    DOMAINS,
    PROTOTYPE_FILENAME,
    PrototypeSpecError,
    audit_semantic_sql,
    build_chart_sql,
    load_dashboard_spec,
    load_prototype_specs,
    rendered_queries,
)
from .superset import SupersetProvisioner

__all__ = [
    "BiClientError",
    "DASHBOARDS_ROOT",
    "DOMAINS",
    "MetabaseProvisioner",
    "PROTOTYPE_FILENAME",
    "PrototypeSpecError",
    "ProvisionResult",
    "SupersetProvisioner",
    "audit_semantic_sql",
    "build_chart_sql",
    "load_dashboard_spec",
    "load_prototype_specs",
    "rendered_queries",
]
