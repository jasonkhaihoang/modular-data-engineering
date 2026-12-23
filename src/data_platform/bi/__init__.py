"""Platform BI dashboard provisioning (M4 #44/#45, FR-20 / AC-29).

Versioned dashboard definitions live under ``dashboards/<domain>/`` in semantic
terms and are provisioned into the BI surfaces:

- Superset (governed KPI surface) via its REST API, from ``prototype.yaml``
  (thin visual gate) or ``governed.yaml`` (full governed dashboards);
- Metabase (prototype-only fallback) from ``prototype.yaml``.

All adapters query Cube's SQL API (Postgres wire) and reference semantic
``MEASURE(<metric>)`` measures / dimensions only — no metric formula is
authored in either tool or in this package.
"""

from __future__ import annotations

from .common import BiClientError, ProvisionResult
from .metabase import MetabaseProvisioner
from .spec import (
    DASHBOARDS_ROOT,
    DOMAINS,
    GOVERNED_FILENAME,
    PROTOTYPE_FILENAME,
    DashboardSpec,
    PrototypeSpecError,
    audit_semantic_sql,
    build_chart_sql,
    load_dashboard_spec,
    load_governed_dashboard_specs,
    load_governed_specs,
    load_prototype_specs,
    rendered_queries,
)
from .superset import SupersetProvisioner

__all__ = [
    "BiClientError",
    "DASHBOARDS_ROOT",
    "DOMAINS",
    "DashboardSpec",
    "GOVERNED_FILENAME",
    "MetabaseProvisioner",
    "PROTOTYPE_FILENAME",
    "PrototypeSpecError",
    "ProvisionResult",
    "SupersetProvisioner",
    "audit_semantic_sql",
    "build_chart_sql",
    "load_dashboard_spec",
    "load_governed_dashboard_specs",
    "load_governed_specs",
    "load_prototype_specs",
    "rendered_queries",
]
