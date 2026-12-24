"""Platform BI dashboard provisioning (M4 #44/#45/#46, FR-20 / AC-29).

Versioned dashboard definitions live under ``dashboards/<domain>/`` in semantic
terms and are provisioned into the BI surfaces:

- Superset (governed KPI surface) via its REST API, from ``prototype.yaml``
  (thin visual gate) or ``governed.yaml`` (full governed dashboards);
- Grafana (RT operations surface) via file provisioning rendered from
  ``operations_rt.yaml`` (#46);
- Metabase (prototype-only fallback) from ``prototype.yaml``.

All adapters query Cube's SQL API (Postgres wire) and reference semantic
``MEASURE(<metric>)`` measures / dimensions only — no metric formula is
authored in either tool or in this package.
"""

from __future__ import annotations

from .common import BiClientError, ProvisionResult
from .grafana import (
    GRAFANA_DATASOURCE_UID,
    GRAFANA_DASHBOARDS_DIR,
    build_grafana_dashboard,
    grafana_dashboard_filename,
    grafana_dashboard_uid,
    render_grafana_dashboard_json,
    write_grafana_dashboards,
)
from .metabase import MetabaseProvisioner
from .spec import (
    DASHBOARDS_ROOT,
    DOMAINS,
    GOVERNED_FILENAME,
    PROTOTYPE_FILENAME,
    RT_DASHBOARD_FILENAME,
    DashboardSpec,
    PrototypeSpecError,
    audit_semantic_sql,
    build_chart_sql,
    load_dashboard_spec,
    load_governed_dashboard_specs,
    load_governed_specs,
    load_prototype_specs,
    load_rt_dashboard_spec,
    load_rt_dashboard_specs,
    rendered_queries,
)
from .superset import SupersetProvisioner

__all__ = [
    "BiClientError",
    "DASHBOARDS_ROOT",
    "DOMAINS",
    "DashboardSpec",
    "GOVERNED_FILENAME",
    "GRAFANA_DASHBOARDS_DIR",
    "GRAFANA_DATASOURCE_UID",
    "MetabaseProvisioner",
    "PROTOTYPE_FILENAME",
    "PrototypeSpecError",
    "ProvisionResult",
    "RT_DASHBOARD_FILENAME",
    "SupersetProvisioner",
    "audit_semantic_sql",
    "build_chart_sql",
    "build_grafana_dashboard",
    "grafana_dashboard_filename",
    "grafana_dashboard_uid",
    "load_dashboard_spec",
    "load_governed_dashboard_specs",
    "load_governed_specs",
    "load_prototype_specs",
    "load_rt_dashboard_spec",
    "load_rt_dashboard_specs",
    "render_grafana_dashboard_json",
    "rendered_queries",
    "write_grafana_dashboards",
]
