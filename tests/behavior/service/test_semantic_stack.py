"""AC-30, TC-75: local semantic stack health and startup provisioning.

Checks the clean local Compose stack reaches Cube, Trino, Unity Catalog,
Superset and Grafana and that startup provisioning completed for the versioned
specs: governed Superset dashboards/charts and Grafana RT operations dashboards
exist. Deep Cube/Grafana/Superset content assertions live in their own service
test files. Skips cleanly when any service is unreachable.
"""

from __future__ import annotations

import pytest

from data_platform.bi import load_governed_specs, load_rt_dashboard_specs

pytestmark = pytest.mark.service


@pytest.mark.tc("TC-75")
def test_local_semantic_stack_health_and_dashboards(semantic_stack: dict) -> None:
    """TC-75, AC-30: semantic services are healthy and startup provisioning completed."""
    for key in ("superset", "grafana", "cube", "trino", "uc"):
        assert semantic_stack[key]

    governed_specs = load_governed_specs()
    governed_titles = {spec.title for spec in governed_specs}
    governed_chart_titles = {chart.title for spec in governed_specs for chart in spec.charts}
    status = semantic_stack["superset_status"]
    dashboards = set(status.get("dashboards") or [])
    charts = set(status.get("charts") or [])
    assert governed_titles <= dashboards
    assert governed_chart_titles <= charts

    expected_grafana_uids = {
        f"{spec.domain}-rt-operations" for spec in load_rt_dashboard_specs()
    }
    assert expected_grafana_uids <= {
        item.get("uid") for item in semantic_stack["grafana_dashboards"]
    }
