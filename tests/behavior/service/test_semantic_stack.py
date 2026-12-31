"""AC-30, TC-75: local semantic stack health and startup provisioning.

Checks the clean local Compose stack reaches Cube, Trino, Unity Catalog,
Superset and Grafana and that startup provisioning completed for the versioned
specs: governed Superset dashboards/charts and Grafana RT operations dashboards
exist. Deep Cube/Grafana/Superset content assertions live in their own service
test files. Skips cleanly when any service is unreachable.
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.service


@pytest.mark.tc("TC-75")
def test_local_semantic_stack_health_and_dashboards(semantic_stack: dict) -> None:
    """TC-75, AC-30: semantic services are healthy and startup provisioning completed."""
    for key in ("superset", "grafana", "cube", "trino", "uc"):
        assert semantic_stack[key]

    status = semantic_stack["superset_status"]
    dashboards = set(status.get("dashboards") or [])
    charts = set(status.get("charts") or [])
    assert set(semantic_stack["governed_titles"]) <= dashboards
    assert set(semantic_stack["governed_chart_titles"]) <= charts

    assert set(semantic_stack["expected_grafana_uids"]) <= {
        item.get("uid") for item in semantic_stack["grafana_dashboards"]
    }
