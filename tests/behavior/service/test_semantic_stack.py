"""AC-30, TC-75: local semantic stack health and provisioned dashboards.

Checks the clean local Compose stack reaches Cube, Trino, Unity Catalog,
Superset and Grafana, both domain semantic views are loaded, and the governed
KPI / RT operations dashboards are provisioned. Skips cleanly when any service
is unreachable.
"""

from __future__ import annotations

import base64
import json
import os
import time
import urllib.request

import pytest

from data_platform.bi import SupersetProvisioner, load_governed_specs
from data_platform.semantic.cube import CubeClient, cube_available, cube_meta_members, cube_ready

pytestmark = pytest.mark.service

SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:18088")
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://localhost:3000")
GRAFANA_USER = os.environ.get("GRAFANA_ADMIN_USER", "admin")
GRAFANA_PASSWORD = os.environ.get("GRAFANA_ADMIN_PASSWORD", "admin")
CUBE_API_URL = os.environ.get("CUBE_API_URL", "http://localhost:4000")
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
UNITY_CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")

EXPECTED_SEMANTIC_VIEWS = {
    "shipping_port_performance",
    "shipping_voyage_economics",
    "shipping_container_journeys",
    "shipping_port_performance_rt",
    "finance_lc_exposure",
    "finance_portfolio_summary",
    "finance_document_discrepancies",
    "finance_discrepancy_causes",
    "finance_document_late_presentation_ops_rt",
}


def _up(url: str, path: str, timeout: float = 3.0) -> bool:
    try:
        with urllib.request.urlopen(url.rstrip("/") + path, timeout=timeout) as response:
            return response.status == 200
    except Exception:
        return False


def _grafana_get(path: str):
    token = base64.b64encode(f"{GRAFANA_USER}:{GRAFANA_PASSWORD}".encode()).decode()
    request = urllib.request.Request(
        GRAFANA_URL.rstrip("/") + path,
        headers={"Authorization": f"Basic {token}", "Accept": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read().decode("utf-8"))


def _wait_until(check, *, timeout: float = 45.0, message: str):
    deadline = time.time() + timeout
    last: object = None
    while time.time() < deadline:
        try:
            result = check()
            if result:
                return result
        except Exception as exc:  # retry while the one-shot provisioner starts
            last = exc
        time.sleep(1.0)
    raise AssertionError(f"{message} (last error: {last!r})")


@pytest.fixture(scope="module")
def live_stack():
    if not _up(SUPERSET_URL, "/health"):
        pytest.skip(f"Superset not reachable at {SUPERSET_URL}")
    if not _up(GRAFANA_URL, "/api/health"):
        pytest.skip(f"Grafana not reachable at {GRAFANA_URL}")
    if not cube_available(CUBE_API_URL):
        pytest.skip(f"Cube not reachable at {CUBE_API_URL}")
    if not _up(TRINO_URL, "/v1/info"):
        pytest.skip(f"Trino not reachable at {TRINO_URL}")
    if not _up(UNITY_CATALOG_URL, "/api/2.1/unity-catalog/catalogs"):
        pytest.skip(f"Unity Catalog not reachable at {UNITY_CATALOG_URL}")
    if not cube_ready(CUBE_API_URL):
        pytest.skip(f"Cube is not ready (Trino connection check failed) at {CUBE_API_URL}")
    return {
        "superset": SUPERSET_URL,
        "grafana": GRAFANA_URL,
        "cube": CUBE_API_URL,
        "trino": TRINO_URL,
        "uc": UNITY_CATALOG_URL,
    }


@pytest.mark.tc("TC-75")
def test_local_semantic_stack_health_and_dashboards(live_stack: dict[str, str]) -> None:
    """TC-75, AC-30: all semantic services are healthy and dashboards are provisioned."""
    cube = CubeClient(live_stack["cube"])
    members = cube_meta_members(cube.meta())
    missing_views = sorted(EXPECTED_SEMANTIC_VIEWS - set(members))
    assert not missing_views, f"Cube semantic views not loaded: {missing_views}"
    for view in EXPECTED_SEMANTIC_VIEWS:
        assert members[view].get("type") == "view", view
        assert not members[view].get("preAggregations"), view

    provisioner = SupersetProvisioner(
        base_url=live_stack["superset"],
        username=os.environ.get("SUPERSET_USERNAME", "admin"),
        password=os.environ.get("SUPERSET_PASSWORD", "admin"),
    )
    governed_specs = load_governed_specs()
    governed_titles = {spec.title for spec in governed_specs}
    governed_chart_titles = {chart.title for spec in governed_specs for chart in spec.charts}

    def _superset_ready():
        status = provisioner.status()
        dashboards = set(status.get("dashboards") or [])
        charts = set(status.get("charts") or [])
        if governed_titles <= dashboards and governed_chart_titles <= charts:
            return status
        return None

    status = _wait_until(
        _superset_ready,
        message="Superset governed dashboards were not provisioned in time",
    )
    assert len(governed_specs) == 7
    assert governed_titles <= set(status["dashboards"])
    assert governed_chart_titles <= set(status["charts"])

    def _grafana_ready():
        results = _grafana_get("/api/search?type=dash-db")
        uids = {item.get("uid") for item in results}
        if {"shipping-rt-operations", "finance-rt-operations"} <= uids:
            return results
        return None

    search = _wait_until(
        _grafana_ready,
        message="Grafana RT operations dashboards were not provisioned in time",
    )
    by_uid = {item.get("uid"): item for item in search}
    assert sum(1 for item in search if item.get("uid") == "shipping-rt-operations") == 1
    assert sum(1 for item in search if item.get("uid") == "finance-rt-operations") == 1
    for uid in ("shipping-rt-operations", "finance-rt-operations"):
        dashboard = _grafana_get(f"/api/dashboards/uid/{uid}")["dashboard"]
        assert dashboard["panels"]
        assert by_uid[uid]["title"] == dashboard["title"]
        for panel in dashboard["panels"]:
            for target in panel["targets"]:
                assert target["datasource"]["uid"] == "cube-sql"
                assert "trino" not in json.dumps(target).lower()

    datasource = _grafana_get("/api/datasources/uid/cube-sql")
    assert datasource["url"] == "cube:15432"
    assert datasource["type"] in {"postgres", "grafana-postgresql-datasource"}
