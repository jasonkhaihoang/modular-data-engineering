"""AC-29, TC-73: governed Superset KPI dashboard provisioning and semantic parity.

Runs against the local Compose semantic stack (Unity Catalog + read-only Trino +
Cube + Superset). Skips cleanly when Superset, Cube, Trino or Unity Catalog is
unreachable or when the seeded gold tables are absent. Provisioning uses the
versioned governed specs under ``dashboards/<domain>/governed.yaml`` and queries
Cube's SQL API only (no direct Trino bypass or duplicated metric formulas).
"""

from __future__ import annotations

import json
import math
import os
import urllib.request

import pytest

from data_platform.bi import SupersetProvisioner, build_chart_sql, rendered_queries
from data_platform.bi.spec import FORBIDDEN_SQL_TOKENS, load_governed_specs
from data_platform.io import trino
from data_platform.semantic.cube import CubeClient, cube_available, cube_ready

pytestmark = pytest.mark.service

SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:18088")
CUBE_API_URL = os.environ.get("CUBE_API_URL", "http://localhost:4000")
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
UNITY_CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")


def _up(url: str, path: str, timeout: float = 3.0) -> bool:
    try:
        with urllib.request.urlopen(url.rstrip("/") + path, timeout=timeout) as response:
            return response.status == 200
    except Exception:
        return False


def _trino_tables(catalog: str) -> set[str]:
    try:
        return {
            str(row[0])
            for row in trino.query(f"SHOW TABLES FROM {catalog}.gold", TRINO_URL)
        }
    except Exception:
        return set()


def _close(left, right: float, *, rel: float = 1e-6, abs_: float = 1e-6) -> None:
    assert left is not None, "expected numeric value"
    assert math.isclose(float(left), float(right), rel_tol=rel, abs_tol=abs_), (
        f"{left!r} != {right!r}"
    )


@pytest.fixture(scope="module")
def live_stack():
    if not _up(SUPERSET_URL, "/health"):
        pytest.skip(f"Superset not reachable at {SUPERSET_URL}")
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
        "cube": CUBE_API_URL,
        "trino": TRINO_URL,
        "uc": UNITY_CATALOG_URL,
    }


@pytest.fixture(scope="module")
def provisioner(live_stack: dict[str, str]) -> SupersetProvisioner:
    return SupersetProvisioner(
        base_url=live_stack["superset"],
        cube_sqlalchemy_uri=os.environ.get(
            "SUPERSET_CUBE_SQLALCHEMY_URI",
            "postgresql://cube:cube@cube:15432/postgres",
        ),
    )


def _chart_details(provisioner: SupersetProvisioner, chart_id: int) -> dict:
    payload = provisioner._request("GET", f"/api/v1/chart/{chart_id}")
    result = payload.get("result") if isinstance(payload, dict) else None
    assert isinstance(result, dict), payload
    return result


def _assert_semantic_chart_params(params_json: object) -> None:
    params = json.loads(params_json) if isinstance(params_json, str) else params_json
    serialized = json.dumps(params).upper()
    assert "MEASURE(" in serialized, params
    for token in FORBIDDEN_SQL_TOKENS:
        assert token not in serialized, token


@pytest.mark.tc("TC-73")
def test_governed_dashboards_provision_idempotently_from_versioned_specs(
    live_stack: dict[str, str], provisioner: SupersetProvisioner
) -> None:
    """TC-73, AC-29: full governed dashboard set provisions idempotently via Cube SQL."""
    specs = load_governed_specs()
    assert {spec.domain for spec in specs} == {"shipping", "finance"}

    first: dict[str, tuple[str, tuple[str, ...]]] = {}
    for spec in specs:
        result = provisioner.provision(spec)
        first[spec.id] = (result.dashboard_id, result.charts)
    dashboards_after_first = provisioner._list("dashboard")
    charts_after_first = provisioner._list("chart")

    # Re-provisioning/restarting the provisioning step updates in place.
    second: dict[str, tuple[str, tuple[str, ...]]] = {}
    for spec in specs:
        result = provisioner.provision(spec)
        second[spec.id] = (result.dashboard_id, result.charts)
    dashboards_after_second = provisioner._list("dashboard")
    charts_after_second = provisioner._list("chart")

    assert first == second
    assert len(dashboards_after_first) == len(dashboards_after_second)
    assert len(charts_after_first) == len(charts_after_second)

    dashboards_by_title = {
        item["dashboard_title"]: item for item in dashboards_after_second
    }
    charts_by_title: dict[str, list[dict]] = {}
    for item in charts_after_second:
        charts_by_title.setdefault(item["slice_name"], []).append(item)

    # Verify chart params via the API for a representative subset across domains.
    checked = 0
    for spec in specs:
        assert spec.title in dashboards_by_title
        dashboard = dashboards_by_title[spec.title]
        assert dashboard.get("slug") == f"governed-{spec.id}"
        for chart in spec.charts:
            matches = charts_by_title.get(chart.title, [])
            assert len(matches) == 1, (chart.title, len(matches))
            if checked < 12:
                details = _chart_details(provisioner, int(matches[0]["id"]))
                _assert_semantic_chart_params(details.get("params"))
                description = str(details.get("description") or "")
                assert "Cube SQL API" in description
                assert "trino" not in description.lower()
                checked += 1

    # Every governed query was generated from semantic measures only.
    for spec in specs:
        assert len(spec.charts) >= 1
        for query in rendered_queries(spec):
            assert "MEASURE(" in query["sql"].upper()


@pytest.mark.tc("TC-73")
def test_governed_kpi_values_match_cube_and_trino_gold(
    live_stack: dict[str, str], provisioner: SupersetProvisioner
) -> None:
    """TC-73, AC-29: rendered governed KPI SQL matches Cube SQL and Trino gold."""
    # Ensure provisioning has run even when this test is selected alone.
    for spec in load_governed_specs():
        provisioner.provision(spec)

    cube = CubeClient(live_stack["cube"])
    shipping_tables = _trino_tables("shipping_dev")
    finance_tables = _trino_tables("finance_dev")
    if "port_performance" not in shipping_tables:
        pytest.skip("shipping_dev.gold.port_performance is not seeded")
    if "document_discrepancies_and_causes" not in finance_tables:
        pytest.skip("finance_dev.gold.document_discrepancies_and_causes is not seeded")

    # Shipping port-performance KPI chart generated from governed.yaml.
    shipping_spec = next(
        spec for spec in load_governed_specs("shipping") if spec.id == "shipping_port_performance_kpis"
    )
    shipping_chart = next(chart for chart in shipping_spec.charts if chart.id == "port_vessel_calls_kpi")
    shipping_rows = cube.sql(build_chart_sql(shipping_chart))
    assert shipping_rows
    shipping_cube = shipping_rows[0].get("vessel_calls")
    shipping_trino = trino.query(
        "SELECT SUM(vessel_calls) FROM shipping_dev.gold.port_performance",
        live_stack["trino"],
    )[0][0]
    _close(shipping_cube, shipping_trino)

    # Finance discrepancy KPI/cohort chart generated from governed.yaml.
    finance_spec = next(
        spec for spec in load_governed_specs("finance") if spec.id == "finance_document_discrepancies_kpis"
    )
    finance_chart = next(chart for chart in finance_spec.charts if chart.id == "disc_cohort_table")
    finance_rows = cube.sql(build_chart_sql(finance_chart))
    finance_cube_map = {str(row["doc_type"]): row for row in finance_rows}
    finance_trino_rows = trino.query(
        "SELECT doc_type, COUNT(*), "
        "SUM(CASE WHEN discrepancy_code <> 'NONE' THEN 1 ELSE 0 END), "
        "CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE "
        "LEAST(100.0, GREATEST(0.0, 100.0 * SUM(CASE WHEN discrepancy_code <> 'NONE' THEN 1 ELSE 0 END) / COUNT(*))) END "
        "FROM finance_dev.gold.document_discrepancies_and_causes GROUP BY doc_type",
        live_stack["trino"],
    )
    assert finance_trino_rows
    for doc_type, presentation_count, discrepancy_count, rate in finance_trino_rows:
        row = finance_cube_map[str(doc_type)]
        _close(row["presentation_count"], presentation_count)
        _close(row["discrepancy_count"], discrepancy_count)
        _close(row["discrepancy_rate_pct"], rate)
