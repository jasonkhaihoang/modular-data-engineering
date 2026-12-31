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

import pytest

from data_platform.bi import SupersetProvisioner, build_chart_sql, rendered_queries
from data_platform.bi.spec import FORBIDDEN_SQL_TOKENS, load_governed_specs
from data_platform.semantic.cube import CubeClient

pytestmark = pytest.mark.service


def _close(left, right: float, *, rel: float = 1e-6, abs_: float = 1e-6) -> None:
    assert left is not None, "expected numeric value"
    assert math.isclose(float(left), float(right), rel_tol=rel, abs_tol=abs_), (
        f"{left!r} != {right!r}"
    )


@pytest.fixture(scope="module")
def provisioner(superset_service: dict) -> SupersetProvisioner:
    return SupersetProvisioner(
        base_url=superset_service["superset"],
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
    provisioner: SupersetProvisioner,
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
    superset_service: dict,
    provisioner: SupersetProvisioner,
    shipping_port_parity: dict,
    finance_discrepancy_parity: dict,
) -> None:
    """TC-73, AC-29: rendered governed KPI SQL matches Cube SQL and Trino gold."""
    # Ensure provisioning has run even when this test is selected alone.
    for spec in load_governed_specs():
        provisioner.provision(spec)

    cube = CubeClient(superset_service["cube"])

    # Shipping port-performance KPI chart generated from governed.yaml.
    shipping_spec = next(
        spec for spec in load_governed_specs("shipping") if spec.id == "shipping_port_performance_kpis"
    )
    shipping_chart = next(chart for chart in shipping_spec.charts if chart.id == "port_vessel_calls_kpi")
    shipping_rows = cube.sql(build_chart_sql(shipping_chart))
    assert shipping_rows
    shipping_cube = shipping_rows[0].get("vessel_calls")
    _close(shipping_cube, shipping_port_parity["total_vessel_calls"])

    # Finance discrepancy KPI/cohort chart generated from governed.yaml.
    finance_spec = next(
        spec for spec in load_governed_specs("finance") if spec.id == "finance_document_discrepancies_kpis"
    )
    finance_chart = next(chart for chart in finance_spec.charts if chart.id == "disc_cohort_table")
    finance_rows = cube.sql(build_chart_sql(finance_chart))
    finance_cube_map = {str(row["doc_type"]): row for row in finance_rows}
    finance_trino_rows = finance_discrepancy_parity["discrepancy_by_doc_type"]
    assert finance_trino_rows
    for doc_type, expected in finance_trino_rows.items():
        row = finance_cube_map[str(doc_type)]
        _, presentation_count, discrepancy_count, rate = expected
        _close(row["presentation_count"], presentation_count)
        _close(row["discrepancy_count"], discrepancy_count)
        _close(row["discrepancy_rate_pct"], rate)
