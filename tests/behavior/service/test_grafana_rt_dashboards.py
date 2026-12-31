"""AC-29, TC-74: Grafana RT operations dashboard provisioning and RT parity.

Runs against the local Compose semantic stack (Unity Catalog + read-only Trino +
Cube + Grafana). Skips cleanly when Grafana, Cube, Trino or Unity Catalog is
unreachable or when seeded native Iceberg RT tables are absent (fixtures never
create or drop tables). Grafana dashboards are rendered from
``dashboards/<domain>/operations_rt.yaml`` and query Cube's SQL API (PostgreSQL
wire) through the versioned ``cube-sql`` datasource only.
"""

from __future__ import annotations

import base64
import json
import math
import os
import urllib.request

import pytest

from data_platform.bi import (
    GRAFANA_DATASOURCE_UID,
    build_grafana_dashboard,
    load_rt_dashboard_specs,
)
from data_platform.bi.spec import FORBIDDEN_SQL_TOKENS
from data_platform.semantic.cube import CubeClient

pytestmark = pytest.mark.service

GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://localhost:3000")
GRAFANA_USER = os.environ.get("GRAFANA_ADMIN_USER", "admin")
GRAFANA_PASSWORD = os.environ.get("GRAFANA_ADMIN_PASSWORD", "admin")


def _grafana_get(path: str):
    token = base64.b64encode(f"{GRAFANA_USER}:{GRAFANA_PASSWORD}".encode()).decode()
    request = urllib.request.Request(
        GRAFANA_URL.rstrip("/") + path,
        headers={"Authorization": f"Basic {token}", "Accept": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read().decode("utf-8"))


def _close(left, right, *, rel: float = 1e-6, abs_: float = 1e-6) -> None:
    assert left is not None, "expected numeric value"
    assert math.isclose(float(left), float(right), rel_tol=rel, abs_tol=abs_), (
        f"{left!r} != {right!r}"
    )


@pytest.mark.tc("TC-74")
def test_grafana_rt_dashboards_provisioned_from_versioned_specs(
    grafana_service: dict
) -> None:
    """TC-74, AC-29: Grafana provisions RT dashboards over Cube SQL API only."""
    search = _grafana_get("/api/search?type=dash-db")
    by_uid = {item.get("uid"): item for item in search}
    assert "shipping-rt-operations" in by_uid
    assert "finance-rt-operations" in by_uid

    expected_by_domain = {spec.domain: spec for spec in load_rt_dashboard_specs()}
    loaded_sql: dict[str, set[str]] = {}
    for domain, spec in expected_by_domain.items():
        uid = f"{domain}-rt-operations"
        assert sum(1 for item in search if item.get("uid") == uid) == 1
        payload = _grafana_get(f"/api/dashboards/uid/{uid}")
        dashboard = payload["dashboard"]
        assert dashboard["title"] == spec.title
        assert dashboard["panels"]
        expected_panels = build_grafana_dashboard(spec)["panels"]
        assert [panel["title"] for panel in dashboard["panels"]] == [
            panel["title"] for panel in expected_panels
        ]
        sqls: set[str] = set()
        for panel in dashboard["panels"]:
            assert panel["datasource"]["type"] == "postgres"
            assert panel["datasource"]["uid"] == GRAFANA_DATASOURCE_UID
            assert len(panel["targets"]) == 1
            target = panel["targets"][0]
            assert target["datasource"]["type"] == "postgres"
            assert target["datasource"]["uid"] == GRAFANA_DATASOURCE_UID
            raw_sql = target["rawSql"]
            sqls.add(raw_sql)
            assert "MEASURE(" in raw_sql.upper()
            for token in FORBIDDEN_SQL_TOKENS:
                assert token not in raw_sql.upper()
            assert domain in raw_sql or raw_sql.startswith("SELECT")
        serialized = json.dumps(dashboard).lower()
        assert "trino" not in serialized
        loaded_sql[domain] = sqls
    assert any(
        "shipping_port_performance_rt" in sql for sql in loaded_sql["shipping"]
    )
    finance_sql = " ".join(loaded_sql["finance"])
    assert "finance_document_late_presentation_ops_rt" in finance_sql
    assert "shipping_line_responsible" in finance_sql
    assert "requires_buyer_waiver" not in finance_sql

    datasource = _grafana_get(f"/api/datasources/uid/{GRAFANA_DATASOURCE_UID}")
    assert datasource["type"] in {"postgres", "grafana-postgresql-datasource"}
    assert datasource["url"] == "cube:15432"
    assert "trino" not in json.dumps(datasource).lower()


@pytest.mark.tc("TC-74")
def test_grafana_rt_queries_match_cube_and_trino(
    grafana_service: dict,
    shipping_rt_parity: dict,
    finance_rt_parity: dict,
) -> None:
    """TC-74, AC-29: RT dashboard queries match Cube/Trino and derived responsibility."""
    cube = CubeClient(grafana_service["cube"])
    dashboards = {
        domain: _grafana_get(f"/api/dashboards/uid/{domain}-rt-operations")["dashboard"]
        for domain in ("shipping", "finance")
    }

    shipping_panels = {
        panel["title"]: panel["targets"][0]["rawSql"]
        for panel in dashboards["shipping"]["panels"]
    }
    shipping_sql = shipping_panels["Shipping RT ops — Vessel calls"]
    shipping_cube = cube.sql(shipping_sql)[0]["vessel_calls"]
    _close(shipping_cube, shipping_rt_parity["total_vessel_calls"])

    finance_panels = {
        panel["title"]: panel["targets"][0]["rawSql"]
        for panel in dashboards["finance"]["panels"]
    }
    finance_sql = finance_panels["Finance RT ops — Responsibility by reason"]
    finance_rows = cube.sql(finance_sql)
    by_reason = {str(row["discrepancy_reason"]): row for row in finance_rows}
    assert by_reason
    for reason, row in by_reason.items():
        expected_responsible = reason in {"CARRIER_DELAY", "PORT_DELAY"}
        assert bool(row["shipping_line_responsible"]) is expected_responsible, reason
        assert "requires_buyer_waiver" not in row
    trino_count = finance_rt_parity["totals"]
    _close(sum(int(row["late_presentation_count"]) for row in finance_rows), trino_count[0])
    _close(sum(float(row["late_presentation_amount"]) for row in finance_rows), trino_count[1])
