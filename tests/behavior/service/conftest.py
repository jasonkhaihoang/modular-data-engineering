from __future__ import annotations

import base64
import json
import os
import time
import urllib.request
from typing import Any

import pytest

from data_platform.bi import (
    SupersetProvisioner,
    load_governed_specs,
    load_rt_dashboard_specs,
)
from data_platform.io import trino
from data_platform.semantic.cube import CubeClient, cube_available, cube_ready

SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:18088")
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://localhost:3000")
GRAFANA_USER = os.environ.get("GRAFANA_ADMIN_USER", "admin")
GRAFANA_PASSWORD = os.environ.get("GRAFANA_ADMIN_PASSWORD", "admin")
CUBE_API_URL = os.environ.get("CUBE_API_URL", "http://localhost:4000")
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
UNITY_CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")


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
        except Exception as exc:
            last = exc
        time.sleep(1.0)
    raise AssertionError(f"{message} (last error: {last!r})")


def _trino_table_set(catalog: str, trino_url: str) -> set[str]:
    try:
        return {
            str(row[0])
            for row in trino.query(f"SHOW TABLES FROM {catalog}.gold", trino_url)
        }
    except Exception:
        return set()


def _require_trino_tables(
    catalog: str,
    tables: tuple[str, ...],
    trino_url: str,
    *,
    hint: str | None = None,
) -> None:
    visible = _trino_table_set(catalog, trino_url)
    missing = [table for table in tables if table not in visible]
    if missing:
        domain = catalog.rsplit("_", 1)[0]
        hint = hint or (
            f"seed with `make run-{domain}` and publish UC UniForm metadata first"
        )
        pytest.skip(f"{catalog}.gold missing {missing}; {hint}")


@pytest.fixture(scope="session")
def grafana_get():
    return _grafana_get


def _trino_map(sql: str, trino_url: str) -> dict[str, list]:
    return {
        str(row[0]): list(row)
        for row in trino.query(sql, trino_url)
    }


def _trino_single(sql: str, trino_url: str) -> list:
    rows = trino.query(sql, trino_url)
    assert rows, f"Trino returned no rows for {sql}"
    return list(rows[0])


@pytest.fixture(scope="session")
def semantic_core() -> dict[str, str]:
    if not cube_available(CUBE_API_URL):
        pytest.skip("Cube not reachable at " + CUBE_API_URL)
    if not _up(TRINO_URL, "/v1/info"):
        pytest.skip("Trino not reachable at " + TRINO_URL)
    if not _up(UNITY_CATALOG_URL, "/api/2.1/unity-catalog/catalogs"):
        pytest.skip("Unity Catalog not reachable at " + UNITY_CATALOG_URL)
    if not cube_ready(CUBE_API_URL):
        pytest.skip("Cube is not ready (Trino connection check failed) at " + CUBE_API_URL)
    return {
        "superset": SUPERSET_URL,
        "grafana": GRAFANA_URL,
        "cube": CUBE_API_URL,
        "trino": TRINO_URL,
        "uc": UNITY_CATALOG_URL,
    }


@pytest.fixture(scope="session")
def cube_client(semantic_core: dict[str, str]) -> CubeClient:
    return CubeClient(semantic_core["cube"])


@pytest.fixture(scope="session")
def superset_service(semantic_core: dict[str, str]) -> dict[str, Any]:
    if not _up(SUPERSET_URL, "/health"):
        pytest.skip(f"Superset not reachable at {SUPERSET_URL}")
    provisioner = SupersetProvisioner(
        base_url=SUPERSET_URL,
        username=os.environ.get("SUPERSET_USERNAME", "admin"),
        password=os.environ.get("SUPERSET_PASSWORD", "admin"),
    )
    governed_specs = load_governed_specs()
    governed_titles = {spec.title for spec in governed_specs}
    governed_chart_titles = {chart.title for spec in governed_specs for chart in spec.charts}

    def _ready():
        status = provisioner.status()
        dashboards = set(status.get("dashboards") or [])
        charts = set(status.get("charts") or [])
        if governed_titles <= dashboards and governed_chart_titles <= charts:
            return status
        return None

    status = _wait_until(
        _ready,
        message="Superset governed dashboards were not provisioned in time",
    )
    return {
        **semantic_core,
        "superset": SUPERSET_URL,
        "status": status,
        "governed_titles": sorted(governed_titles),
        "governed_chart_titles": sorted(governed_chart_titles),
    }


@pytest.fixture(scope="session")
def grafana_service(semantic_core: dict[str, str]) -> dict[str, Any]:
    if not _up(GRAFANA_URL, "/api/health"):
        pytest.skip(f"Grafana not reachable at {GRAFANA_URL}")
    expected_uids = {f"{spec.domain}-rt-operations" for spec in load_rt_dashboard_specs()}

    def _ready():
        results = _grafana_get("/api/search?type=dash-db")
        uids = {item.get("uid") for item in results}
        if expected_uids <= uids:
            return results
        return None

    dashboards = _wait_until(
        _ready,
        message="Grafana RT operations dashboards were not provisioned in time",
    )
    return {
        **semantic_core,
        "grafana": GRAFANA_URL,
        "dashboards": dashboards,
        "expected_grafana_uids": sorted(expected_uids),
    }


@pytest.fixture(scope="session")
def semantic_stack(
    superset_service: dict[str, Any],
    grafana_service: dict[str, Any],
) -> dict[str, Any]:
    return {
        **superset_service,
        "grafana": grafana_service["grafana"],
        "superset_status": superset_service["status"],
        "grafana_dashboards": grafana_service["dashboards"],
        "expected_grafana_uids": grafana_service["expected_grafana_uids"],
    }


@pytest.fixture(scope="session")
def shipping_port_parity(semantic_core: dict[str, str]) -> dict[str, Any]:
    trino_url = semantic_core["trino"]
    _require_trino_tables("shipping_dev", ("port_performance",), trino_url)
    return {
        "port_by_locode": _trino_map(
            "SELECT locode, SUM(vessel_calls), SUM(total_teu), AVG(avg_dwell_hrs), "
            "AVG(on_time_pct) FROM shipping_dev.gold.port_performance GROUP BY locode",
            trino_url,
        ),
        "total_vessel_calls": _trino_single(
            "SELECT SUM(vessel_calls) FROM shipping_dev.gold.port_performance",
            trino_url,
        )[0],
    }


@pytest.fixture(scope="session")
def shipping_gold_parity(
    semantic_core: dict[str, str],
    shipping_port_parity: dict[str, Any],
) -> dict[str, Any]:
    trino_url = semantic_core["trino"]
    _require_trino_tables(
        "shipping_dev",
        ("voyage_economics", "container_journeys"),
        trino_url,
    )
    return {
        **shipping_port_parity,
        "voyage": _trino_single(
            "SELECT AVG(utilization_pct), AVG(delay_hrs), SUM(teu_proxy) "
            "FROM shipping_dev.gold.voyage_economics",
            trino_url,
        ),
        "journeys": _trino_single(
            "SELECT SUM(transship_count), AVG(total_dwell_hrs) "
            "FROM shipping_dev.gold.container_journeys",
            trino_url,
        ),
    }


@pytest.fixture(scope="session")
def finance_gold_parity(semantic_core: dict[str, str]) -> dict[str, Any]:
    trino_url = semantic_core["trino"]
    _require_trino_tables(
        "finance_dev",
        ("lc_exposure", "portfolio_summary"),
        trino_url,
    )
    return {
        "lc_by_currency": _trino_map(
            "SELECT currency, SUM(lc_count), SUM(total_issued), SUM(total_drawn), "
            "CASE WHEN SUM(total_issued) = 0 THEN 0.0 ELSE "
            "LEAST(100.0, GREATEST(0.0, 100.0 * SUM(total_drawn) / SUM(total_issued))) END "
            "FROM finance_dev.gold.lc_exposure GROUP BY currency",
            trino_url,
        ),
        "portfolio_by_currency": _trino_map(
            "SELECT currency, SUM(lc_count), SUM(issued_amount), SUM(drawn_amount), "
            "CASE WHEN SUM(issued_amount) = 0 THEN 0.0 ELSE "
            "LEAST(100.0, GREATEST(0.0, 100.0 * SUM(drawn_amount) / SUM(issued_amount))) END "
            "FROM finance_dev.gold.portfolio_summary GROUP BY currency",
            trino_url,
        ),
    }


@pytest.fixture(scope="session")
def finance_discrepancy_parity(semantic_core: dict[str, str]) -> dict[str, Any]:
    trino_url = semantic_core["trino"]
    _require_trino_tables(
        "finance_dev",
        ("document_discrepancies_and_causes",),
        trino_url,
    )
    return {
        "discrepancy_by_doc_type": _trino_map(
            "SELECT doc_type, count(*), "
            "SUM(CASE WHEN discrepancy_code <> 'NONE' THEN 1 ELSE 0 END), "
            "CASE WHEN count(*) = 0 THEN 0.0 ELSE 100.0 * "
            "SUM(CASE WHEN discrepancy_code <> 'NONE' THEN 1 ELSE 0 END) / count(*) END "
            "FROM finance_dev.gold.document_discrepancies_and_causes GROUP BY doc_type",
            trino_url,
        ),
        "discrepancy_slices": [
            list(row)
            for row in trino.query(
                "SELECT doc_type, discrepancy_code, discrepancy_reason, count(*) "
                "FROM finance_dev.gold.document_discrepancies_and_causes "
                "WHERE discrepancy_code <> 'NONE' "
                "AND discrepancy_reason IS NOT NULL "
                "GROUP BY doc_type, discrepancy_code, discrepancy_reason",
                trino_url,
            )
        ],
    }


@pytest.fixture(scope="session")
def shipping_rt_parity(semantic_core: dict[str, str]) -> dict[str, Any]:
    trino_url = semantic_core["trino"]
    _require_trino_tables(
        "shipping_dev",
        ("port_performance_rt",),
        trino_url,
        hint=(
            "expected seeded native Iceberg RT tables; run the streaming RT "
            "pipeline and `make run-shipping` / `make run-finance` first"
        ),
    )
    return {
        "by_locode": _trino_map(
            "SELECT locode, SUM(vessel_calls), SUM(total_teu), AVG(avg_dwell_hrs), "
            "AVG(on_time_pct) FROM shipping_dev.gold.port_performance_rt GROUP BY locode",
            trino_url,
        ),
        "total_vessel_calls": _trino_single(
            "SELECT SUM(vessel_calls) FROM shipping_dev.gold.port_performance_rt",
            trino_url,
        )[0],
    }


@pytest.fixture(scope="session")
def finance_rt_parity(semantic_core: dict[str, str]) -> dict[str, Any]:
    trino_url = semantic_core["trino"]
    _require_trino_tables(
        "finance_dev",
        ("document_late_presentation_ops_rt",),
        trino_url,
        hint=(
            "expected seeded native Iceberg RT tables; run the streaming RT "
            "pipeline and `make run-shipping` / `make run-finance` first"
        ),
    )
    return {
        "by_doc_type": _trino_map(
            "SELECT doc_type, count(*), SUM(amount) "
            "FROM finance_dev.gold.document_late_presentation_ops_rt GROUP BY doc_type",
            trino_url,
        ),
        "totals": _trino_single(
            "SELECT COUNT(*), SUM(amount) "
            "FROM finance_dev.gold.document_late_presentation_ops_rt",
            trino_url,
        ),
    }
