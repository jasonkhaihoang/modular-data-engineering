"""AC-29, TC-74: Grafana RT operations dashboard provisioning and RT parity.

Runs against the local Compose semantic stack (Unity Catalog + read-only Trino +
Cube + Grafana). Skips cleanly when Grafana, Cube, Trino or Unity Catalog is
unreachable or when native Iceberg RT tables are absent and cannot be seeded.
Grafana dashboards are rendered from ``dashboards/<domain>/operations_rt.yaml``
and query Cube's SQL API (PostgreSQL wire) through the versioned ``cube-sql``
datasource only.
"""

from __future__ import annotations

import base64
import json
import math
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from data_platform.bi import (
    GRAFANA_DATASOURCE_UID,
    build_grafana_dashboard,
    load_rt_dashboard_specs,
    write_grafana_dashboards,
)
from data_platform.bi.spec import FORBIDDEN_SQL_TOKENS
from data_platform.io import trino
from data_platform.semantic.cube import CubeClient, cube_available, cube_ready

pytestmark = pytest.mark.service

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


def _trino_tables(catalog: str) -> set[str]:
    try:
        return {
            str(row[0])
            for row in trino.query(f"SHOW TABLES FROM {catalog}.gold", TRINO_URL)
        }
    except Exception:
        return set()


def _close(left, right, *, rel: float = 1e-6, abs_: float = 1e-6) -> None:
    assert left is not None, "expected numeric value"
    assert math.isclose(float(left), float(right), rel_tol=rel, abs_tol=abs_), (
        f"{left!r} != {right!r}"
    )


@pytest.fixture(scope="module")
def live_stack():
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
    deadline = time.time() + 30.0
    expected = {"shipping-rt-operations", "finance-rt-operations"}
    while time.time() < deadline:
        try:
            results = _grafana_get("/api/search?type=dash-db")
            if expected <= {item.get("uid") for item in results}:
                return {
                    "grafana": GRAFANA_URL,
                    "cube": CUBE_API_URL,
                    "trino": TRINO_URL,
                    "uc": UNITY_CATALOG_URL,
                }
        except Exception:
            pass
        time.sleep(1.0)
    pytest.fail(
        "Grafana is up but versioned RT dashboards were not provisioned; "
        "run `make bi-grafana-dashboards` before starting Grafana"
    )


@pytest.fixture(scope="module")
def rt_tables(live_stack):
    """Ensure native Iceberg RT tables exist with deterministic seed rows."""
    if "port_performance_rt" in _trino_tables("shipping_dev") and (
        "document_late_presentation_ops_rt" in _trino_tables("finance_dev")
    ):
        yield
        return
    from data_platform.io.spark import get_spark
    from data_platform.streaming.iceberg import ICEBERG_SPARK_PACKAGE, catalog_conf

    conf: dict[str, str] = {}
    conf.update(
        catalog_conf(
            alias="uc_iceberg_ship",
            warehouse="shipping_dev",
            catalog_url=UNITY_CATALOG_URL,
        )
    )
    conf.update(
        catalog_conf(
            alias="uc_iceberg_fin",
            warehouse="finance_dev",
            catalog_url=UNITY_CATALOG_URL,
        )
    )
    spark = get_spark(
        "grafana-rt-operations",
        extra_packages=[ICEBERG_SPARK_PACKAGE],
        extra_conf=conf,
    )
    created: list[str] = []
    shipping = "uc_iceberg_ship.gold.port_performance_rt"
    finance = "uc_iceberg_fin.gold.document_late_presentation_ops_rt"
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS uc_iceberg_ship.gold")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS uc_iceberg_fin.gold")
        if "port_performance_rt" not in _trino_tables("shipping_dev"):
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {shipping} ("
                "locode STRING, month TIMESTAMP, vessel_calls BIGINT, total_teu BIGINT, "
                "avg_dwell_hrs DOUBLE, on_time_pct DOUBLE) USING iceberg"
            )
            if spark.table(shipping).count() == 0:
                spark.sql(
                    f"INSERT INTO {shipping} VALUES "
                    "('SGSIN', TIMESTAMP '2024-01-01 00:00:00', 3, 10, 24.0, 100.0), "
                    "('NLRTM', TIMESTAMP '2024-02-01 00:00:00', 2, 7, 36.5, 50.0)"
                )
            created.append(shipping)
        if "document_late_presentation_ops_rt" not in _trino_tables("finance_dev"):
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {finance} ("
                "presentation_id STRING, lc_id STRING, doc_type STRING, amount DOUBLE, "
                "presented_date TIMESTAMP, discrepancy_code STRING, discrepancy_reason STRING) "
                "USING iceberg"
            )
            if spark.table(finance).count() == 0:
                spark.sql(
                    f"INSERT INTO {finance} VALUES "
                    "('P-RT-1', 'L-1', 'BILL_OF_LADING', 1000.0, "
                    "TIMESTAMP '2024-01-05 00:00:00', 'LATE_PRESENTATION', 'CARRIER_DELAY'), "
                    "('P-RT-2', 'L-2', 'BILL_OF_LADING', 2500.0, "
                    "TIMESTAMP '2024-01-06 00:00:00', 'LATE_PRESENTATION', 'SELLER_PROCESS')"
                )
            created.append(finance)
        yield
    finally:
        for table in created:
            try:
                spark.sql(f"DROP TABLE IF EXISTS {table}")
            except Exception:
                pass
        spark.stop()


@pytest.mark.tc("TC-74")
def test_grafana_rt_dashboards_provisioned_from_versioned_specs(
    live_stack: dict[str, str], tmp_path: Path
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
    assert "requires_buyer_waiver" in finance_sql

    datasource = _grafana_get(f"/api/datasources/uid/{GRAFANA_DATASOURCE_UID}")
    assert datasource["type"] in {"postgres", "grafana-postgresql-datasource"}
    assert datasource["url"] == "cube:15432"
    assert "trino" not in json.dumps(datasource).lower()

    # File provisioning is deterministic/idempotent on re-render.
    first = write_grafana_dashboards(tmp_path)
    first_bytes = {path.name: path.read_bytes() for path in first}
    second = write_grafana_dashboards(tmp_path)
    assert second == first
    assert {path.name: path.read_bytes() for path in second} == first_bytes


@pytest.mark.tc("TC-74")
def test_grafana_rt_queries_match_cube_and_trino(
    live_stack: dict[str, str], rt_tables
) -> None:
    """TC-74, AC-29: RT dashboard queries match Cube/Trino and derived flags."""
    cube = CubeClient(live_stack["cube"])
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
    shipping_trino = trino.query(
        "SELECT SUM(vessel_calls) FROM shipping_dev.gold.port_performance_rt",
        live_stack["trino"],
    )[0][0]
    _close(shipping_cube, shipping_trino)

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
        assert bool(row["requires_buyer_waiver"]) is True, reason
    trino_count = trino.query(
        "SELECT COUNT(*), SUM(amount) FROM finance_dev.gold.document_late_presentation_ops_rt",
        live_stack["trino"],
    )[0]
    _close(sum(int(row["late_presentation_count"]) for row in finance_rows), trino_count[0])
    _close(sum(float(row["late_presentation_amount"]) for row in finance_rows), trino_count[1])
