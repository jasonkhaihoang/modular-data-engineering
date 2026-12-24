"""AC-28, TC-70, TC-71, TC-72, TC-78: service-backed Cube semantic-layer checks.

Runs against the local Compose semantic stack (Unity Catalog + read-only Trino
+ shared Cube loaded with generated shipping/finance domain models). Skips
cleanly when Cube, Trino or Unity Catalog is unreachable, or when seeded gold /
RT tables are absent; fixtures never create or drop tables. Cube queries push
down to Trino with no cache or pre-aggregations, so results match Trino/gold
values and reflect a newly inserted isolated RT probe row on the next query.
"""

from __future__ import annotations

import math
import os
import time
import urllib.request
from pathlib import Path

import pytest

from data_platform.io import trino, uc
from data_platform.semantic.cube import (
    CubeClient,
    cube_available,
    cube_meta_members,
    cube_ready,
)

pytestmark = pytest.mark.service

CUBE_URL = os.environ.get("CUBE_API_URL", "http://localhost:4000")
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
REPO_ROOT = Path(__file__).resolve().parents[3]

SHIPPING_VIEWS = {
    "shipping_port_performance",
    "shipping_voyage_economics",
    "shipping_container_journeys",
    "shipping_port_performance_rt",
}
SHIPPING_CUBES = {
    "shipping_gold_port_performance",
    "shipping_gold_voyage_economics",
    "shipping_gold_container_journeys",
    "shipping_gold_port_performance_rt",
}
FINANCE_VIEWS = {
    "finance_lc_exposure",
    "finance_portfolio_summary",
    "finance_document_discrepancies",
    "finance_discrepancy_causes",
    "finance_document_late_presentation_ops_rt",
}
FINANCE_CUBES = {
    "finance_gold_lc_exposure",
    "finance_gold_portfolio_summary",
    "finance_gold_document_discrepancies",
    "finance_gold_discrepancy_causes",
    "finance_gold_document_late_presentation_ops_rt",
}
SHIPPING_GOLD_TABLES = ("port_performance", "voyage_economics", "container_journeys")
FINANCE_GOLD_TABLES = ("lc_exposure", "portfolio_summary")
FINANCE_DISCREPANCY_TABLE = "document_discrepancies_and_causes"
ALLOWED_REASONS = {
    "LATE_PRESENTATION": {"SELLER_PROCESS", "CARRIER_DELAY", "PORT_DELAY", "UNKNOWN"},
    "AMOUNT_MISMATCH": {"SELLER_PROCESS", "UNKNOWN"},
    "MISSING_DOCUMENT": {"SELLER_PROCESS", "UNKNOWN"},
}


# --- service availability / fixtures -------------------------------------------


def _up(url: str, path: str, timeout: float = 3.0) -> bool:
    try:
        with urllib.request.urlopen(url.rstrip("/") + path, timeout=timeout):
            return True
    except Exception:
        return False


def _trino_up() -> bool:
    return _up(TRINO_URL, "/v1/info")


def _uc_up() -> bool:
    return _up(CATALOG_URL, "/api/2.1/unity-catalog/catalogs")


def _trino_tables(catalog: str) -> set[str]:
    try:
        return {
            str(row[0])
            for row in trino.query(f"SHOW TABLES FROM {catalog}.gold", TRINO_URL)
        }
    except Exception:
        return set()


def _require_trino_tables(
    catalog: str, tables: tuple[str, ...], *, hint: str | None = None
) -> None:
    visible = _trino_tables(catalog)
    missing = [table for table in tables if table not in visible]
    if missing:
        domain = catalog.rsplit("_", 1)[0]
        hint = hint or (
            f"seed with `make run-{domain}` and publish UC UniForm metadata first"
        )
        pytest.skip(f"{catalog}.gold missing {missing}; {hint}")


@pytest.fixture(scope="module")
def cube_client() -> CubeClient:
    if not cube_available(CUBE_URL):
        pytest.skip("Cube not reachable at " + CUBE_URL)
    if not _trino_up():
        pytest.skip("Trino not reachable at " + TRINO_URL)
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    if not cube_ready(CUBE_URL):
        pytest.skip("Cube is not ready (Trino connection check failed) at " + CUBE_URL)
    return CubeClient(CUBE_URL)


@pytest.fixture(scope="module")
def iceberg_spark(cube_client):
    """Spark session with native Iceberg REST catalogs for both domains.

    Used only to insert/delete the isolated RT probe row; this fixture never
    creates or drops tables.
    """
    from data_platform.io.spark import get_spark
    from data_platform.streaming.iceberg import ICEBERG_SPARK_PACKAGE, catalog_conf

    conf: dict[str, str] = {}
    conf.update(
        catalog_conf(
            alias="uc_iceberg_ship",
            warehouse="shipping_dev",
            catalog_url=CATALOG_URL,
        )
    )
    conf.update(
        catalog_conf(
            alias="uc_iceberg_fin",
            warehouse="finance_dev",
            catalog_url=CATALOG_URL,
        )
    )
    spark = get_spark(
        "cube-semantic-iceberg",
        extra_packages=[ICEBERG_SPARK_PACKAGE],
        extra_conf=conf,
    )
    try:
        yield spark
    finally:
        spark.stop()


@pytest.fixture(scope="module")
def rt_tables(cube_client):
    """Require seeded native Iceberg `*_rt` tables for parity/freshness checks."""
    rt_hint = (
        "expected seeded native Iceberg RT tables; run the streaming RT "
        "pipeline and `make run-shipping` / `make run-finance` first"
    )
    _require_trino_tables("shipping_dev", ("port_performance_rt",), hint=rt_hint)
    _require_trino_tables(
        "finance_dev", ("document_late_presentation_ops_rt",), hint=rt_hint
    )
    return {
        "shipping": "uc_iceberg_ship.gold.port_performance_rt",
        "finance": "uc_iceberg_fin.gold.document_late_presentation_ops_rt",
    }


@pytest.fixture(scope="module")
def finance_discrepancy_table(cube_client) -> str:
    """Require the seeded finance discrepancy fact table (no synthetic tables)."""
    _require_trino_tables("finance_dev", (FINANCE_DISCREPANCY_TABLE,))
    return f"finance_dev.gold.{FINANCE_DISCREPANCY_TABLE}"


# --- result normalization helpers ---------------------------------------------


def _member_value(row: dict, member: str):
    """Read a member from REST/GraphQL/SQL rows (prefixed or short key)."""
    if member in row:
        return row[member]
    short = member.split(".")[-1]
    if short in row:
        return row[short]
    matches = [value for key, value in row.items() if key.split(".")[-1] == short]
    if len(matches) == 1:
        return matches[0]
    raise AssertionError(f"member {member!r} missing from row {row!r}")


def _as_float(value) -> float:
    assert value is not None, "expected a numeric value, got None"
    return float(value)


def _close(left, right, *, rel: float = 1e-6, abs_: float = 1e-6) -> None:
    assert math.isclose(_as_float(left), _as_float(right), rel_tol=rel, abs_tol=abs_), (
        f"{left!r} != {right!r}"
    )


def _rows_by_dimension(rows: list[dict], member: str) -> dict[str, dict]:
    return {str(_member_value(row, member)): row for row in rows}


def _graphql_rows(cube_client: CubeClient, view: str, fields: list[str]) -> list[dict]:
    """Query Cube GraphQL and unwrap the `cube: [{view: {fields}}]` row shape."""
    query = "{ cube { " + view + " { " + " ".join(fields) + " } } }"
    data = cube_client.graphql(query)
    entries = data.get("cube") or []
    rows: list[dict] = []
    for entry in entries:
        if isinstance(entry, dict) and view in entry:
            inner = entry[view]
            if isinstance(inner, list):
                rows.extend(inner)
            else:
                rows.append(inner)
        elif isinstance(entry, dict):
            rows.append(entry)
    return rows


def _trino_map(sql: str, key_index: int = 0) -> dict[str, list]:
    return {
        str(row[key_index]): list(row)
        for row in trino.query(sql, TRINO_URL)
    }


def _trino_single(sql: str) -> list:
    rows = trino.query(sql, TRINO_URL)
    assert rows, f"Trino returned no rows for {sql}"
    return list(rows[0])


# --- model loading / pushdown (TC-70, TC-71) -----------------------------------


@pytest.mark.tc("TC-70")
def test_model_load_exposes_both_domains_without_pre_aggregations(cube_client):
    """TC-70, AC-28: Cube loads both domains' generated views/cubes with no pre-aggs."""
    meta = cube_client.meta()
    members = cube_meta_members(meta)

    expected_views = SHIPPING_VIEWS | FINANCE_VIEWS
    expected_cubes = SHIPPING_CUBES | FINANCE_CUBES
    missing_views = sorted(expected_views - set(members))
    missing_cubes = sorted(expected_cubes - set(members))
    assert not missing_views, f"Cube views not loaded: {missing_views}"
    assert not missing_cubes, f"Cube cubes not loaded: {missing_cubes}"

    for name in expected_views:
        entry = members[name]
        assert entry.get("type") == "view", name
        assert name.startswith(("shipping_", "finance_")), name
        assert not entry.get("preAggregations"), name
    for name in expected_cubes:
        entry = members[name]
        assert entry.get("type") == "cube", name
        assert name.startswith(("shipping_", "finance_")), name
        assert not entry.get("preAggregations"), name
    # No cube or view anywhere carries a pre-aggregation or cache entry.
    for name, entry in members.items():
        assert not entry.get("preAggregations"), f"{name} has pre-aggregations"

    # Member surfaces come from the domain-prefixed Ossie models.
    shipping = members["shipping_port_performance"]
    assert {
        "vessel_calls",
        "total_teu",
        "avg_dwell_hrs",
        "on_time_pct",
    } <= {measure["name"].split(".")[-1] for measure in shipping["measures"]}
    finance = members["finance_document_discrepancies"]
    assert {
        "presentation_count",
        "discrepancy_count",
        "discrepancy_rate_pct",
    } <= {measure["name"].split(".")[-1] for measure in finance["measures"]}


@pytest.mark.tc("TC-71")
def test_cube_sql_preview_pushes_down_to_both_domain_catalogs(cube_client):
    """TC-71, AC-28: Cube compiles SQL over one Trino connection for both catalogs."""
    shipping_query = {
        "measures": ["shipping_port_performance.total_teu"],
        "dimensions": ["shipping_port_performance.locode"],
    }
    shipping_sql = CubeClient.preview_sql(cube_client.sql_preview(shipping_query))
    assert "shipping_dev.gold.port_performance" in shipping_sql, shipping_sql

    finance_query = {
        "measures": ["finance_portfolio_summary.issued_amount"],
        "dimensions": ["finance_portfolio_summary.currency"],
    }
    finance_sql = CubeClient.preview_sql(cube_client.sql_preview(finance_query))
    assert "finance_dev.gold.portfolio_summary" in finance_sql, finance_sql


# --- KPI parity across SQL / REST / GraphQL (TC-70, AC-28) --------------------


def _assert_shipping_port_parity(cube_client, view: str, table: str) -> None:
    measures = ["vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"]
    rest_rows = cube_client.load(
        {
            "dimensions": [f"{view}.locode"],
            "measures": [f"{view}.{measure}" for measure in measures],
            "order": {f"{view}.locode": "asc"},
        }
    )
    sql_rows = cube_client.sql(
        "SELECT locode, "
        + ", ".join(f"MEASURE({measure}) AS {measure}" for measure in measures)
        + f" FROM {view} GROUP BY locode"
    )
    graphql_rows = _graphql_rows(cube_client, view, ["locode"] + measures)
    trino_rows = _trino_map(
        f"SELECT locode, SUM(vessel_calls), SUM(total_teu), AVG(avg_dwell_hrs), "
        f"AVG(on_time_pct) FROM {table} GROUP BY locode"
    )
    assert rest_rows, "Cube REST returned no shipping KPI rows"
    assert trino_rows, "Trino returned no shipping KPI rows"
    assert len(rest_rows) == len(sql_rows) == len(graphql_rows) == len(trino_rows)

    rest_map = _rows_by_dimension(rest_rows, f"{view}.locode")
    sql_map = _rows_by_dimension(sql_rows, "locode")
    graphql_map = _rows_by_dimension(graphql_rows, "locode")
    assert set(rest_map) == set(sql_map) == set(graphql_map) == set(trino_rows)

    for locode, expected in trino_rows.items():
        assert str(expected[0]) == locode
        for index, measure in enumerate(measures, start=1):
            _close(_member_value(rest_map[locode], f"{view}.{measure}"), expected[index])
            _close(_member_value(sql_map[locode], measure), expected[index])
            _close(_member_value(graphql_map[locode], measure), expected[index])


@pytest.mark.tc("TC-70")
def test_shipping_gold_kpi_parity_across_rest_sql_graphql(cube_client):
    """TC-70, AC-28: shipping gold KPIs match Trino via REST, SQL and GraphQL."""
    _require_trino_tables("shipping_dev", SHIPPING_GOLD_TABLES[:1])
    _assert_shipping_port_parity(
        cube_client, "shipping_port_performance", "shipping_dev.gold.port_performance"
    )

    # Remaining shipping gold views: REST measures match Trino aggregates.
    voyage = cube_client.load(
        {
            "measures": [
                "shipping_voyage_economics.utilization_pct",
                "shipping_voyage_economics.delay_hrs",
                "shipping_voyage_economics.teu_proxy",
            ]
        }
    )[0]
    voyage_expected = _trino_single(
        "SELECT AVG(utilization_pct), AVG(delay_hrs), SUM(teu_proxy) "
        "FROM shipping_dev.gold.voyage_economics"
    )
    for measure, expected in zip(
        ("utilization_pct", "delay_hrs", "teu_proxy"), voyage_expected
    ):
        _close(
            _member_value(voyage, f"shipping_voyage_economics.{measure}"), expected
        )

    journeys = cube_client.load(
        {
            "measures": [
                "shipping_container_journeys.transship_count",
                "shipping_container_journeys.total_dwell_hrs",
            ]
        }
    )[0]
    journeys_expected = _trino_single(
        "SELECT SUM(transship_count), AVG(total_dwell_hrs) "
        "FROM shipping_dev.gold.container_journeys"
    )
    for measure, expected in zip(
        ("transship_count", "total_dwell_hrs"), journeys_expected
    ):
        _close(
            _member_value(journeys, f"shipping_container_journeys.{measure}"),
            expected,
        )


@pytest.mark.tc("TC-70")
def test_finance_gold_kpi_parity_across_rest_sql_graphql(cube_client):
    """TC-70, AC-28: finance gold KPIs match Trino via REST, SQL and GraphQL."""
    _require_trino_tables("finance_dev", FINANCE_GOLD_TABLES)
    measures = ["lc_count", "total_issued", "total_drawn", "utilization_pct"]
    rest_rows = cube_client.load(
        {
            "dimensions": ["finance_lc_exposure.currency"],
            "measures": [f"finance_lc_exposure.{measure}" for measure in measures],
        }
    )
    sql_rows = cube_client.sql(
        "SELECT currency, "
        + ", ".join(f"MEASURE({measure}) AS {measure}" for measure in measures)
        + " FROM finance_lc_exposure GROUP BY currency"
    )
    graphql_rows = _graphql_rows(
        cube_client, "finance_lc_exposure", ["currency"] + measures
    )
    trino_rows = _trino_map(
        "SELECT currency, SUM(lc_count), SUM(total_issued), SUM(total_drawn), "
        "CASE WHEN SUM(total_issued) = 0 THEN 0.0 ELSE "
        "LEAST(100.0, GREATEST(0.0, 100.0 * SUM(total_drawn) / SUM(total_issued))) END "
        "FROM finance_dev.gold.lc_exposure GROUP BY currency"
    )
    assert rest_rows and trino_rows
    assert len(rest_rows) == len(sql_rows) == len(graphql_rows) == len(trino_rows)
    rest_map = _rows_by_dimension(rest_rows, "finance_lc_exposure.currency")
    sql_map = _rows_by_dimension(sql_rows, "currency")
    graphql_map = _rows_by_dimension(graphql_rows, "currency")
    assert set(rest_map) == set(sql_map) == set(graphql_map) == set(trino_rows)
    for currency, expected in trino_rows.items():
        for index, measure in enumerate(measures, start=1):
            _close(
                _member_value(rest_map[currency], f"finance_lc_exposure.{measure}"),
                expected[index],
            )
            _close(_member_value(sql_map[currency], measure), expected[index])
            _close(_member_value(graphql_map[currency], measure), expected[index])

    # Portfolio summary: REST + SQL match Trino per currency.
    summary_measures = ["lc_count", "issued_amount", "drawn_amount", "utilization_pct"]
    summary_rest = cube_client.load(
        {
            "dimensions": ["finance_portfolio_summary.currency"],
            "measures": [
                f"finance_portfolio_summary.{measure}" for measure in summary_measures
            ],
        }
    )
    summary_sql = cube_client.sql(
        "SELECT currency, "
        + ", ".join(
            f"MEASURE({measure}) AS {measure}" for measure in summary_measures
        )
        + " FROM finance_portfolio_summary GROUP BY currency"
    )
    summary_trino = _trino_map(
        "SELECT currency, SUM(lc_count), SUM(issued_amount), SUM(drawn_amount), "
        "CASE WHEN SUM(issued_amount) = 0 THEN 0.0 ELSE "
        "LEAST(100.0, GREATEST(0.0, 100.0 * SUM(drawn_amount) / SUM(issued_amount))) END "
        "FROM finance_dev.gold.portfolio_summary GROUP BY currency"
    )
    assert len(summary_rest) == len(summary_sql) == len(summary_trino)
    rest_summary = _rows_by_dimension(
        summary_rest, "finance_portfolio_summary.currency"
    )
    sql_summary = _rows_by_dimension(summary_sql, "currency")
    assert set(rest_summary) == set(sql_summary) == set(summary_trino)
    for currency, expected in summary_trino.items():
        for index, measure in enumerate(summary_measures, start=1):
            _close(
                _member_value(
                    rest_summary[currency], f"finance_portfolio_summary.{measure}"
                ),
                expected[index],
            )
            _close(_member_value(sql_summary[currency], measure), expected[index])


@pytest.mark.tc("TC-70")
def test_rt_product_kpi_parity_when_rt_tables_present(cube_client, rt_tables):
    """TC-70, AC-28: *_rt products match Trino across REST/SQL/GraphQL."""
    _assert_shipping_port_parity(
        cube_client,
        "shipping_port_performance_rt",
        "shipping_dev.gold.port_performance_rt",
    )

    rest_rows = cube_client.load(
        {
            "dimensions": ["finance_document_late_presentation_ops_rt.doc_type"],
            "measures": [
                "finance_document_late_presentation_ops_rt.late_presentation_count",
                "finance_document_late_presentation_ops_rt.late_presentation_amount",
            ],
        }
    )
    sql_rows = cube_client.sql(
        "SELECT doc_type, MEASURE(late_presentation_count) AS late_presentation_count, "
        "MEASURE(late_presentation_amount) AS late_presentation_amount "
        "FROM finance_document_late_presentation_ops_rt GROUP BY doc_type"
    )
    graphql_rows = _graphql_rows(
        cube_client,
        "finance_document_late_presentation_ops_rt",
        ["doc_type", "late_presentation_count", "late_presentation_amount"],
    )
    trino_rows = _trino_map(
        "SELECT doc_type, count(*), SUM(amount) "
        "FROM finance_dev.gold.document_late_presentation_ops_rt GROUP BY doc_type"
    )
    rest_map = _rows_by_dimension(
        rest_rows, "finance_document_late_presentation_ops_rt.doc_type"
    )
    sql_map = _rows_by_dimension(sql_rows, "doc_type")
    graphql_map = _rows_by_dimension(graphql_rows, "doc_type")
    assert set(rest_map) == set(sql_map) == set(graphql_map) == set(trino_rows)
    for doc_type, expected in trino_rows.items():
        for index, measure in enumerate(
            ("late_presentation_count", "late_presentation_amount"), start=1
        ):
            _close(
                _member_value(
                    rest_map[doc_type],
                    f"finance_document_late_presentation_ops_rt.{measure}",
                ),
                expected[index],
            )
            _close(_member_value(sql_map[doc_type], measure), expected[index])
            _close(_member_value(graphql_map[doc_type], measure), expected[index])


# --- pushdown / no-cache freshness (TC-71, AC-28) -----------------------------


def _wait_for_trino_scalar(sql: str, expected, timeout: float = 30.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            rows = trino.query(sql, TRINO_URL)
            if rows and rows[0][0] == expected:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


@pytest.mark.tc("TC-71")
def test_updated_rt_row_is_visible_on_next_cube_query(
    cube_client, rt_tables, iceberg_spark
):
    """TC-71, AC-28: an isolated RT probe row is visible on the next Cube query (no cache)."""
    spark = iceberg_spark
    trino_table = "shipping_dev.gold.port_performance_rt"
    spark_table = rt_tables["shipping"]
    probe_locode = "ZZPRB"
    probe_vessel_calls = 7

    def cube_probe_total() -> int:
        rows = cube_client.load(
            {
                "measures": ["shipping_port_performance_rt.vessel_calls"],
                "filters": [
                    {
                        "member": "shipping_port_performance_rt.locode",
                        "operator": "equals",
                        "values": [probe_locode],
                    }
                ],
            }
        )
        if not rows:
            return 0
        value = _member_value(
            rows[0], "shipping_port_performance_rt.vessel_calls"
        )
        return 0 if value is None else int(round(_as_float(value)))

    def cube_sql_probe_total() -> int:
        rows = cube_client.sql(
            "SELECT MEASURE(vessel_calls) AS vessel_calls "
            "FROM shipping_port_performance_rt "
            f"WHERE locode = '{probe_locode}' GROUP BY locode"
        )
        if not rows:
            return 0
        return int(round(_as_float(_member_value(rows[0], "vessel_calls"))))

    def trino_probe_total() -> int:
        return int(
            trino.query(
                f"SELECT COALESCE(SUM(vessel_calls), 0) FROM {trino_table} "
                f"WHERE locode = '{probe_locode}'",
                TRINO_URL,
            )[0][0]
        )

    def delete_probe() -> None:
        spark.sql(f"DELETE FROM {spark_table} WHERE locode = '{probe_locode}'")

    def wait_for_probe(expected: int) -> None:
        assert _wait_for_trino_scalar(
            f"SELECT COALESCE(SUM(vessel_calls), 0) FROM {trino_table} "
            f"WHERE locode = '{probe_locode}'",
            expected,
        ), f"Trino did not observe probe RT row total {expected}"

    # Clear any stale probe row from an interrupted run; seeded rows are never touched.
    delete_probe()
    wait_for_probe(0)
    assert cube_probe_total() == 0

    try:
        spark.sql(
            f"INSERT INTO {spark_table} VALUES "
            f"('{probe_locode}', TIMESTAMP '2099-01-01 00:00:00', "
            f"{probe_vessel_calls}, 11, 1.5, 100.0)"
        )
        wait_for_probe(probe_vessel_calls)
        # Next Cube query must reflect the probe row on every API: no cache.
        assert cube_probe_total() == probe_vessel_calls
        assert cube_sql_probe_total() == probe_vessel_calls
        graphql_rows = _graphql_rows(
            cube_client, "shipping_port_performance_rt", ["locode", "vessel_calls"]
        )
        graphql_total = sum(
            int(round(_as_float(_member_value(row, "vessel_calls"))))
            for row in graphql_rows
        )
        trino_total = int(
            trino.query(
                f"SELECT COALESCE(SUM(vessel_calls), 0) FROM {trino_table}",
                TRINO_URL,
            )[0][0]
        )
        assert graphql_total == trino_total
    finally:
        try:
            delete_probe()
            wait_for_probe(0)
            assert cube_probe_total() == 0
        except Exception:  # pragma: no cover - best-effort restore
            pass


# --- read-only boundary (TC-72, AC-28) ----------------------------------------


def _lake_snapshot() -> dict[str, int]:
    lake = REPO_ROOT / "data" / "lake"
    if not lake.is_dir():
        return {}
    versions: dict[str, int] = {}
    for log_dir in lake.rglob("_delta_log"):
        table_dir = log_dir.parent
        numbers = [
            int(path.stem)
            for path in log_dir.glob("*.json")
            if path.stem.isdigit()
        ]
        if numbers:
            versions[str(table_dir.relative_to(lake))] = max(numbers)
    return dict(sorted(versions.items()))


def _catalog_snapshot() -> dict[str, list[str]]:
    snapshot: dict[str, list[str]] = {}
    for catalog in ("shipping_dev", "finance_dev"):
        try:
            snapshot[catalog] = sorted(uc.list_tables(CATALOG_URL, catalog=catalog))
        except Exception:
            snapshot[catalog] = []
    return snapshot


@pytest.mark.tc("TC-72")
def test_cube_read_only_boundary_leaves_lake_and_catalog_unchanged(cube_client):
    """TC-72, AC-28: no pre-aggregations; Cube reads leave lake/catalog snapshots unchanged."""
    _require_trino_tables("shipping_dev", SHIPPING_GOLD_TABLES[:1])

    def assert_no_pre_aggregations() -> None:
        members = cube_meta_members(cube_client.meta())
        for name, entry in members.items():
            assert not entry.get("preAggregations"), f"{name} exposes pre-aggregations"

    assert_no_pre_aggregations()
    lake_before = _lake_snapshot()
    catalog_before = _catalog_snapshot() if _uc_up() else None

    # Read queries through Cube REST/SQL are our read-only integration contract.
    rest_rows = cube_client.load(
        {
            "dimensions": ["shipping_port_performance.locode"],
            "measures": ["shipping_port_performance.total_teu"],
        }
    )
    assert rest_rows, "Cube REST returned no shipping rows"
    sql_rows = cube_client.sql(
        "SELECT locode, MEASURE(total_teu) AS total_teu "
        "FROM shipping_port_performance GROUP BY locode"
    )
    assert sql_rows, "Cube SQL returned no shipping rows"

    assert_no_pre_aggregations()
    if lake_before:
        assert _lake_snapshot() == lake_before
    if catalog_before is not None:
        assert _catalog_snapshot() == catalog_before


# --- finance semantic-view edge queries (TC-78, AC-28) ------------------------


@pytest.mark.tc("TC-78")
def test_finance_discrepancy_views_match_trino_and_reconcile(
    cube_client, finance_discrepancy_table
):
    """TC-78, AC-28: finance discrepancy views match Trino and reconcile cause slices."""
    trino_table = finance_discrepancy_table
    measures = ["presentation_count", "discrepancy_count", "discrepancy_rate_pct"]

    # Overall discrepancy view: REST + SQL match Trino per doc_type; NONE included
    # in the presentation_count denominator and excluded from discrepancy_count.
    rest = cube_client.load(
        {
            "dimensions": ["finance_document_discrepancies.doc_type"],
            "measures": [
                f"finance_document_discrepancies.{measure}" for measure in measures
            ],
        }
    )
    sql_rows = cube_client.sql(
        "SELECT doc_type, "
        + ", ".join(f"MEASURE({measure}) AS {measure}" for measure in measures)
        + " FROM finance_document_discrepancies GROUP BY doc_type"
    )
    trino_rows = _trino_map(
        "SELECT doc_type, count(*), "
        "SUM(CASE WHEN discrepancy_code <> 'NONE' THEN 1 ELSE 0 END), "
        "CASE WHEN count(*) = 0 THEN 0.0 ELSE 100.0 * "
        "SUM(CASE WHEN discrepancy_code <> 'NONE' THEN 1 ELSE 0 END) / count(*) END "
        f"FROM {trino_table} GROUP BY doc_type"
    )
    assert rest and trino_rows
    rest_map = _rows_by_dimension(rest, "finance_document_discrepancies.doc_type")
    sql_map = _rows_by_dimension(sql_rows, "doc_type")
    assert set(rest_map) == set(sql_map) == set(trino_rows)
    for doc_type, expected in trino_rows.items():
        for index, measure in enumerate(measures, start=1):
            _close(
                _member_value(
                    rest_map[doc_type], f"finance_document_discrepancies.{measure}"
                ),
                expected[index],
            )
            _close(_member_value(sql_map[doc_type], measure), expected[index])
        presentation_count = int(
            _member_value(
                rest_map[doc_type],
                "finance_document_discrepancies.presentation_count",
            )
        )
        discrepancy_count = int(
            _member_value(
                rest_map[doc_type],
                "finance_document_discrepancies.discrepancy_count",
            )
        )
        rate = _as_float(
            _member_value(
                rest_map[doc_type],
                "finance_document_discrepancies.discrepancy_rate_pct",
            )
        )
        assert 0 <= discrepancy_count <= presentation_count
        assert 0.0 <= rate <= 100.0
        if presentation_count and discrepancy_count == 0:
            assert rate == 0.0

    # The cause view at doc_type grain shares the cohort denominator: identical
    # metrics to the overall discrepancy view and Trino.
    cause_cohort_sql = cube_client.sql(
        "SELECT doc_type, "
        + ", ".join(f"MEASURE({measure}) AS {measure}" for measure in measures)
        + " FROM finance_discrepancy_causes GROUP BY doc_type"
    )
    cause_cohort = _rows_by_dimension(cause_cohort_sql, "doc_type")
    assert set(cause_cohort) == set(rest_map)
    for doc_type, expected in trino_rows.items():
        for index, measure in enumerate(measures, start=1):
            _close(_member_value(cause_cohort[doc_type], measure), expected[index])

    # Cause slices exclude NONE, keep only allowed code/reason pairs, and reconcile
    # to the overall discrepancy count/rate per doc_type cohort.
    slices = cube_client.sql(
        "SELECT doc_type, discrepancy_code, discrepancy_reason, "
        "MEASURE(discrepancy_count) AS discrepancy_count "
        "FROM finance_discrepancy_causes "
        "WHERE discrepancy_code IS NOT NULL AND discrepancy_reason IS NOT NULL "
        "GROUP BY doc_type, discrepancy_code, discrepancy_reason"
    )
    assert slices, "expected non-NONE discrepancy cause slices"
    trino_slices = trino.query(
        "SELECT doc_type, discrepancy_code, discrepancy_reason, count(*) "
        f"FROM {trino_table} WHERE discrepancy_code <> 'NONE' "
        "AND discrepancy_reason IS NOT NULL "
        "GROUP BY doc_type, discrepancy_code, discrepancy_reason",
        TRINO_URL,
    )
    cube_slice_counts = {
        (
            str(_member_value(row, "doc_type")),
            str(_member_value(row, "discrepancy_code")),
            str(_member_value(row, "discrepancy_reason")),
        ): int(_member_value(row, "discrepancy_count"))
        for row in slices
    }
    trino_slice_counts = {
        (str(doc_type), str(code), str(reason)): int(count)
        for doc_type, code, reason, count in trino_slices
    }
    assert cube_slice_counts == trino_slice_counts
    for (doc_type, code, reason), count in cube_slice_counts.items():
        assert code != "NONE", "NONE leaked into discrepancy causes"
        assert reason in ALLOWED_REASONS[code], (code, reason)
        assert count >= 0

    for doc_type, expected in trino_rows.items():
        cohort_presentation = int(expected[1])
        cohort_discrepancy = int(expected[2])
        cohort_rate = _as_float(expected[3])
        doc_slices = {
            key: count
            for key, count in cube_slice_counts.items()
            if key[0] == doc_type
        }
        assert sum(doc_slices.values()) == cohort_discrepancy, doc_type
        if cohort_discrepancy == 0:
            assert not doc_slices, f"{doc_type}: all-NONE cohort leaked cause rows"
            assert cohort_rate == 0.0
        else:
            realised_rate = sum(
                100.0 * count / cohort_presentation for count in doc_slices.values()
            )
            _close(realised_rate, cohort_rate)
