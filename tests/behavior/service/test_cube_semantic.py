"""AC-28, TC-70, TC-71, TC-72, TC-78: service-backed Cube semantic-layer checks.

Runs against the local Compose semantic stack (Unity Catalog + read-only Trino
+ shared Cube loaded with generated shipping/finance domain models). Skips
cleanly when Cube, Trino or Unity Catalog is unreachable, or when seeded gold /
RT tables are absent. Cube queries push down to Trino with no cache or
pre-aggregations, so results match Trino/gold values and reflect updated rows
on the next query.
"""

from __future__ import annotations

import math
import os
import time
import urllib.request
from pathlib import Path

import pytest

from data_platform.io import paths, trino, uc
from data_platform.semantic.cube import (
    CubeClient,
    CubeQueryError,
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


def _require_trino_tables(catalog: str, tables: tuple[str, ...]) -> None:
    visible = _trino_tables(catalog)
    missing = [table for table in tables if table not in visible]
    if missing:
        domain = catalog.rsplit("_", 1)[0]
        pytest.skip(
            f"{catalog}.gold missing {missing}; seed with `make run-{domain}` and "
            "publish UC UniForm metadata first"
        )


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

    Only native Iceberg `*_rt` / test-world probe tables are created here; when
    seeded Stack tables already exist they are reused unchanged.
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
def rt_tables(iceberg_spark):
    """Ensure native Iceberg `*_rt` tables exist with seed rows for parity/freshness."""
    spark = iceberg_spark
    created: list[str] = []
    shipping = "uc_iceberg_ship.gold.port_performance_rt"
    finance = "uc_iceberg_fin.gold.document_late_presentation_ops_rt"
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
    try:
        yield {
            "spark": spark,
            "shipping": shipping,
            "finance": finance,
        }
    finally:
        for table in created:
            try:
                spark.sql(f"DROP TABLE IF EXISTS {table}")
            except Exception:  # pragma: no cover - best effort cleanup
                pass


@pytest.fixture(scope="module")
def finance_discrepancy_table(iceberg_spark):
    """Use seeded finance discrepancy fact or create a deterministic probe table.

    When `finance_dev.gold.document_discrepancies_and_causes` is absent (before
    the batch gold slice is materialized), native Iceberg seed rows exercise the
    TC-78 edge cohorts: NONE rows, an all-NONE doc_type cohort, and cause slices.
    """
    spark = iceberg_spark
    table = "uc_iceberg_fin.gold.document_discrepancies_and_causes"
    created = False
    if FINANCE_DISCREPANCY_TABLE not in _trino_tables("finance_dev"):
        spark.sql("CREATE NAMESPACE IF NOT EXISTS uc_iceberg_fin.gold")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} ("
            "presentation_id STRING, presented_date TIMESTAMP, doc_type STRING, "
            "discrepancy_code STRING, discrepancy_reason STRING) USING iceberg"
        )
        if spark.table(table).count() == 0:
            spark.sql(
                f"INSERT INTO {table} VALUES "
                "('P1', TIMESTAMP '2024-01-03 00:00:00', 'INVOICE', 'NONE', NULL), "
                "('P2', TIMESTAMP '2024-01-10 00:00:00', 'INVOICE', 'LATE_PRESENTATION', 'CARRIER_DELAY'), "
                "('P3', TIMESTAMP '2024-01-18 00:00:00', 'INVOICE', 'LATE_PRESENTATION', 'PORT_DELAY'), "
                "('P4', TIMESTAMP '2024-01-25 00:00:00', 'INVOICE', 'NONE', NULL), "
                "('P5', TIMESTAMP '2024-01-07 00:00:00', 'BILL_OF_LADING', 'AMOUNT_MISMATCH', 'SELLER_PROCESS'), "
                "('P6', TIMESTAMP '2024-01-14 00:00:00', 'BILL_OF_LADING', 'NONE', NULL), "
                "('P7', TIMESTAMP '2024-02-02 00:00:00', 'INVOICE', 'MISSING_DOCUMENT', 'UNKNOWN'), "
                "('P8', TIMESTAMP '2024-02-19 00:00:00', 'INVOICE', 'NONE', NULL), "
                "('P9', TIMESTAMP '2024-02-21 00:00:00', 'INVOICE', 'NONE', NULL), "
                "('P10', TIMESTAMP '2024-03-05 00:00:00', 'INSURANCE', 'NONE', NULL), "
                "('P11', TIMESTAMP '2024-03-18 00:00:00', 'INSURANCE', 'NONE', NULL)"
            )
        created = True
    try:
        yield spark
    finally:
        if created:
            try:
                spark.sql(f"DROP TABLE IF EXISTS {table}")
            except Exception:  # pragma: no cover - best effort cleanup
                pass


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
    shipping_preview = cube_client.sql_preview(shipping_query)
    shipping_sql = CubeClient.preview_sql(shipping_preview)
    assert "shipping_dev.gold.port_performance" in shipping_sql, shipping_sql
    assert shipping_preview["sql"].get("preAggregations") == []
    assert shipping_preview["sql"].get("external") is False

    finance_query = {
        "measures": ["finance_portfolio_summary.issued_amount"],
        "dimensions": ["finance_portfolio_summary.currency"],
    }
    finance_preview = cube_client.sql_preview(finance_query)
    finance_sql = CubeClient.preview_sql(finance_preview)
    assert "finance_dev.gold.portfolio_summary" in finance_sql, finance_sql
    assert finance_preview["sql"].get("preAggregations") == []
    assert finance_preview["sql"].get("external") is False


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
def test_updated_rt_row_is_visible_on_next_cube_query(cube_client, rt_tables):
    """TC-71, AC-28: an updated RT row is visible on the next Cube query (no cache)."""
    spark = rt_tables["spark"]
    table = "port_performance_rt"
    if table not in _trino_tables("shipping_dev"):
        pytest.skip(f"shipping_dev.gold.{table} missing; could not materialize RT table")

    row = trino.query(
        f"SELECT locode, CAST(month AS VARCHAR), vessel_calls "
        f"FROM shipping_dev.gold.{table} ORDER BY locode, month LIMIT 1",
        TRINO_URL,
    )[0]
    locode, month_text, original = str(row[0]), str(row[1]), int(row[2])
    delta = 7
    filter_ = [
        {
            "member": "shipping_port_performance_rt.locode",
            "operator": "equals",
            "values": [locode],
        }
    ]
    query = {
        "measures": ["shipping_port_performance_rt.vessel_calls"],
        "filters": filter_,
    }

    def cube_total() -> int:
        rows = cube_client.load(query)
        return int(
            round(
                _as_float(
                    _member_value(
                        rows[0], "shipping_port_performance_rt.vessel_calls"
                    )
                )
            )
        )

    def cube_sql_total() -> int:
        rows = cube_client.sql(
            "SELECT MEASURE(vessel_calls) AS vessel_calls "
            "FROM shipping_port_performance_rt "
            f"WHERE locode = '{locode}' GROUP BY locode"
        )
        return int(round(_as_float(_member_value(rows[0], "vessel_calls"))))

    def cube_graphql_total() -> int:
        rows = _graphql_rows(
            cube_client, "shipping_port_performance_rt", ["vessel_calls"]
        )
        return int(round(_as_float(_member_value(rows[0], "vessel_calls"))))

    baseline = cube_total()
    assert baseline == cube_sql_total()
    assert baseline == int(
        trino.query(
            f"SELECT SUM(vessel_calls) FROM shipping_dev.gold.{table} "
            f"WHERE locode = '{locode}'",
            TRINO_URL,
        )[0][0]
    )

    def set_row(value: int) -> None:
        spark.sql(
            f"UPDATE {rt_tables['shipping']} SET vessel_calls = {value} "
            f"WHERE locode = '{locode}' AND month = TIMESTAMP '{month_text}'"
        )

    try:
        set_row(original + delta)
        expected_after = baseline + delta
        assert _wait_for_trino_scalar(
            f"SELECT SUM(vessel_calls) FROM shipping_dev.gold.{table} "
            f"WHERE locode = '{locode}'",
            expected_after,
        ), "Trino did not observe the updated RT row"
        # Next Cube query must reflect the update on every API: no cache.
        assert cube_total() == expected_after
        assert cube_sql_total() == expected_after
        trino_total = int(
            trino.query(
                f"SELECT SUM(vessel_calls) FROM shipping_dev.gold.{table}",
                TRINO_URL,
            )[0][0]
        )
        assert cube_graphql_total() == trino_total
    finally:
        try:
            set_row(original)
            _wait_for_trino_scalar(
                f"SELECT SUM(vessel_calls) FROM shipping_dev.gold.{table} "
                f"WHERE locode = '{locode}'",
                baseline,
            )
            assert cube_total() == baseline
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
def test_cube_read_only_boundary_rejects_writes_and_leaves_state_unchanged(cube_client):
    """TC-72, AC-28: Cube rejects writes and leaves Cube/Trino/lake/catalog read-only."""
    members = cube_meta_members(cube_client.meta())
    for name, entry in members.items():
        assert not entry.get("preAggregations"), f"{name} exposes pre-aggregations"

    lake_before = _lake_snapshot()
    catalog_before = _catalog_snapshot() if _uc_up() else None

    write_statements = [
        "CREATE TABLE cube_probe (id INTEGER)",
        "INSERT INTO shipping_port_performance (locode) VALUES ('ZZZZZ')",
        "UPDATE shipping_port_performance SET locode = 'ZZZZZ' WHERE locode = 'SGSIN'",
        "DELETE FROM shipping_port_performance WHERE locode = 'SGSIN'",
        "DROP TABLE shipping_port_performance",
    ]
    rejected = []
    for statement in write_statements:
        with pytest.raises(CubeQueryError) as excinfo:
            cube_client.sql(statement)
        assert str(excinfo.value).strip(), statement
        rejected.append(statement)
    assert rejected == write_statements

    # Read queries through Cube did not mutate the lake or catalog.
    if lake_before:
        assert _lake_snapshot() == lake_before
    if catalog_before is not None:
        assert _catalog_snapshot() == catalog_before

    # Cube metadata remains read-only: no pre-aggregation build API entries.
    with pytest.raises(CubeQueryError):
        cube_client.sql("CREATE VIEW cube_probe_view AS SELECT 1")
    if lake_before:
        assert _lake_snapshot() == lake_before


# --- finance semantic-view edge queries (TC-78, AC-28) ------------------------


@pytest.mark.tc("TC-78")
def test_finance_discrepancy_views_match_trino_and_reconcile(
    cube_client, finance_discrepancy_table
):
    """TC-78, AC-28: finance discrepancy views match Trino and reconcile cause slices."""
    trino_table = f"finance_dev.gold.{FINANCE_DISCREPANCY_TABLE}"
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
