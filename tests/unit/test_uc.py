"""AC-12: UC-registered tables readable by three-part name. Needs UC server."""

import os

import pytest

from shipping_mart.io import uc
from shipping_mart.io.store import DeltaStore

CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")


def _uc_up() -> bool:
    import urllib.request

    try:
        with urllib.request.urlopen(CATALOG_URL + "/api/2.1/unity-catalog/catalogs", timeout=5):
            return True
    except Exception:
        return False


@pytest.fixture(scope="module")
def uc_store(spark):
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    # NOTE: uses the shared plain session deliberately. UC reads/writes go
    # through REST + Delta files, never through a UC-configured Spark
    # session, so no session cycling is needed and ordering is safe.
    store = DeltaStore(spark, catalog_url=CATALOG_URL)
    df = spark.createDataFrame(
        [("SGSIN", "2024-01-01", 1, 10, 5.0, 100.0)],
        ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
    )
    store.write("gold_port_performance", df)
    vessels = spark.createDataFrame(
        [("V1", "9111111", 5000)], ["vessel_id", "imo", "capacity_teu"])
    store.write("bronze_vessels", vessels)
    store.write("silver_vessels", vessels)
    yield store


def test_uc_tables_registered_with_managed_locations(uc_store):
    tables = uc.list_tables(CATALOG_URL)
    assert "unity.gold.port_performance" in tables
    assert "unity.bronze.vessels" in tables
    assert "unity.silver.vessels" in tables


def test_uc_three_part_read(uc_store):
    df = uc_store.read("gold_port_performance")
    assert df.count() == 1
    assert "locode" in df.columns


def test_uc_column_defs_have_positions():
    col = uc.column_def("teu", "LongType", 3)
    assert col == {
        "name": "teu",
        "type_text": "long",
        "type_name": "LONG",
        "position": 3,
        "type_json": '{"name": "teu", "type": "long", "nullable": true, "metadata": {}}',
    }


def test_uc_name_mapping():
    assert uc.uc_name("bronze_vessels") == "unity.bronze.vessels"
    assert uc.uc_name("silver_container_events") == "unity.silver.container_events"
    assert uc.uc_name("gold_port_performance") == "unity.gold.port_performance"
