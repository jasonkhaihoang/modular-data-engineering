"""AC-12: UC-registered tables readable by three-part name. Needs UC server."""

import os

import pytest

from shipping_mart.io import uc
from shipping_mart.io.spark import get_spark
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
def uc_store():
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    spark = get_spark("shipping-mart-uc-test", catalog_url=CATALOG_URL)
    yield DeltaStore(spark, catalog_url=CATALOG_URL)
    spark.stop()


def test_uc_tables_registered_with_managed_locations(uc_store):
    tables = uc.list_tables(CATALOG_URL)
    names = {f"unity.{t}" if "." not in t else t for t in tables}
    for expected in (
        "unity.bronze.vessels",
        "unity.silver.vessels",
        "unity.gold.port_performance",
    ):
        assert expected in tables or expected in names, f"missing {expected}"


def test_uc_three_part_read(spark, uc_store):
    df = uc_store._spark.table("unity.gold.port_performance")
    assert df.count() > 0
    assert "locode" in df.columns


def test_uc_name_mapping():
    assert uc.uc_name("bronze_vessels") == "unity.bronze.vessels"
    assert uc.uc_name("silver_container_events") == "unity.silver.container_events"
    assert uc.uc_name("gold_port_performance") == "unity.gold.port_performance"
