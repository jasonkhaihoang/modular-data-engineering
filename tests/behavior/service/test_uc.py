"""AC-12, TC-26, TC-27, TC-28, TC-50: service-backed UC registration and three-part reads (opt-in)."""

import os
import subprocess
import sys
import urllib.request

import pytest

from data_platform.io import paths, uc
from data_platform.io.store import DeltaStore

pytestmark = pytest.mark.service

CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
PROBE_TABLES = ("bronze_uc_probe", "silver_uc_probe", "gold_uc_probe")


def _uc_up() -> bool:
    try:
        with urllib.request.urlopen(CATALOG_URL + "/api/2.1/unity-catalog/catalogs", timeout=5):
            return True
    except Exception:
        return False


@pytest.fixture(scope="module")
def uc_store(spark, tmp_path_factory):
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    saved_root = paths.LAKE_ROOT
    paths.LAKE_ROOT = tmp_path_factory.mktemp("uc_lake")
    try:
        for table in PROBE_TABLES:
            uc.delete_table(CATALOG_URL, uc.uc_name(table))
        store = DeltaStore(spark, domain="shipping", env="dev", catalog_url=CATALOG_URL)
        df = spark.createDataFrame(
            [("SGSIN", "2024-01-01", 1, 10, 5.0, 100.0)],
            ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
        )
        for table in PROBE_TABLES:
            store.write(table, df)
        yield store
    finally:
        paths.LAKE_ROOT = saved_root
        for table in PROBE_TABLES:
            uc.delete_table(CATALOG_URL, uc.uc_name(table))


@pytest.mark.tc("TC-27")
def test_uc_tables_registered_with_managed_locations(uc_store):
    tables = uc.list_tables(CATALOG_URL)
    for table in PROBE_TABLES:
        assert uc.uc_name(table) in tables
    info = uc.get_table(CATALOG_URL, "shipping_dev.gold.uc_probe")
    assert info["data_source_format"] == "DELTA"
    assert info["storage_location"].startswith("file:///")


@pytest.mark.tc("TC-28")
def test_uc_spark_reads_three_part_name(uc_store):
    script = (
        "import os\n"
        "from data_platform.io.spark import get_spark\n"
        "spark = get_spark('uc-three-part', catalog_url=os.environ['UNITY_CATALOG_URL'])\n"
        "print('COUNT=' + str(spark.table('shipping_dev.gold.uc_probe').count()))\n"
        "spark.stop()\n"
    )
    env = dict(os.environ, UNITY_CATALOG_URL=CATALOG_URL)
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    counts = [line for line in result.stdout.splitlines() if line.startswith("COUNT=")]
    assert counts and counts[-1] == "COUNT=1"


@pytest.fixture(scope="module")
def uc_finance_store(spark, tmp_path_factory):
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    saved_root = paths.LAKE_ROOT
    paths.LAKE_ROOT = tmp_path_factory.mktemp("uc_finance_lake")
    try:
        for table in PROBE_TABLES:
            uc.delete_table(CATALOG_URL, uc.uc_name(table, domain="finance"))
        store = DeltaStore(spark, domain="finance", env="dev", catalog_url=CATALOG_URL)
        df = spark.createDataFrame(
            [("A1", "US", "A", "USD", 1, 1000.0, 300.0, 30.0)],
            [
                "applicant_id",
                "country",
                "credit_rating",
                "currency",
                "lc_count",
                "total_issued",
                "total_drawn",
                "utilization_pct",
            ],
        )
        for table in PROBE_TABLES:
            store.write(table, df)
        yield store
    finally:
        paths.LAKE_ROOT = saved_root
        for table in PROBE_TABLES:
            uc.delete_table(CATALOG_URL, uc.uc_name(table, domain="finance"))


@pytest.mark.tc("TC-50")
def test_uc_finance_registered(uc_finance_store):
    """TC-50, AC-12: finance tables are listed under finance_dev.gold.*."""
    tables = uc.list_tables(CATALOG_URL, catalog="finance_dev")
    for table in PROBE_TABLES:
        assert uc.uc_name(table, domain="finance") in tables
    info = uc.get_table(CATALOG_URL, "finance_dev.gold.uc_probe")
    assert info["data_source_format"] == "DELTA"
    assert info["storage_location"].startswith("file:///")
    assert "/finance/gold/uc_probe" in info["storage_location"]


@pytest.mark.tc("TC-50")
def test_uc_finance_three_part_read(uc_finance_store):
    """TC-50, AC-12: Spark reads finance_dev.gold.uc_probe by three-part name."""
    script = (
        "import os\n"
        "from data_platform.io.spark import get_spark\n"
        "spark = get_spark('uc-finance-three-part', "
        "catalog_url=os.environ['UNITY_CATALOG_URL'], catalog='finance_dev')\n"
        "print('COUNT=' + str(spark.table('finance_dev.gold.uc_probe').count()))\n"
        "spark.stop()\n"
    )
    env = dict(os.environ, UNITY_CATALOG_URL=CATALOG_URL)
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    counts = [line for line in result.stdout.splitlines() if line.startswith("COUNT=")]
    assert counts and counts[-1] == "COUNT=1"
