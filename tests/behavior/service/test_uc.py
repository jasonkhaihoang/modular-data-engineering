"""AC-12, TC-26, TC-27, TC-28, TC-50: service-backed UC registration and three-part reads (opt-in)."""

import os
import subprocess
import sys
import urllib.request
import uuid

import pytest

from data_platform.io import uc
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout

pytestmark = pytest.mark.service

CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
PROBE_TABLES = ("bronze_uc_probe", "silver_uc_probe", "gold_uc_probe")


def _require_silo() -> None:
    if not os.environ.get("S3_ENDPOINT_URL") or not str(
        os.environ.get("LAKE_ROOT", "s3a://lake")
    ).startswith("s3"):
        pytest.skip("service-backed UC tests require the Silo S3 environment")


def _probe_root(domain: str) -> str:
    return f"{os.environ.get('LAKE_ROOT', 's3a://lake')}/_service_uc/{uuid.uuid4().hex}/{domain}"


def _uc_up() -> bool:
    try:
        with urllib.request.urlopen(CATALOG_URL + "/api/2.1/unity-catalog/catalogs", timeout=5):
            return True
    except Exception:
        return False


@pytest.fixture(scope="module")
def uc_store(spark, tmp_path_factory):
    _require_silo()
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    root = _probe_root("shipping")
    for table in PROBE_TABLES:
        uc.delete_table(CATALOG_URL, uc.uc_name(table, domain="shipping"))
    store = DeltaStore(
        spark, AddressLayout("shipping", root), env="dev", catalog_url=CATALOG_URL
    )
    df = spark.createDataFrame(
        [("SGSIN", "2024-01-01", 1, 10, 5.0, 100.0)],
        ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
    )
    try:
        for table in PROBE_TABLES:
            store.write(table, df)
        yield store
    finally:
        for table in PROBE_TABLES:
            uc.delete_table(CATALOG_URL, uc.uc_name(table, domain="shipping"))


@pytest.mark.tc("TC-27", "TC-90")
def test_uc_tables_registered_with_managed_locations(uc_store):
    tables = uc.list_tables(CATALOG_URL, catalog="shipping_dev")
    for table in PROBE_TABLES:
        assert uc.uc_name(table, domain="shipping") in tables
    info = uc.get_table(CATALOG_URL, "shipping_dev.gold.uc_probe")
    assert info["data_source_format"] == "DELTA"
    assert info["storage_location"].startswith("s3://lake/")
    assert "/shipping/gold/uc_probe" in info["storage_location"]


@pytest.mark.tc("TC-28", "TC-90")
def test_uc_spark_reads_three_part_name(uc_store):
    script = (
        "import os\n"
        "from data_platform.io.spark import get_spark\n"
        "spark = get_spark('uc-three-part', catalog_url=os.environ['UNITY_CATALOG_URL'], "
        "catalog='shipping_dev')\n"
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
    _require_silo()
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    root = _probe_root("finance")
    for table in PROBE_TABLES:
        uc.delete_table(CATALOG_URL, uc.uc_name(table, domain="finance"))
    store = DeltaStore(
        spark, AddressLayout("finance", root), env="dev", catalog_url=CATALOG_URL
    )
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
    try:
        for table in PROBE_TABLES:
            store.write(table, df)
        yield store
    finally:
        for table in PROBE_TABLES:
            uc.delete_table(CATALOG_URL, uc.uc_name(table, domain="finance"))


@pytest.mark.tc("TC-50", "TC-90")
def test_uc_finance_registered(uc_finance_store):
    """TC-50, AC-12: finance tables are listed under finance_dev.gold.*."""
    tables = uc.list_tables(CATALOG_URL, catalog="finance_dev")
    for table in PROBE_TABLES:
        assert uc.uc_name(table, domain="finance") in tables
    info = uc.get_table(CATALOG_URL, "finance_dev.gold.uc_probe")
    assert info["data_source_format"] == "DELTA"
    assert info["storage_location"].startswith("s3://lake/")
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
