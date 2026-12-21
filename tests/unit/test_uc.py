"""AC-12, TC-26, TC-27, TC-28: UC-registered tables readable by three-part name (live, needs Compose)."""

import os
import subprocess
import sys
import urllib.request

import pytest

from data_platform.io import paths
from data_platform.io import uc
from data_platform.io.store import DeltaStore

CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
PROBE_TABLES = ("bronze_uc_probe", "silver_uc_probe", "gold_uc_probe")


def _uc_up() -> bool:
    try:
        urllib.request.urlopen(CATALOG_URL + "/api/2.1/unity-catalog/catalogs", timeout=5)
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


def test_uc_tables_registered_with_managed_locations(uc_store):
    tables = uc.list_tables(CATALOG_URL)
    for table in PROBE_TABLES:
        assert uc.uc_name(table) in tables
    info = uc.get_table(CATALOG_URL, "shipping_dev.gold.uc_probe")
    assert info["data_source_format"] == "DELTA"
    assert info["storage_location"].startswith("file:///")


def test_uc_spark_reads_three_part_name(uc_store):
    # The UC catalog is static Spark config, so read in a fresh JVM rather than
    # disturbing the shared plain session used by the rest of the suite.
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
    assert uc.uc_name("bronze_vessels") == "shipping_dev.bronze.vessels"
    assert uc.uc_name("silver_container_events") == "shipping_dev.silver.container_events"
    assert uc.uc_name("gold_port_performance") == "shipping_dev.gold.port_performance"
    assert uc.uc_name("gold_lc_exposure", domain="finance") == "finance_dev.gold.lc_exposure"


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


def test_uc_finance_registered(uc_finance_store):
    """TC-50, AC-12: finance tables are listed under finance_dev.gold.*."""
    tables = uc.list_tables(CATALOG_URL, catalog="finance_dev")
    for table in PROBE_TABLES:
        assert uc.uc_name(table, domain="finance") in tables
    info = uc.get_table(CATALOG_URL, "finance_dev.gold.uc_probe")
    assert info["data_source_format"] == "DELTA"
    assert info["storage_location"].startswith("file:///")
    assert "/finance/gold/uc_probe" in info["storage_location"]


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


def test_uc_ensure_is_idempotent_on_already_exists(monkeypatch):
    """UC 0.8 answers duplicate creates with 400 + *_ALREADY_EXISTS; treat them as no-ops."""
    import io
    import urllib.error

    def already_exists(*args, **kwargs):
        raise urllib.error.HTTPError(
            "http://uc",
            400,
            "Bad Request",
            {},
            io.BytesIO(b'{"error_code":"CATALOG_ALREADY_EXISTS"}'),
        )

    monkeypatch.setattr(uc.urllib.request, "urlopen", already_exists)
    uc.ensure_catalog("http://uc", "shipping_dev")


def test_uc_ensure_reraises_other_errors(monkeypatch):
    import io
    import urllib.error

    def bad_request(*args, **kwargs):
        raise urllib.error.HTTPError(
            "http://uc",
            400,
            "Bad Request",
            {},
            io.BytesIO(b'{"error_code":"INVALID_PARAMETER_VALUE"}'),
        )

    monkeypatch.setattr(uc.urllib.request, "urlopen", bad_request)
    with pytest.raises(urllib.error.HTTPError):
        uc.ensure_catalog("http://uc", "shipping_dev")
