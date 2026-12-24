"""AC-13, AC-26, TC-29, TC-30, TC-51, TC-64, TC-66: service-backed Trino reads via UC Iceberg REST (opt-in)."""

import json
import os
import urllib.request

import pytest

from data_platform.io import paths, trino, uc
from data_platform.io.store import DeltaStore

pytestmark = pytest.mark.service

TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
ICEBERG_REST = f"{CATALOG_URL}/api/2.1/unity-catalog/iceberg"
GOLD = ("port_performance", "voyage_economics", "container_journeys")
FINANCE_GOLD = ("lc_exposure", "portfolio_summary", "document_discrepancies_and_causes")


def _trino_up() -> bool:
    try:
        with urllib.request.urlopen(TRINO_URL + "/v1/info", timeout=2):
            return True
    except Exception:
        return False


def _uc_up() -> bool:
    try:
        with urllib.request.urlopen(CATALOG_URL + "/api/2.1/unity-catalog/catalogs", timeout=3):
            return True
    except Exception:
        return False


@pytest.fixture(scope="module")
def registered():
    if not _trino_up():
        pytest.skip("Trino not reachable at " + TRINO_URL)
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    if not all((paths.lake_path("shipping", "gold", name) / "_delta_log").exists() for name in GOLD):
        pytest.skip("gold tables missing — run `make run-shipping` first")
    trino.register_gold_tables(
        "shipping", GOLD, env="dev", url=TRINO_URL, catalog_url=CATALOG_URL
    )
    return TRINO_URL


@pytest.mark.tc("TC-64")
def test_trino_reads_via_uc_iceberg_rest(registered):
    """TC-64: UC Iceberg REST lists standard gold UniForm tables and Trino reads them."""
    catalogs = {row[0] for row in trino.query("SHOW CATALOGS", registered)}
    assert "shipping_dev" in catalogs
    tables = {row[0] for row in trino.query("SHOW TABLES FROM shipping_dev.gold", registered)}
    assert set(GOLD) <= tables
    with urllib.request.urlopen(
        f"{ICEBERG_REST}/v1/catalogs/shipping_dev/namespaces/gold/tables", timeout=10
    ) as response:
        listing = json.loads(response.read())
    rest_tables = {item["name"] for item in listing.get("identifiers", [])}
    assert set(GOLD) <= rest_tables


@pytest.mark.tc("TC-29")
def test_trino_count_matches_lake(spark, registered):
    """TC-29, AC-13: Trino count matches the lake row count for every shipping gold product."""
    store = DeltaStore(spark)
    for name in GOLD:
        via_trino = trino.query(
            f"SELECT count(*) FROM shipping_dev.gold.{name}", registered
        )[0][0]
        assert via_trino == store.read(f"gold_{name}").count(), name


@pytest.mark.tc("TC-30")
def test_trino_gold_spot_checks(registered):
    """TC-30, AC-13: Trino gold bounds spot checks return zero violations."""
    bad = trino.query(
        "SELECT count(*) FROM shipping_dev.gold.port_performance "
        "WHERE avg_dwell_hrs < 0 OR on_time_pct < 0 OR on_time_pct > 100 "
        "OR total_teu <= 0",
        registered,
    )[0][0]
    assert bad == 0
    journeys_bad = trino.query(
        "SELECT count(*) FROM shipping_dev.gold.container_journeys "
        "WHERE total_dwell_hrs < 0 OR transship_count < 0",
        registered,
    )[0][0]
    assert journeys_bad == 0
    econ_bad = trino.query(
        "SELECT count(*) FROM shipping_dev.gold.voyage_economics "
        "WHERE utilization_pct < 0 OR utilization_pct > 100 OR delay_hrs IS NULL",
        registered,
    )[0][0]
    assert econ_bad == 0


@pytest.fixture(scope="module")
def finance_registered():
    if not _trino_up():
        pytest.skip("Trino not reachable at " + TRINO_URL)
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    if not all((paths.lake_path("finance", "gold", name) / "_delta_log").exists() for name in FINANCE_GOLD):
        pytest.skip("finance gold tables missing — run `make run-finance` first")
    trino.register_gold_tables(
        "finance", FINANCE_GOLD, env="dev", url=TRINO_URL, catalog_url=CATALOG_URL
    )
    return TRINO_URL


@pytest.mark.tc("TC-51")
def test_trino_finance_count_matches_lake(spark, finance_registered):
    """TC-51, AC-13: Trino finance gold counts match the finance lake."""
    store = DeltaStore(spark, domain="finance")
    for name in FINANCE_GOLD:
        via_trino = trino.query(
            f"SELECT count(*) FROM finance_dev.gold.{name}", finance_registered
        )[0][0]
        assert via_trino == store.read(f"gold_{name}").count(), name


@pytest.mark.tc("TC-51")
def test_trino_finance_spot_checks(finance_registered):
    """TC-51, AC-13: Trino finance gold bounds spot checks return zero violations."""
    exposure_bad = trino.query(
        "SELECT count(*) FROM finance_dev.gold.lc_exposure "
        "WHERE total_issued < 0 OR total_drawn < 0 "
        "OR utilization_pct < 0 OR utilization_pct > 100",
        finance_registered,
    )[0][0]
    assert exposure_bad == 0
    summary_bad = trino.query(
        "SELECT count(*) FROM finance_dev.gold.portfolio_summary "
        "WHERE issued_amount < 0 OR drawn_amount < 0 "
        "OR utilization_pct < 0 OR utilization_pct > 100",
        finance_registered,
    )[0][0]
    assert summary_bad == 0
    disc_bad = trino.query(
        "SELECT count(*) FROM finance_dev.gold.document_discrepancies_and_causes "
        "WHERE presentation_id IS NULL OR presented_date IS NULL "
        "OR doc_type NOT IN ('INVOICE', 'BILL_OF_LADING', 'INSURANCE', 'PACKING_LIST') "
        "OR discrepancy_code NOT IN "
        "('NONE', 'LATE_PRESENTATION', 'AMOUNT_MISMATCH', 'MISSING_DOCUMENT') "
        "OR (discrepancy_code = 'NONE' AND discrepancy_reason IS NOT NULL) "
        "OR (discrepancy_code <> 'NONE' AND discrepancy_reason IS NULL)",
        finance_registered,
    )[0][0]
    assert disc_bad == 0


@pytest.mark.tc("TC-66")
def test_uniform_conversion_freshness():
    """TC-66, AC-26: standard gold UniForm freshness is measured from metadata; RT has no lag."""
    gold = paths.lake_path("shipping", "gold", "port_performance")
    if not (gold / "_delta_log").exists() or not (gold / "metadata").exists():
        pytest.skip("shipping gold UniForm table missing — run `make run-shipping` first")
    report = uc.uniform_freshness(gold)
    assert set(report) == {"delta_version", "iceberg_delta_version", "lag"}
    assert report["delta_version"] >= report["iceberg_delta_version"]
    assert report["lag"] >= 0
