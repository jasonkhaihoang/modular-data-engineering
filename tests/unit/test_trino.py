"""AC-13, AC-26, TC-29, TC-30, TC-64: Trino serves gold under shipping_dev.gold.* via UC Iceberg REST."""

import json
import os
import urllib.request
from pathlib import Path

import pytest

from data_platform.io import paths, trino
from data_platform.io.store import DeltaStore

TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
ICEBERG_REST = f"{CATALOG_URL}/api/2.1/unity-catalog/iceberg"
GOLD = ("port_performance", "voyage_economics", "container_journeys")
FINANCE_GOLD = ("lc_exposure", "portfolio_summary", "document_discrepancies")
CATALOG_DIR = Path(__file__).resolve().parents[2] / "trino" / "catalog"


def _trino_up() -> bool:
    try:
        urllib.request.urlopen(TRINO_URL + "/v1/info", timeout=2)
        return True
    except Exception:
        return False


def _uc_up() -> bool:
    try:
        urllib.request.urlopen(CATALOG_URL + "/api/2.1/unity-catalog/catalogs", timeout=3)
        return True
    except Exception:
        return False


def _props(name: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in (CATALOG_DIR / f"{name}.properties").read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


@pytest.fixture(scope="module")
def registered():
    if not _trino_up():
        pytest.skip("Trino not reachable at " + TRINO_URL)
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    if not all((paths.lake_path("shipping", "gold", name) / "_delta_log").exists() for name in GOLD):
        pytest.skip("gold tables missing — run `make run` first")
    trino.register_gold_tables(
        "shipping", GOLD, env="dev", url=TRINO_URL, catalog_url=CATALOG_URL
    )
    return TRINO_URL


def test_trino_config_uses_uc_iceberg_rest():
    """TC-64, AC-26: Trino reads gold via the UC Iceberg REST catalog, read-only."""
    for catalog in ("shipping_dev", "finance_dev"):
        props = _props(catalog)
        assert props["connector.name"] == "iceberg"
        assert props["iceberg.catalog.type"] == "rest"
        assert props["iceberg.rest-catalog.uri"] == (
            "http://unitycatalog:8080/api/2.1/unity-catalog/iceberg"
        )
        assert props["iceberg.rest-catalog.warehouse"] == catalog
        assert props["iceberg.security"] == "read_only"
        # Local dev reads the mounted file:// lake; MinIO/S3 vending arrives in M5.
        assert props["fs.local.enabled"] == "true"


def test_trino_config_has_no_static_s3_keys():
    """TC-64, AC-26: no standing object-store credentials live in any Trino catalog."""
    forbidden = (
        "fs.s3a.access-key",
        "fs.s3a.secret-key",
        "fs.s3.access-key",
        "fs.s3.secret-key",
        "s3.access-key",
        "s3.secret-key",
        "s3.aws-access-key",
        "s3.aws-secret-key",
        "hive.s3.aws-access-key",
        "hive.s3.aws-secret-key",
        "aws.access-key",
        "aws.secret-key",
    )
    for path in sorted(CATALOG_DIR.glob("*.properties")):
        props = _props(path.stem)
        for key in props:
            assert key not in forbidden, f"{path.name} has standing key {key}"
        assert "secret" not in " ".join(props.values()).lower()


def test_trino_reads_via_uc_iceberg_rest(registered):
    """TC-64: UC Iceberg REST lists standard gold UniForm tables and Trino reads them."""
    catalogs = {row[0] for row in trino.query("SHOW CATALOGS", registered)}
    assert "shipping_dev" in catalogs
    tables = {row[0] for row in trino.query("SHOW TABLES FROM shipping_dev.gold", registered)}
    assert set(GOLD) <= tables
    listing = json.loads(
        urllib.request.urlopen(
            f"{ICEBERG_REST}/v1/catalogs/shipping_dev/namespaces/gold/tables", timeout=10
        ).read()
    )
    rest_tables = {item["name"] for item in listing.get("identifiers", [])}
    assert set(GOLD) <= rest_tables


def test_trino_count_matches_lake(spark, registered):
    """TC-29, AC-13: Trino count matches the lake row count for every shipping gold product."""
    store = DeltaStore(spark)
    for name in GOLD:
        via_trino = trino.query(
            f"SELECT count(*) FROM shipping_dev.gold.{name}", registered
        )[0][0]
        assert via_trino == store.read(f"gold_{name}").count(), name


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


def test_trino_finance_count_matches_lake(spark, finance_registered):
    """TC-51, AC-13: Trino finance gold counts match the finance lake."""
    store = DeltaStore(spark, domain="finance")
    for name in FINANCE_GOLD:
        via_trino = trino.query(
            f"SELECT count(*) FROM finance_dev.gold.{name}", finance_registered
        )[0][0]
        assert via_trino == store.read(f"gold_{name}").count(), name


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
        "SELECT count(*) FROM finance_dev.gold.document_discrepancies "
        "WHERE presentation_count < 0 OR discrepancy_count < 0 "
        "OR discrepancy_rate_pct < 0 OR discrepancy_rate_pct > 100",
        finance_registered,
    )[0][0]
    assert disc_bad == 0


def test_uniform_conversion_freshness():
    """TC-66, AC-26: standard gold UniForm freshness is measured from metadata; RT has no lag.

    UC 0.8 caps the external table's stored ``converted-delta-version`` at 0/1
    (ADR 0008), so the freshness check compares the Iceberg metadata sidecar's
    ``delta-version`` with the latest Delta commit. The sidecar may lag rapid
    commits; native Iceberg ``*_rt`` tables (TC-59) have no conversion step.
    """
    from data_platform.io import uc as uc_mod

    gold = paths.lake_path("shipping", "gold", "port_performance")
    if not (gold / "_delta_log").exists() or not (gold / "metadata").exists():
        pytest.skip("shipping gold UniForm table missing — run `make run` first")
    report = uc_mod.uniform_freshness(gold)
    assert set(report) == {"delta_version", "iceberg_delta_version", "lag"}
    assert report["delta_version"] >= report["iceberg_delta_version"]
    assert report["lag"] >= 0

    # a fixture whose sidecar is behind the Delta log reports the lag explicitly
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as tmp:
        table = Path(tmp) / "table"
        (table / "_delta_log").mkdir(parents=True)
        for version in (0, 1, 2):
            (table / "_delta_log" / f"{version:020d}.json").write_text("{}\n")
        (table / "metadata").mkdir()
        (table / "metadata" / "00000.metadata.json").write_text(
            '{"properties": {"delta-version": 1}}'
        )
        lagging = uc_mod.uniform_freshness(table)
        assert lagging == {"delta_version": 2, "iceberg_delta_version": 1, "lag": 1}
