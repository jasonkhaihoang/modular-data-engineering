"""AC-13, TC-29, TC-30: Trino serves gold products under shipping_dev.gold.* (live, needs Compose)."""

import os
import urllib.request

import pytest

from data_platform.io import paths, trino
from data_platform.io.store import DeltaStore

TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
GOLD = ("port_performance", "voyage_economics", "container_journeys")


def _trino_up() -> bool:
    try:
        urllib.request.urlopen(TRINO_URL + "/v1/info", timeout=2)
        return True
    except Exception:
        return False


@pytest.fixture(scope="module")
def registered(spark):
    if not _trino_up():
        pytest.skip("Trino not reachable at " + TRINO_URL)
    if not all((paths.lake_path("shipping", "gold", name) / "_delta_log").exists() for name in GOLD):
        pytest.skip("gold tables missing — run `make run` first")
    trino.register_gold_tables("shipping", GOLD, env="dev", url=TRINO_URL)
    return TRINO_URL


def test_trino_count_matches_lake(spark, registered):
    store = DeltaStore(spark)
    for name in GOLD:
        via_trino = trino.query(
            f"SELECT count(*) FROM shipping_dev.gold.{name}", registered
        )[0][0]
        assert via_trino == store.read(f"gold_{name}").count(), name


def test_trino_gold_spot_checks(registered):
    bad = trino.query(
        "SELECT count(*) FROM shipping_dev.gold.port_performance "
        "WHERE avg_dwell_hrs < 0 OR on_time_pct < 0 OR on_time_pct > 100 "
        "OR total_teu <= 0",
        registered,
    )[0][0]
    assert bad == 0
