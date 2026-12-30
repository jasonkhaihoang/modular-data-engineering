"""AC-1, AC-2, AC-9, TC-38, TC-76: finance generator CLI artifacts, raw Delta seeding and bronze carry-through."""
import pytest

import json

from data_platform.io import DeltaStore
from data_platform.io.layout import AddressLayout
from finance.bronze.ingest import ingest
from finance.generate import PRESENTATION_COLUMNS
from finance.generate.cli import main
from finance.pipeline import ENTITIES, seed_store


@pytest.mark.tc("TC-38")
def test_cli_writes_parquet_and_manifest(spark, tmp_path):
    """TC-38: CLI writes Parquet per entity and the dirty manifest."""
    counts = main(["--seed", "7", "--scale", "tiny", "--raw-dir", str(tmp_path)])
    assert set(counts) == {"applicants", "letters_of_credit", "presentations"}
    assert all(c > 0 for c in counts.values())
    manifest = json.loads((tmp_path / "dirty_manifest.json").read_text())
    assert manifest["seed"] == 7
    assert manifest["invalid_currency"] > 0
    for entity in counts:
        assert (tmp_path / entity).exists()


@pytest.mark.tc("TC-38")
def test_seed_store_writes_raw_delta(spark, tmp_path):
    store = DeltaStore(spark, AddressLayout("finance", tmp_path / "lake"))
    seed_store(spark, store, 7, "tiny")
    for entity in ENTITIES:
        assert store.exists(f"raw_{entity}")
        assert store.read(f"raw_{entity}").count() > 0
    assert "discrepancy_reason" in store.read("raw_presentations").columns


@pytest.mark.tc("TC-76")
def test_bronze_ingest_carries_discrepancy_reason(spark, tmp_path):
    """TC-76, AC-2: bronze ingest carries discrepancy_reason and quarantines bad reasons."""
    store = DeltaStore(spark, AddressLayout("finance", tmp_path / "lake"))
    rows = [
        ("P1", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "NONE", None),
        (
            "P2",
            "L1",
            "BILL_OF_LADING",
            100.0,
            "2024-02-01T00:00:00",
            "LATE_PRESENTATION",
            "CARRIER_DELAY",
        ),
        ("P3", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "NONE", "SELLER_PROCESS"),
    ]
    df = spark.createDataFrame(rows, PRESENTATION_COLUMNS)
    bronze, quarantine = ingest(
        store, "presentations", lambda: df, "source_trade_finance"
    )
    assert "discrepancy_reason" in bronze.columns
    assert {r["presentation_id"]: r["discrepancy_reason"] for r in bronze.collect()} == {
        "P1": None,
        "P2": "CARRIER_DELAY",
    }
    assert "discrepancy_reason" in quarantine.columns
    assert quarantine.filter("reason_code = 'invalid_discrepancy_reason'").count() == 1
