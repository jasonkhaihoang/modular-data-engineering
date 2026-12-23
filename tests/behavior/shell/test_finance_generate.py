"""AC-1, AC-9, TC-38: finance generator CLI Parquet/manifest artifacts and raw Delta seeding."""
import pytest

import json

from data_platform.io import DeltaStore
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
    store = DeltaStore(spark, domain="finance", lake_root=tmp_path / "lake")
    seed_store(spark, store, 7, "tiny")
    for entity in ENTITIES:
        assert store.exists(f"raw_{entity}")
        assert store.read(f"raw_{entity}").count() > 0
