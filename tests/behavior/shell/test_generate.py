"""AC-1, AC-9, TC-2: shipping generator CLI Parquet/manifest artifacts and raw Delta seeding."""
import pytest

import json

from data_platform.io import DeltaStore
from data_platform.io.layout import AddressLayout
from shipping.generate.cli import main
from shipping.pipeline import ENTITIES, seed_store


@pytest.mark.tc("TC-2")
def test_cli_writes_parquet_and_manifest(spark, tmp_path):
    """TC-2: CLI writes Parquet per entity and the dirty manifest."""
    counts = main(["--seed", "7", "--scale", "tiny", "--raw-dir", str(tmp_path)])
    assert set(counts) == {"vessels", "voyages", "container_events", "cppi"}
    assert all(c > 0 for c in counts.values())
    manifest = json.loads((tmp_path / "dirty_manifest.json").read_text())
    assert manifest["seed"] == 7
    assert manifest["null_key"] > 0
    for entity in counts:
        assert (tmp_path / entity).exists()


@pytest.mark.tc("TC-2")
def test_seed_store_writes_raw_delta(spark, tmp_path):
    store = DeltaStore(spark, AddressLayout("shipping", tmp_path / "lake"))
    seed_store(spark, store, 7, "tiny")
    for entity in ENTITIES:
        assert store.exists(f"raw_{entity}")
        assert store.read(f"raw_{entity}").count() > 0
