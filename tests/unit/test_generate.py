"""AC-1, AC-9, TC-1, TC-2: generator determinism and fault injection via store + CLI."""

import json

import pytest

from shipping_mart.generate.cli import main
from shipping_mart.io import MemoryStore
from shipping_mart.pipeline import seed_store


@pytest.fixture()
def store_a(spark):
    store = MemoryStore(spark, namespace="test_gen_a")
    yield store
    store.drop_namespace()


@pytest.fixture()
def store_b(spark):
    store = MemoryStore(spark, namespace="test_gen_b")
    yield store
    store.drop_namespace()


def _stored(store, entity):
    return {(k, str(v)) for r in store.read(f"raw_{entity}").collect() for k, v in sorted(r.asDict().items())}


def test_deterministic_same_seed(spark, store_a, store_b):
    seed_store(spark, store_a, 7, "tiny")
    seed_store(spark, store_b, 7, "tiny")
    for entity in ("vessels", "voyages", "container_events", "cppi"):
        assert _stored(store_a, entity) == _stored(store_b, entity)


def test_different_seeds_differ(spark, store_a, store_b):
    seed_store(spark, store_a, 7, "tiny")
    seed_store(spark, store_b, 8, "tiny")
    assert _stored(store_a, "vessels") != _stored(store_b, "vessels")


def test_faults_injected(spark, store_a, tmp_path):
    counts = main(["--seed", "7", "--scale", "tiny", "--raw-dir", str(tmp_path)])
    manifest = json.loads((tmp_path / "dirty_manifest.json").read_text())
    assert manifest["null_key"] > 0
    assert manifest["invalid_locode"] > 0
    seed_store(spark, store_a, 7, "tiny")
    ports = {r.port for r in store_a.read("raw_container_events").select("port").distinct().collect()}
    assert "XXXXX" in ports
    assert store_a.read("raw_container_events").filter("teu <= 0").count() > 0
    assert store_a.read("raw_container_events").filter("event_time = 'not-a-timestamp'").count() > 0


def test_cli_writes_parquet_and_manifest(tmp_path):
    counts = main(["--seed", "7", "--scale", "tiny", "--raw-dir", str(tmp_path)])
    assert set(counts) == {"vessels", "voyages", "container_events", "cppi"}
    assert all(c > 0 for c in counts.values())
    manifest = json.loads((tmp_path / "dirty_manifest.json").read_text())
    assert manifest["seed"] == 7
    assert manifest["null_key"] > 0
    for entity in counts:
        assert (tmp_path / entity).exists()
