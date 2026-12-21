"""AC-1, AC-9, TC-37, TC-38: finance generator determinism, fault injection and CLI artifacts."""

import json

import pytest

from data_platform.io import MemoryStore
from finance.generate.cli import main
from finance.pipeline import seed_store


@pytest.fixture()
def store_a(spark):
    store = MemoryStore(spark, namespace="test_finance_gen_a")
    yield store
    store.drop_namespace()


@pytest.fixture()
def store_b(spark):
    store = MemoryStore(spark, namespace="test_finance_gen_b")
    yield store
    store.drop_namespace()


def _stored(store, entity):
    return {
        (k, str(v))
        for r in store.read(f"raw_{entity}").collect()
        for k, v in sorted(r.asDict().items())
    }


def test_deterministic_same_seed(spark, store_a, store_b):
    """TC-37: same seed twice yields equal raw finance frames."""
    seed_store(spark, store_a, 7, "tiny")
    seed_store(spark, store_b, 7, "tiny")
    for entity in ("applicants", "letters_of_credit", "presentations"):
        assert _stored(store_a, entity) == _stored(store_b, entity)


def test_different_seeds_differ(spark, store_a, store_b):
    """TC-37: seed 8 differs from seed 7."""
    seed_store(spark, store_a, 7, "tiny")
    seed_store(spark, store_b, 8, "tiny")
    assert _stored(store_a, "applicants") != _stored(store_b, "applicants")


def test_faults_injected(spark, store_a, tmp_path):
    """TC-38: dirty-data manifest counts injected faults; dirty rows present."""
    main(["--seed", "7", "--scale", "tiny", "--raw-dir", str(tmp_path)])
    manifest = json.loads((tmp_path / "dirty_manifest.json").read_text())
    for fault in (
        "null_key",
        "duplicate",
        "invalid_currency",
        "invalid_doc_type",
        "invalid_rating",
        "bad_amount",
        "bad_timestamp",
        "expiry_before_issue",
    ):
        assert manifest[fault] > 0, fault
    seed_store(spark, store_a, 7, "tiny")
    currencies = {
        r.currency
        for r in store_a.read("raw_letters_of_credit").select("currency").distinct().collect()
    }
    assert "JPY" in currencies
    assert store_a.read("raw_letters_of_credit").filter("amount <= 0").count() > 0
    assert store_a.read("raw_presentations").filter("presented_date = 'not-a-timestamp'").count() > 0
    ratings = {
        r.credit_rating
        for r in store_a.read("raw_applicants").select("credit_rating").distinct().collect()
    }
    assert "Z" in ratings


def test_cli_writes_parquet_and_manifest(tmp_path):
    """TC-38: CLI writes Parquet per entity and the dirty manifest."""
    counts = main(["--seed", "7", "--scale", "tiny", "--raw-dir", str(tmp_path)])
    assert set(counts) == {"applicants", "letters_of_credit", "presentations"}
    assert all(c > 0 for c in counts.values())
    manifest = json.loads((tmp_path / "dirty_manifest.json").read_text())
    assert manifest["seed"] == 7
    assert manifest["invalid_currency"] > 0
    for entity in counts:
        assert (tmp_path / entity).exists()
