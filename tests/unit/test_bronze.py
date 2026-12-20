"""AC-1, AC-2, TC-8, TC-9, TC-10, TC-11, TC-19, TC-32: bronze ingest shell via MemoryStore; quarantine reason codes."""

import pytest
from chispa import assert_df_equality

from shipping_mart.bronze.ingest import ingest
from shipping_mart.io import MemoryStore


@pytest.fixture()
def mem_store(spark):
    store = MemoryStore(spark, namespace="test_bronze")
    yield store
    store.drop_namespace()


def _raw(spark):
    return spark.createDataFrame(
        [("V00001", "9123456", 5000), (None, "9111111", 2500)],
        ["vessel_id", "imo", "capacity_teu"],
    )


CONTRACT = "source_container_events"


def test_ingest_splits_valid_and_quarantine(spark, mem_store):
    bronze, quarantine = ingest(mem_store, "vessels", lambda: _raw(spark), CONTRACT)
    assert bronze.count() == 1
    assert quarantine.count() == 1
    assert quarantine.filter("reason_code = 'null_key'").count() == 1


def test_ingest_stamps_lineage(spark, mem_store):
    bronze, _ = ingest(mem_store, "vessels", lambda: _raw(spark), CONTRACT)
    assert "_ingest_ts" in bronze.columns
    assert "_source_file" in bronze.columns
    assert bronze.filter("_source_file = 'vessels'").count() == 1


def test_ingest_routing_via_store(spark, mem_store):
    ingest(mem_store, "vessels", lambda: _raw(spark), CONTRACT)
    stored = mem_store.read("bronze_vessels")
    stored_q = mem_store.read("bronze_vessels_quarantine")
    assert stored.count() == 1
    assert stored_q.count() == 1
    assert "source_table" in stored_q.columns
    assert "rejected_at" in stored_q.columns


def test_ingest_df_equality(spark, mem_store):
    bronze, _ = ingest(mem_store, "vessels", lambda: _raw(spark), CONTRACT)
    expected = spark.createDataFrame(
        [("V00001", "9123456", 5000)], ["vessel_id", "imo", "capacity_teu"]
    )
    assert_df_equality(
        bronze.select("vessel_id", "imo", "capacity_teu"),
        expected,
        ignore_row_order=True,
        ignore_nullable=True,
    )
