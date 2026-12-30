"""AC-1, AC-2, TC-8, TC-9, TC-10, TC-11, TC-19, TC-32: bronze ingest shell on temp Delta; quarantine reason codes."""

import pytest
from chispa import assert_df_equality

from data_platform.io import DeltaStore
from data_platform.io.layout import AddressLayout
from shipping.bronze.ingest import ingest


@pytest.fixture()
def store(spark, tmp_path):
    return DeltaStore(spark, AddressLayout("shipping", tmp_path / "lake"))


def _raw(spark):
    return spark.createDataFrame(
        [("V00001", "9123456", 5000), (None, "9111111", 2500)],
        ["vessel_id", "imo", "capacity_teu"],
    )


CONTRACT = "source_container_events"


@pytest.mark.tc("TC-8", "TC-19")
def test_ingest_splits_valid_and_quarantine(spark, store):
    bronze, quarantine = ingest(store, "vessels", lambda: _raw(spark), CONTRACT)
    assert bronze.count() == 1
    assert quarantine.count() == 1
    assert quarantine.filter("reason_code = 'null_key'").count() == 1


@pytest.mark.tc("TC-9")
def test_ingest_stamps_lineage(spark, store):
    bronze, _ = ingest(store, "vessels", lambda: _raw(spark), CONTRACT)
    assert "_ingest_ts" in bronze.columns
    assert "_source_file" in bronze.columns
    assert bronze.filter("_source_file = 'vessels'").count() == 1


@pytest.mark.tc("TC-10", "TC-32")
def test_ingest_routing_via_store(spark, store):
    ingest(store, "vessels", lambda: _raw(spark), CONTRACT)
    assert store.exists("bronze_vessels")
    assert store.exists("bronze_vessels_quarantine")
    assert (store.path("bronze_vessels") / "_delta_log").exists()
    stored = store.read("bronze_vessels")
    stored_q = store.read("bronze_vessels_quarantine")
    assert stored.count() == 1
    assert stored_q.count() == 1
    assert "source_table" in stored_q.columns
    assert "rejected_at" in stored_q.columns


@pytest.mark.tc("TC-11")
def test_ingest_df_equality(spark, store):
    bronze, _ = ingest(store, "vessels", lambda: _raw(spark), CONTRACT)
    expected = spark.createDataFrame(
        [("V00001", "9123456", 5000)], ["vessel_id", "imo", "capacity_teu"]
    )
    assert_df_equality(
        bronze.select("vessel_id", "imo", "capacity_teu"),
        expected,
        ignore_row_order=True,
        ignore_nullable=True,
    )
