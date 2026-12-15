"""AC-7: TableStore seam (Delta + Memory adapters, namespace isolation)."""

import pytest
from chispa import assert_df_equality

from shipping_mart.io import DeltaStore, MemoryStore


@pytest.fixture()
def memory(spark):
    store = MemoryStore(spark, namespace="test_store")
    yield store
    store.drop_namespace()


def test_memory_roundtrip(spark, memory):
    df = spark.createDataFrame([(1, "SGSIN"), (2, "NLRTM")], ["id", "locode"])
    memory.write("silver_vessels", df)
    assert_df_equality(memory.read("silver_vessels"), df, ignore_row_order=True)


def test_memory_namespace_isolation(spark, memory):
    df = spark.createDataFrame([(1,)], ["id"])
    memory.write("silver_vessels", df)
    other = MemoryStore(spark, namespace="other_ns")
    try:
        with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND|not found"):
            other.read("silver_vessels")
    finally:
        other.drop_namespace()


def test_memory_overwrite_and_append(spark, memory):
    one = spark.createDataFrame([(1,)], ["id"])
    two = spark.createDataFrame([(2,)], ["id"])
    memory.write("silver_vessels", one)
    assert memory.read("silver_vessels").count() == 1
    memory.write("silver_vessels", two, mode="append")
    assert memory.read("silver_vessels").count() == 2
    memory.write("silver_vessels", two)
    assert memory.read("silver_vessels").count() == 1


def test_delta_store_roundtrip(spark, tmp_path, monkeypatch):
    import shipping_mart.io.paths as paths

    monkeypatch.setattr(paths, "BRONZE", tmp_path / "bronze")
    store = DeltaStore(spark)
    df = spark.createDataFrame([(1, "SGSIN")], ["id", "locode"])
    store.write("bronze_vessels", df)
    assert_df_equality(store.read("bronze_vessels"), df, ignore_row_order=True)
