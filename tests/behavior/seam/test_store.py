"""AC-7, AC-14, TC-20, TC-31: TableStore seam (Delta + Memory adapters, namespace isolation).

MemoryStore remains only as the explicit TableStore seam adapter covered by
TC-20/TC-31; behavior and pipeline tests use real temporary Delta tables.
"""

import pytest
from chispa import assert_df_equality

from data_platform.io import MemoryStore
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout


@pytest.fixture()
def memory(spark):
    store = MemoryStore(spark, namespace="test_store")
    yield store
    store.drop_namespace()


@pytest.mark.tc("TC-20", "TC-31")
def test_memory_roundtrip(spark, memory):
    df = spark.createDataFrame([(1, "SGSIN"), (2, "NLRTM")], ["id", "locode"])
    memory.write("silver_vessels", df)
    assert_df_equality(memory.read("silver_vessels"), df, ignore_row_order=True)


@pytest.mark.tc("TC-31")
def test_memory_namespace_isolation(spark, memory):
    df = spark.createDataFrame([(1,)], ["id"])
    memory.write("silver_vessels", df)
    other = MemoryStore(spark, namespace="other_ns")
    try:
        with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND|not found"):
            other.read("silver_vessels")
    finally:
        other.drop_namespace()


@pytest.mark.tc("TC-20")
def test_memory_overwrite_and_append(spark, memory):
    one = spark.createDataFrame([(1,)], ["id"])
    two = spark.createDataFrame([(2,)], ["id"])
    memory.write("silver_vessels", one)
    assert memory.read("silver_vessels").count() == 1
    memory.write("silver_vessels", two, mode="append")
    assert memory.read("silver_vessels").count() == 2
    memory.write("silver_vessels", two)
    assert memory.read("silver_vessels").count() == 1


@pytest.mark.tc("TC-20")
def test_delta_store_roundtrip(spark, tmp_path):
    store = DeltaStore(spark, AddressLayout("shipping", tmp_path))
    df = spark.createDataFrame([(1, "SGSIN")], ["id", "locode"])
    store.write("bronze_vessels", df)
    assert_df_equality(store.read("bronze_vessels"), df, ignore_row_order=True)


@pytest.mark.tc("TC-20")
def test_delta_store_lake_root_override_isolated(spark, tmp_path):
    layout = AddressLayout("shipping", tmp_path)
    store = DeltaStore(spark, layout)
    df = spark.createDataFrame([(1, "SGSIN")], ["id", "locode"])
    store.write("silver_vessels", df)
    assert (tmp_path / "shipping" / "silver" / "vessels" / "_delta_log").exists()
    assert store.read("silver_vessels").count() == 1
    assert layout.table_path("silver_vessels") == tmp_path / "shipping" / "silver" / "vessels"


@pytest.mark.tc("TC-20")
def test_memory_merge_insert_update(spark, memory):
    one = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
    memory.merge("silver_vessels", one, ["id"])
    assert memory.read("silver_vessels").count() == 2
    two = spark.createDataFrame([(2, "B"), (3, "c")], ["id", "v"])
    memory.merge("silver_vessels", two, ["id"])
    out = {r["id"]: r["v"] for r in memory.read("silver_vessels").collect()}
    assert out == {1: "a", 2: "B", 3: "c"}


@pytest.mark.tc("TC-20")
def test_memory_merge_rejects_dup_keys(spark, memory):
    dup = spark.createDataFrame([(1, "a"), (1, "b")], ["id", "v"])
    with pytest.raises(ValueError, match="not unique"):
        memory.merge("silver_vessels", dup, ["id"])


@pytest.mark.tc("TC-20")
def test_delta_store_merge_upsert(spark, tmp_path):
    store = DeltaStore(spark, AddressLayout("shipping", tmp_path))
    one = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
    store.merge("silver_vessels", one, ["id"])
    two = spark.createDataFrame([(2, "B"), (3, "c")], ["id", "v"])
    store.merge("silver_vessels", two, ["id"])
    out = {r["id"]: r["v"] for r in store.read("silver_vessels").collect()}
    assert out == {1: "a", 2: "B", 3: "c"}


@pytest.mark.tc("TC-20", "TC-27")
def test_delta_store_merge_registers_in_catalog(spark, tmp_path, monkeypatch):
    """AC-12: MERGE into an existing Delta table still registers it in Unity Catalog."""
    from data_platform.io import uc

    registered: list[tuple[str, str, str]] = []
    monkeypatch.setattr(uc, "ensure_catalog", lambda *a, **k: None)
    monkeypatch.setattr(uc, "ensure_schema", lambda *a, **k: None)
    monkeypatch.setattr(
        uc,
        "register_external",
        lambda base, schema, table, columns, location, catalog: registered.append(
            (catalog, schema, table)
        ),
    )
    store = DeltaStore(spark, AddressLayout("shipping", tmp_path), catalog_url="http://uc")
    one = spark.createDataFrame([(1, "a")], ["id", "v"])
    store.merge("silver_vessels", one, ["id"])
    registered.clear()
    two = spark.createDataFrame([(1, "A"), (2, "b")], ["id", "v"])
    store.merge("silver_vessels", two, ["id"])
    assert registered == [("shipping_dev", "silver", "vessels")]


@pytest.mark.tc("TC-20")
def test_register_rejects_missing_table(spark, memory, tmp_path):
    """Both adapters fail on a table that was never written, catalog or not."""
    for store in (memory, DeltaStore(spark, AddressLayout("shipping", tmp_path))):
        with pytest.raises(Exception, match="NOT_FOUND|not found|PATH_NOT_FOUND"):
            store.register("bronze_missing")


@pytest.mark.tc("TC-20")
def test_register_without_catalog_keeps_table_unchanged(spark, memory, tmp_path):
    df = spark.createDataFrame([(1, "SGSIN")], ["id", "locode"])
    for store in (memory, DeltaStore(spark, AddressLayout("shipping", tmp_path))):
        store.write("bronze_vessels", df)
        store.register("bronze_vessels")
        assert_df_equality(store.read("bronze_vessels"), df, ignore_row_order=True)
