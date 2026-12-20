"""AC-1, AC-2, TC-3, TC-4, TC-5, TC-7, TC-19, TC-32: silver clean shell via MemoryStore; all reject paths with reason codes."""

import pytest
from chispa import assert_df_equality

from shipping_mart.generate import LOCODE_SET
from shipping_mart.io import MemoryStore
from shipping_mart.silver.clean import clean_events, clean_vessels, clean_voyages
from shipping_mart.silver.stage import clean_stage

LOCODES = sorted(LOCODE_SET)


@pytest.fixture()
def mem_store(spark):
    store = MemoryStore(spark, namespace="test_silver")
    yield store
    store.drop_namespace()


def _run(spark, mem_store, name, clean_fn, rows, columns, *args):
    mem_store.write(f"bronze_{name}", spark.createDataFrame(rows, columns))
    clean_stage(mem_store, name, clean_fn, *args)
    return (
        mem_store.read(f"silver_{name}"),
        mem_store.read(f"silver_{name}_quarantine"),
    )


def test_clean_vessels_dedupes_and_quarantines_bad_teu(spark, mem_store):
    clean, q = _run(
        spark,
        mem_store,
        "vessels",
        clean_vessels,
        [
            ("V1", "9111111", 5000),
            ("V1", "9111111", 5000),
            ("V2", "9222222", -3),
            ("V3", "9333333", 0),
            ("V4", "9444444", 2500),
        ],
        ["vessel_id", "imo", "capacity_teu"],
    )
    assert clean.count() == 2
    assert q.filter("reason_code = 'duplicate'").count() == 1
    assert q.filter("reason_code = 'bad_teu'").count() == 2


def test_clean_voyages_rejects_bad_locode_and_time(spark, mem_store):
    clean, q = _run(
        spark,
        mem_store,
        "voyages",
        clean_voyages,
        [
            ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-02T00:00:00"),
            ("Y2", "V1", "XXXXX", "NLRTM", "2024-01-01T00:00:00", "2024-01-02T00:00:00"),
            ("Y3", "V1", "SGSIN", "NLRTM", "2024-01-05T00:00:00", "2024-01-02T00:00:00"),
        ],
        ["voyage_id", "vessel_id", "origin", "dest", "dep_actual", "arr_actual"],
        LOCODES,
    )
    assert clean.count() == 1
    assert q.filter("reason_code = 'invalid_locode'").count() == 1
    assert q.filter("reason_code = 'arr_before_dep'").count() == 1


def test_clean_events_rejects_all_faults(spark, mem_store):
    clean, q = _run(
        spark,
        mem_store,
        "container_events",
        clean_events,
        [
            ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
            ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
            ("E2", "C2", "Y1", "XXXXX", "LOAD", "2024-01-01T00:00:00", 2),
            ("E3", "C3", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", -1),
            (None, "C4", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
            ("E5", "C5", None, "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
            ("E6", "C6", "Y1", "SGSIN", "LOAD", "not-a-timestamp", 2),
            ("E7", "C7", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", None),
        ],
        ["event_id", "container_id", "voyage_id", "port", "event_type", "event_time", "teu"],
        LOCODES,
    )
    assert clean.count() == 1
    reasons = {r.reason_code for r in q.select("reason_code").distinct().collect()}
    assert {"duplicate", "invalid_locode", "bad_teu", "null_key", "bad_timestamp"} <= reasons
    assert q.filter("reason_code = 'duplicate'").count() == 1
    assert q.filter("reason_code = 'null_key'").count() == 2
    assert q.filter("reason_code = 'bad_timestamp'").count() == 1


def test_clean_vessels_null_teu_quarantined(spark, mem_store):
    clean, q = _run(
        spark,
        mem_store,
        "vessels",
        clean_vessels,
        [("V1", "9111111", 5000), ("V2", "9222222", None)],
        ["vessel_id", "imo", "capacity_teu"],
    )
    assert clean.count() == 1
    assert q.filter("reason_code = 'bad_teu'").count() == 1


def test_clean_stage_routes_via_store(spark, mem_store):
    mem_store.write(
        "bronze_vessels",
        spark.createDataFrame(
            [("V1", "9111111", 5000), ("V2", "9222222", -1)],
            ["vessel_id", "imo", "capacity_teu"],
        ),
    )
    clean_stage(mem_store, "vessels", clean_vessels)
    assert mem_store.read("silver_vessels").count() == 1
    assert mem_store.read("silver_vessels_quarantine").count() == 1
    stored_q = mem_store.read("silver_vessels_quarantine")
    assert stored_q.filter("source_table = 'silver_vessels'").count() == 1
    expected = spark.createDataFrame(
        [("V1", "9111111", 5000)], ["vessel_id", "imo", "capacity_teu"]
    )
    assert_df_equality(
        mem_store.read("silver_vessels").select("vessel_id", "imo", "capacity_teu"),
        expected,
        ignore_row_order=True,
        ignore_nullable=True,
    )
