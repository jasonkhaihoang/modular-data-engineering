"""AC-1, AC-2, AC-5, AC-6, TC-6, TC-14, TC-19, TC-32: gold run_product shell; sane spot-checks on products."""

import pytest
from chispa import assert_df_equality

from shipping_mart.gold.runner import run_product
from shipping_mart.io import MemoryStore


@pytest.fixture()
def mem_store(spark):
    store = MemoryStore(spark, namespace="test_gold")
    yield store
    store.drop_namespace()


def _silver(spark):
    vessels = spark.createDataFrame(
        [("V1", "9111111", 10000)], ["vessel_id", "imo", "capacity_teu"]
    )
    voyages = spark.createDataFrame(
        [
            (
                "Y1",
                "V1",
                "SGSIN",
                "NLRTM",
                "2024-01-01T00:00:00",
                "2024-01-01T01:00:00",
                "2024-02-01T00:00:00",
                "2024-02-01T00:00:00",
            )
        ],
        [
            "voyage_id",
            "vessel_id",
            "origin",
            "dest",
            "dep_planned",
            "dep_actual",
            "arr_planned",
            "arr_actual",
        ],
    )
    events = spark.createDataFrame(
        [
            ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
            ("E2", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
            ("E3", "C2", "Y1", "NLRTM", "LOAD", "2024-01-20T00:00:00", 4),
        ],
        ["event_id", "container_id", "voyage_id", "port", "event_type", "event_time", "teu"],
    )
    return {"vessels": vessels, "voyages": voyages, "container_events": events}


def test_run_port_performance(spark, mem_store):
    out = run_product(spark, mem_store, "port_performance", _silver(spark))
    assert out.count() == 2
    assert out.filter("avg_dwell_hrs < 0").count() == 0
    bad_pct = out.filter("on_time_pct < 0 OR on_time_pct > 100").count()
    assert bad_pct == 0
    assert mem_store.read("gold_port_performance").count() == 2


def test_run_voyage_economics(spark, mem_store):
    out = run_product(spark, mem_store, "voyage_economics", _silver(spark))
    assert out.count() == 1
    row = out.collect()[0]
    assert row["lane"] == "SGSIN->NLRTM"
    assert row["delay_hrs"] == 0.0
    assert 0.0 < row["utilization_pct"] <= 100.0


def test_run_container_journeys(spark, mem_store):
    out = run_product(spark, mem_store, "container_journeys", _silver(spark))
    assert out.count() == 2
    c1 = out.filter("container_id = 'C1'").collect()[0]
    assert c1["transship_count"] == 0
    assert c1["total_dwell_hrs"] == 48.0
    assert out.filter("total_dwell_hrs < 0").count() == 0


def test_run_product_with_args(spark, mem_store):
    out = run_product(
        spark,
        mem_store,
        "port_performance",
        _silver(spark),
        args={},
    )
    assert out.count() == 2
