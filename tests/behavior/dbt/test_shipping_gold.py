"""AC-1, AC-2, AC-5, AC-6, AC-14, TC-6, TC-14, TC-32, TC-55.

Shipping dbt gold models on tiny real Delta fixtures: gold products satisfy
sane bounds and expected grain; schema/singular dbt tests pass and fail on
mutated data.
"""

from __future__ import annotations

import pytest

from data_platform import batch
from data_platform.io import writers
from tests.behavior.dbt.helpers import VESSEL_COLS, read_table, write_shipping_bronze


@pytest.mark.tc("TC-6")
def test_gold_port_performance(spark, base_lake):
    """TC-6: gold_port_performance sane bounds and expected grain on the fixture."""
    out = read_table(spark, base_lake["lake"], "shipping", "gold", "port_performance")
    assert out.count() == 3
    assert out.filter("avg_dwell_hrs < 0").count() == 0
    assert out.filter("on_time_pct < 0 OR on_time_pct > 100").count() == 0
    assert out.filter("total_teu <= 0").count() == 0
    row = (
        out.filter("locode = 'SGSIN'")
        .select("vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct")
        .collect()[0]
    )
    assert row["vessel_calls"] == 1
    assert row["total_teu"] == 4
    assert float(row["avg_dwell_hrs"]) == 48.0
    assert float(row["on_time_pct"]) == 100.0


@pytest.mark.tc("TC-6")
def test_gold_voyage_economics(spark, base_lake):
    """TC-6: gold_voyage_economics lane, delay and utilization bounds."""
    out = read_table(spark, base_lake["lake"], "shipping", "gold", "voyage_economics")
    assert out.count() == 2
    assert out.filter("utilization_pct < 0 OR utilization_pct > 100").count() == 0
    y1 = out.filter("voyage_id = 'Y1'").collect()[0]
    assert y1["lane"] == "SGSIN->NLRTM"
    assert float(y1["delay_hrs"]) == 0.0
    assert 0.0 < float(y1["utilization_pct"]) <= 100.0
    y2 = out.filter("voyage_id = 'Y2'").collect()[0]
    assert float(y2["delay_hrs"]) == 6.0


@pytest.mark.tc("TC-6")
def test_gold_container_journeys(spark, base_lake):
    """TC-6: gold_container_journeys origin/dest, transship count and dwell."""
    out = read_table(spark, base_lake["lake"], "shipping", "gold", "container_journeys")
    assert out.count() == 2
    assert out.filter("total_dwell_hrs < 0 OR transship_count < 0").count() == 0
    c1 = out.filter("container_id = 'C1'").collect()[0]
    assert (c1["origin"], c1["dest"]) == ("SGSIN", "NLRTM")
    assert c1["transship_count"] == 1
    assert float(c1["total_dwell_hrs"]) == 624.0


@pytest.mark.tc("TC-14", "TC-32")
def test_gold_models_sql(spark, base_lake):
    """TC-14, TC-32: gold models execute on silver Delta tables and materialize as Delta."""
    for entity in ("port_performance", "voyage_economics", "container_journeys"):
        path = base_lake["lake"] / "shipping" / "gold" / entity
        assert (path / "_delta_log").exists()
        assert read_table(spark, base_lake["lake"], "shipping", "gold", entity).count() > 0


@pytest.mark.tc("TC-55")
def test_dbt_schema_tests_pass(base_lake):
    """TC-55: dbt schema/singular tests pass on the fixture."""
    proc = batch.run_dbt(
        "test",
        select="tag:silver tag:gold",
        lake_root=base_lake["lake"],
        project="shipping",
    )
    assert proc.returncode == 0


@pytest.mark.tc("TC-55")
def test_dbt_schema_tests_fail_on_mutation(spark, tmp_path):
    """TC-55: mutating clean silver data to violate a schema test fails dbt test."""
    lake = tmp_path / "lake"
    write_shipping_bronze(spark, lake)
    batch.run_dbt("run", select="tag:silver", lake_root=lake, project="shipping")
    batch.run_dbt("test", select="tag:silver", lake_root=lake, project="shipping")
    writers.write_delta(
        spark.createDataFrame([("V1", "9111111", 5000)], VESSEL_COLS),
        lake / "shipping" / "silver" / "vessels",
        mode="append",
    )
    with pytest.raises(RuntimeError):
        batch.run_dbt("test", select="tag:silver", lake_root=lake, project="shipping")
