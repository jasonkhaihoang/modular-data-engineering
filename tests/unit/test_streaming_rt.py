"""AC-23, TC-59, TC-66: RT products from Delta CDF micro-batches with native Iceberg sinks.

Covers the `foreachBatch` SQL transform, idempotent natural-key MERGE, trigger
bounds (30 min default, 1–50 min configurable), single-writer ownership, and
the native Iceberg sink config via the UC Iceberg REST catalog (no UniForm).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from data_platform.io import writers
from data_platform.streaming import (
    DEFAULT_TRIGGER_MINUTES,
    MAX_TRIGGER_MINUTES,
    MIN_TRIGGER_MINUTES,
    DeltaRtSink,
    IcebergRtSink,
    RtProduct,
    apply_rt_micro_batch,
    assert_streaming_owned,
    cdf_window,
    catalog_conf,
    is_native_iceberg_sql,
    validate_trigger_minutes,
)
from data_platform.streaming.iceberg import ICEBERG_SPARK_PACKAGE, create_table_sql
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS
from shipping.streaming import PRODUCTS as SHIPPING_PRODUCTS

SHIPPING_PRODUCT = SHIPPING_PRODUCTS["gold_port_performance_rt"]
FINANCE_PRODUCT = FINANCE_PRODUCTS["gold_document_discrepancies_rt"]

EVENT_COLS = ["event_id", "container_id", "voyage_id", "port", "event_type", "event_time", "teu"]
VOYAGE_COLS = [
    "voyage_id",
    "vessel_id",
    "origin",
    "dest",
    "dep_planned",
    "dep_actual",
    "arr_planned",
    "arr_actual",
]
PRES_COLS = ["presentation_id", "lc_id", "doc_type", "amount", "presented_date", "discrepancy_code"]


def _write_versions(spark, path, cols, v0_rows, v1_rows=None):
    writers.write_delta(
        spark.createDataFrame(v0_rows, cols), path, mode="overwrite", change_data_feed=True
    )
    if v1_rows is not None:
        writers.write_delta(
            spark.createDataFrame(v1_rows, cols), path, mode="append", change_data_feed=True
        )


@pytest.fixture()
def shipping_lake(spark, tmp_path):
    lake = tmp_path / "shipping"
    events = [
        ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
        ("E2", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
        ("W1", "C2", "Y2", "NLRTM", "LOAD", "2024-02-05T00:00:00", 3),
    ]
    events_v1 = [("E3", "C3", "Y1", "SGSIN", "LOAD", "2024-01-11T00:00:00", 3)]
    voyages = [
        ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
        ("Y2", "V1", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-03T00:00:00"),
    ]
    _write_versions(spark, lake / "silver" / "container_events", EVENT_COLS, events, events_v1)
    _write_versions(spark, lake / "silver" / "voyages", VOYAGE_COLS, voyages)
    return lake


@pytest.fixture()
def finance_lake(spark, tmp_path):
    lake = tmp_path / "finance"
    v0 = [
        ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE"),
        ("P2", "L1", "INVOICE", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION"),
        ("P3", "L2", "BILL_OF_LADING", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH"),
    ]
    v1 = [("P4", "L1", "INVOICE", 150.0, "2024-02-15T00:00:00", "NONE")]
    _write_versions(spark, lake / "silver" / "presentations", PRES_COLS, v0, v1)
    return lake


def _snapshot(spark, lake, entity):
    return spark.read.format("delta").load(str(lake / "silver" / entity))


def test_cdf_micro_batch_transform(spark, shipping_lake, finance_lake, tmp_path):
    """TC-59, AC-23: CDF window → SQL in foreachBatch → natural-key MERGE is idempotent."""
    changes = cdf_window(
        spark, shipping_lake / "silver" / "container_events", starting_version=1, ending_version=1
    ).cache()
    assert sorted(r["event_id"] for r in changes.collect()) == ["E3"]

    snapshots = {
        "silver_container_events": _snapshot(spark, shipping_lake, "container_events"),
        "silver_voyages": _snapshot(spark, shipping_lake, "voyages"),
    }
    sink = DeltaRtSink(tmp_path)
    out = apply_rt_micro_batch(spark, SHIPPING_PRODUCT, changes, snapshots, sink).cache()
    rows = out.collect()
    assert len(rows) == 1
    row = {k: rows[0][k] for k in rows[0].asDict()}
    assert row["locode"] == "SGSIN"
    assert str(row["month"]).startswith("2024-01-01")
    assert row["vessel_calls"] == 1
    assert row["total_teu"] == 7
    assert float(row["avg_dwell_hrs"]) == 48.0
    assert float(row["on_time_pct"]) == 100.0
    assert out.filter("avg_dwell_hrs < 0 OR on_time_pct < 0 OR on_time_pct > 100 OR total_teu <= 0").count() == 0

    # rerun the same micro-batch: idempotent natural-key MERGE, no duplicates
    apply_rt_micro_batch(spark, SHIPPING_PRODUCT, changes, snapshots, sink)
    stored = spark.read.format("delta").load(str(sink.path(SHIPPING_PRODUCT)))
    assert stored.count() == 1
    assert stored.collect()[0]["total_teu"] == 7

    # finance RT product from its CDF window
    fin_changes = cdf_window(
        spark, finance_lake / "silver" / "presentations", starting_version=1, ending_version=1
    ).cache()
    fin_snapshots = {"silver_presentations": _snapshot(spark, finance_lake, "presentations")}
    fin_out = apply_rt_micro_batch(spark, FINANCE_PRODUCT, fin_changes, fin_snapshots, sink).cache()
    fin_rows = fin_out.collect()
    assert len(fin_rows) == 1
    fin = {k: fin_rows[0][k] for k in fin_rows[0].asDict()}
    assert str(fin["month"]).startswith("2024-02-01")
    assert fin["doc_type"] == "INVOICE"
    assert fin["presentation_count"] == 2
    assert fin["discrepancy_count"] == 0
    assert float(fin["discrepancy_rate_pct"]) == 0.0
    assert fin_out.filter(
        "presentation_count < 0 OR discrepancy_count < 0 "
        "OR discrepancy_rate_pct < 0 OR discrepancy_rate_pct > 100"
    ).count() == 0

    apply_rt_micro_batch(spark, FINANCE_PRODUCT, fin_changes, fin_snapshots, sink)
    stored_fin = spark.read.format("delta").load(str(sink.path(FINANCE_PRODUCT)))
    assert stored_fin.count() == 1
    assert stored_fin.filter(
        "presentation_count < 0 OR discrepancy_count < 0 OR discrepancy_rate_pct < 0 OR discrepancy_rate_pct > 100"
    ).count() == 0


def test_standard_silver_and_gold_untouched(shipping_lake, tmp_path):
    """TC-59, AC-23: streaming writes only *_rt sinks; standard silver/gold stay untouched."""
    standard = [
        shipping_lake / "silver" / "container_events",
        shipping_lake / "silver" / "voyages",
    ]
    before = [(p, sorted(x.name for x in p.rglob("*"))) for p in standard]
    sink = DeltaRtSink(tmp_path)
    assert sink.path(SHIPPING_PRODUCT).parts[-1].endswith("_rt")
    with pytest.raises(ValueError, match="only .*_rt tables are streaming-owned"):
        sink.path(type("Standard", (), {"name": "gold_port_performance"})())
    with pytest.raises(ValueError, match="must end with _rt"):
        RtProduct(
            name="gold_port_performance",
            domain="shipping",
            layer="gold",
            entity="port_performance",
            upstream="silver_container_events",
            keys=("locode", "month"),
            sql="select 1",
        )
    after = [(p, sorted(x.name for x in p.rglob("*"))) for p in standard]
    assert before == after


def test_trigger_config():
    """TC-59, AC-23: RT default trigger is 30 min; per product configurable 1–50 min."""
    assert DEFAULT_TRIGGER_MINUTES == 30
    assert (MIN_TRIGGER_MINUTES, MAX_TRIGGER_MINUTES) == (1, 50)
    for product in (SHIPPING_PRODUCT, FINANCE_PRODUCT):
        assert product.trigger_minutes == 30
        assert product.trigger_spec == "30 minutes"
        for minutes in (1, 15, 50):
            tuned = product.with_trigger(minutes)
            assert tuned.trigger_minutes == minutes
            assert tuned.trigger_spec == f"{minutes} minutes"
        for bad in (0, 51, -5):
            with pytest.raises(ValueError):
                product.with_trigger(bad)
            with pytest.raises(ValueError):
                validate_trigger_minutes(bad)
    with pytest.raises(ValueError):
        validate_trigger_minutes(True)


def test_native_iceberg_sink():
    """TC-59, AC-23: RT gold sink is native Iceberg through UC Iceberg REST, not Delta/UniForm."""
    conf = catalog_conf(
        alias="uc_iceberg",
        rest_uri_value="http://localhost:8082/api/2.1/unity-catalog/iceberg",
        warehouse="shipping_dev",
    )
    assert conf["spark.sql.catalog.uc_iceberg"] == "org.apache.iceberg.spark.SparkCatalog"
    assert conf["spark.sql.catalog.uc_iceberg.type"] == "rest"
    assert conf["spark.sql.catalog.uc_iceberg.uri"] == (
        "http://localhost:8082/api/2.1/unity-catalog/iceberg"
    )
    assert conf["spark.sql.catalog.uc_iceberg.warehouse"] == "shipping_dev"
    assert ICEBERG_SPARK_PACKAGE.startswith("org.apache.iceberg:iceberg-spark-runtime-4.0_2.13")

    sink = IcebergRtSink(catalog="uc_iceberg", namespace="gold")
    assert sink.table_name(SHIPPING_PRODUCT) == "uc_iceberg.gold.port_performance_rt"
    sql = sink.create_sql(SHIPPING_PRODUCT)
    assert sql.startswith("CREATE TABLE IF NOT EXISTS uc_iceberg.gold.port_performance_rt")
    assert "USING iceberg" in sql
    assert is_native_iceberg_sql(sql)
    assert "delta" not in sql.lower()
    assert "uniform" not in sql.lower()
    assert "universalformat" not in sql.lower()

    # Delta/UniForm properties are refused on a native Iceberg RT table
    with pytest.raises(ValueError):
        IcebergRtSink(properties={"delta.universalFormat.enabledFormats": "iceberg"}).create_sql(
            SHIPPING_PRODUCT
        )
    assert "USING iceberg" in create_table_sql(
        "uc_iceberg", "gold", "port_performance_rt", [("locode", "string")]
    )

    # the sink never accepts a standard (non-_rt) table
    with pytest.raises(ValueError, match="streaming-owned"):
        sink.table_name(type("P", (), {"entity": "port_performance", "name": "gold_port_performance"})())


def test_single_writer_ownership():
    """TC-59, AC-23: streaming products are only *_rt; batch silver/gold are not streaming-owned."""
    from finance import pipeline as finance_pipeline
    from shipping import pipeline as shipping_pipeline

    streaming_tables = set(SHIPPING_PRODUCTS) | set(FINANCE_PRODUCTS)
    assert streaming_tables == {
        "gold_port_performance_rt",
        "gold_document_discrepancies_rt",
    }
    batch_tables = set(shipping_pipeline.GOLD_TABLES) | set(finance_pipeline.GOLD_TABLES)
    assert streaming_tables.isdisjoint(batch_tables)
    for name in streaming_tables:
        assert name.endswith("_rt")
        assert assert_streaming_owned(name) == name
    for name in batch_tables | set(shipping_pipeline.SILVER_TABLES) | set(finance_pipeline.SILVER_TABLES):
        with pytest.raises(ValueError):
            assert_streaming_owned(name)
    for product in (SHIPPING_PRODUCT, FINANCE_PRODUCT):
        assert product.sink_format == "iceberg"
        assert product.entity.endswith("_rt")
        assert product.layer == "gold"


def test_rt_native_iceberg_no_uniform_lag():
    """TC-66, AC-23: RT gold is native Iceberg (no UniForm conversion lag); standard gold stays UniForm."""
    repo = Path(__file__).resolve().parents[2]
    for product in (SHIPPING_PRODUCT, FINANCE_PRODUCT):
        assert product.sink_format == "iceberg"
        sink = IcebergRtSink()
        sql = sink.create_sql(product)
        assert "USING iceberg" in sql
        assert "universalFormat" not in sql
        assert "enableIcebergCompat" not in sql
        assert "columnMapping" not in sql
    # standard gold dbt models carry UniForm properties; RT products never do
    dbt_project = (repo / "dbt" / "shipping" / "dbt_project.yml").read_text()
    assert "delta.universalFormat.enabledFormats" in dbt_project
    assert "delta.enableIcebergCompatV2" in dbt_project
