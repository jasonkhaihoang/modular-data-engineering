"""AC-23, AC-26, TC-27, TC-59, TC-66: RT product configuration, trigger bounds, native Iceberg sink.

Pure config/static checks — no Spark/Delta I/O and no external services.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from data_platform.streaming import (
    DEFAULT_TRIGGER_MINUTES,
    MAX_TRIGGER_MINUTES,
    MIN_TRIGGER_MINUTES,
    IcebergRtSink,
    assert_streaming_owned,
    catalog_conf,
    retract_delete_sql,
    upsert_merge_sql,
    validate_trigger_minutes,
)
from data_platform.streaming.iceberg import ICEBERG_SPARK_PACKAGE, create_table_sql
from data_platform.streaming.rt import rewind_idle_offset
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS
from shipping.streaming import PRODUCTS as SHIPPING_PRODUCTS

SHIPPING_PRODUCT = SHIPPING_PRODUCTS["gold_port_performance_rt"]
FINANCE_PRODUCT = FINANCE_PRODUCTS["gold_document_late_presentation_ops_rt"]


@pytest.mark.tc("TC-59")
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


@pytest.mark.tc("TC-27", "TC-59")
def test_native_iceberg_sink():
    """TC-27, TC-59, AC-23: RT gold sink is native Iceberg through UC Iceberg REST, not Delta/UniForm."""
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
    assert "delta" not in sql.lower()
    assert "uniform" not in sql.lower()
    assert "universalformat" not in sql.lower()

    with pytest.raises(ValueError):
        IcebergRtSink(properties={"delta.universalFormat.enabledFormats": "iceberg"}).create_sql(
            SHIPPING_PRODUCT
        )
    assert "USING iceberg" in create_table_sql(
        "uc_iceberg", "gold", "port_performance_rt", [("locode", "string")]
    )
    with pytest.raises(ValueError, match="streaming-owned"):
        sink.table_name(type("P", (), {"entity": "port_performance", "name": "gold_port_performance"})())


@pytest.mark.tc("TC-59")
def test_single_writer_ownership():
    """TC-59, AC-23: streaming products are only *_rt; batch silver/gold are not streaming-owned."""
    from finance import pipeline as finance_pipeline
    from shipping import pipeline as shipping_pipeline

    streaming_tables = set(SHIPPING_PRODUCTS) | set(FINANCE_PRODUCTS)
    assert streaming_tables == {
        "gold_port_performance_rt",
        "gold_document_late_presentation_ops_rt",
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


@pytest.mark.tc("TC-27", "TC-66")
def test_rt_native_iceberg_no_uniform_lag():
    """TC-27, TC-66, AC-23: RT gold is native Iceberg (no UniForm conversion lag); standard gold stays UniForm."""
    repo = Path(__file__).resolve().parents[2]
    for product in (SHIPPING_PRODUCT, FINANCE_PRODUCT):
        assert product.sink_format == "iceberg"
        sink = IcebergRtSink()
        sql = sink.create_sql(product)
        assert "USING iceberg" in sql
        assert "universalFormat" not in sql
        assert "enableIcebergCompat" not in sql
        assert "columnMapping" not in sql
    for project in ("shipping", "finance"):
        dbt_project = (repo / "dbt" / project / "dbt_project.yml").read_text()
        assert "delta.universalFormat.enabledFormats" in dbt_project
        # Local/temp external Delta keeps V2; catalog-managed UC mode converts to V3.
        assert "delta.enableIcebergCompatV2" in dbt_project
        assert "delta.enableIcebergCompatV3" not in dbt_project
    materialization = (
        repo / "dbt" / "shared" / "macros" / "materializations" / "delta_cdf_merge.sql"
    ).read_text()
    assert "DBT_CATALOG_MANAGED" in materialization
    assert "delta.enableIcebergCompatV3" in materialization


@pytest.mark.tc("TC-59")
def test_rt_source_catalog_seam():
    from data_platform.streaming.rt import _catalog_table

    assert _catalog_table("silver_container_events", "shipping_dev") == (
        "shipping_dev.silver.container_events"
    )
    assert _catalog_table("silver_presentations", "finance_dev") == (
        "finance_dev.silver.presentations"
    )


@pytest.mark.tc("TC-79")
def test_finance_ops_rt_config_and_schema():
    """TC-79, AC-23: focused B/L late-presentation queue keyed by presentation_id; old aggregate retired."""
    assert set(FINANCE_PRODUCTS) == {"gold_document_late_presentation_ops_rt"}
    assert "gold_document_discrepancies_rt" not in FINANCE_PRODUCTS
    product = FINANCE_PRODUCT
    assert product.name == "gold_document_late_presentation_ops_rt"
    assert product.domain == "finance"
    assert product.layer == "gold"
    assert product.entity == "document_late_presentation_ops_rt"
    assert product.upstream == "silver_presentations"
    assert product.keys == ("presentation_id",)
    assert product.snapshots == ("silver_presentations",)
    assert product.sink_format == "iceberg"
    assert product.trigger_minutes == 30
    assert product.retract_sql.strip()

    columns = dict(product.schema)
    assert columns == {
        "presentation_id": "string",
        "lc_id": "string",
        "doc_type": "string",
        "amount": "double",
        "presented_date": "timestamp",
        "discrepancy_code": "string",
        "discrepancy_reason": "string",
    }
    # Derived semantic flags stay in the finance semantic view, not as stored columns.
    assert "requires_buyer_waiver" not in columns
    assert "shipping_line_responsible" not in columns
    assert "month" not in columns

    sink = IcebergRtSink()
    assert sink.table_name(product) == (
        "uc_iceberg.gold.document_late_presentation_ops_rt"
    )
    sql = sink.create_sql(product)
    assert "USING iceberg" in sql
    assert "presentation_id string" in sql
    assert "discrepancy_reason string" in sql
    assert "gold_document_discrepancies_rt" not in sql


@pytest.mark.tc("TC-79")
def test_rt_sink_retraction_sql_aligned():
    """TC-79: both native Iceberg lifecycle statements key on presentation_id and delete leaving rows."""
    table = "uc_iceberg.gold.document_late_presentation_ops_rt"
    retract_sql = retract_delete_sql(table, "_rt_retract", ("presentation_id",))
    assert retract_sql == (
        f"MERGE INTO {table} t USING _rt_retract s ON t.presentation_id = s.presentation_id "
        "WHEN MATCHED THEN DELETE"
    )
    upsert_sql = upsert_merge_sql(
        table,
        "_rt_sink",
        ("presentation_id", "discrepancy_reason"),
        ("presentation_id",),
    )
    assert "ON t.presentation_id = s.presentation_id" in upsert_sql
    assert "WHEN MATCHED THEN UPDATE SET" in upsert_sql
    assert "WHEN NOT MATCHED THEN INSERT" in upsert_sql
    import inspect

    from data_platform.streaming import DeltaRtSink

    for sink_cls in (DeltaRtSink, IcebergRtSink):
        assert "retract" in inspect.signature(sink_cls.merge).parameters


def _offset_text(version: int) -> str:
    return "v1\n{}\n" + json.dumps({"reservoirVersion": version, "index": -100}) + "\n"


@pytest.mark.tc("TC-95")
def test_idle_offset_rewinds_only_one_past_latest():
    rewound = rewind_idle_offset(_offset_text(8), 7)
    assert rewound is not None
    lines = rewound.splitlines()
    assert lines[:2] == ["v1", "{}"]
    assert json.loads(lines[-1]) == {"reservoirVersion": 7, "index": -100}
    for version in (6, 7):
        assert rewind_idle_offset(_offset_text(version), 7) is None
    for text in ("", "v1\nnot-json\n", "v1\n-\n", "v1\n[]\n"):
        assert rewind_idle_offset(text, 7) is None


@pytest.mark.tc("TC-95")
def test_idle_offset_rejects_source_history_reset():
    with pytest.raises(ValueError, match="recreated"):
        rewind_idle_offset(_offset_text(9), 7)
