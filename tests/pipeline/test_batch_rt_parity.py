"""TC-84: fixed fixtures produce matching batch dbt and Spark RT rule outcomes."""

from __future__ import annotations

import pytest

from data_platform import batch
from data_platform.streaming import DeltaRtSink, apply_rt_micro_batch, cdf_window
from finance.rules import LATE_PRESENTATION_CODE, LATE_PRESENTATION_DOC_TYPE
from finance.streaming import PRODUCTS as FINANCE_PRODUCTS
from shipping.streaming import PRODUCTS as SHIPPING_PRODUCTS
from tests.behavior.dbt.helpers import (
    read_table,
    write_finance_bronze,
    write_shipping_bronze,
)


def _key(value) -> str:
    # Compare the month grain independent of the session display timezone.
    return str(value)[:7] if value is not None else ""


@pytest.mark.tc("TC-84")
def test_shipping_batch_rt_parity(spark, tmp_path):
    lake = tmp_path / "shipping"
    write_shipping_bronze(spark, lake)
    batch.run_dbt(
        "build", select="tag:silver tag:gold", lake_root=lake, project="shipping"
    )

    batch_gold = read_table(spark, lake, "shipping", "gold", "port_performance")
    changes = cdf_window(
        spark, lake / "shipping" / "silver" / "container_events", starting_version=0
    ).cache()
    snapshots = {
        "silver_container_events": read_table(spark, lake, "shipping", "silver", "container_events"),
        "silver_voyages": read_table(spark, lake, "shipping", "silver", "voyages"),
    }
    sink = DeltaRtSink(tmp_path / "rt")
    apply_rt_micro_batch(
        spark, SHIPPING_PRODUCTS["gold_port_performance_rt"], changes, snapshots, sink
    )
    rt = spark.read.format("delta").load(
        str(sink.path(SHIPPING_PRODUCTS["gold_port_performance_rt"]))
    )

    def rows(df):
        return {
            (r["locode"], _key(r["month"])): (
                int(r["vessel_calls"]),
                int(r["total_teu"]),
                round(float(r["avg_dwell_hrs"]), 6),
                round(float(r["on_time_pct"]), 6),
            )
            for r in df.collect()
        }

    assert rows(batch_gold) == rows(rt)
    assert rows(batch_gold)


@pytest.mark.tc("TC-84")
def test_finance_batch_rt_parity(spark, tmp_path):
    lake = tmp_path / "finance"
    write_finance_bronze(spark, lake)
    batch.run_dbt("build", select="tag:silver tag:gold", lake_root=lake, project="finance")

    batch_gold = read_table(
        spark, lake, "finance", "gold", "document_discrepancies_and_causes"
    ).filter(
        f"doc_type = '{LATE_PRESENTATION_DOC_TYPE}' "
        f"AND discrepancy_code = '{LATE_PRESENTATION_CODE}'"
    )
    changes = cdf_window(
        spark, lake / "finance" / "silver" / "presentations", starting_version=0
    ).cache()
    snapshots = {
        "silver_presentations": read_table(spark, lake, "finance", "silver", "presentations")
    }
    sink = DeltaRtSink(tmp_path / "rt")
    apply_rt_micro_batch(
        spark,
        FINANCE_PRODUCTS["gold_document_late_presentation_ops_rt"],
        changes,
        snapshots,
        sink,
    )
    rt = spark.read.format("delta").load(
        str(sink.path(FINANCE_PRODUCTS["gold_document_late_presentation_ops_rt"]))
    )

    def rows(df):
        return {
            (r["presentation_id"], r["doc_type"], r["discrepancy_code"], r["discrepancy_reason"])
            for r in df.collect()
        }

    assert rows(batch_gold) == rows(rt)
    assert rows(batch_gold)
