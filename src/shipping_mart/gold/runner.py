from __future__ import annotations

from importlib import resources
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from shipping_mart.contracts.check import assert_product
from shipping_mart.io.store import TableStore

QUERIES = ("port_performance", "voyage_economics", "container_journeys")

GOLD_KEYS = {
    "port_performance": ["locode", "month"],
    "voyage_economics": ["voyage_id"],
    "container_journeys": ["container_id"],
}


def _load_sql(name: str) -> str:
    return (resources.files("shipping_mart.gold.queries") / f"{name}.sql").read_text()


def _assert_product(df: DataFrame, name: str) -> None:
    assert_product(df, name)


def run_product(
    spark: SparkSession,
    store: TableStore,
    name: str,
    views: dict[str, DataFrame],
    args: dict[str, Any] | None = None,
) -> DataFrame:
    created = list(views)
    try:
        for view_name, df in views.items():
            df.createOrReplaceTempView(view_name)
        df = spark.sql(_load_sql(name), args=args or {})
        _assert_product(df, f"gold_{name}")
        store.merge(f"gold_{name}", df, GOLD_KEYS[name])
        return df
    finally:
        for view in created:
            spark.catalog.dropTempView(view)
