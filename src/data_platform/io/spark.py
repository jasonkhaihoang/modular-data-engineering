from __future__ import annotations

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

UC_SPARK_PACKAGE = "io.unitycatalog:unitycatalog-spark_2.12:0.2.1"


def get_spark(
    app_name: str = "shipping-mart",
    catalog_url: str | None = None,
    catalog: str = "shipping_dev",
) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
    )
    if catalog_url:
        builder = (
            builder.config(
                f"spark.sql.catalog.{catalog}",
                "io.unitycatalog.spark.UCSingleCatalog",
            )
            .config(f"spark.sql.catalog.{catalog}.uri", catalog_url)
            .config("spark.sql.defaultCatalog", catalog)
        )
        return configure_spark_with_delta_pip(
            builder, extra_packages=[UC_SPARK_PACKAGE]
        ).getOrCreate()
    return configure_spark_with_delta_pip(builder).getOrCreate()
