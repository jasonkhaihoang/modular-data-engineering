from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from data_platform.auth import UC_TOKEN, EntraOidcConfig
from data_platform.io.storage import S3Config

UC_SPARK_PACKAGE = "io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0"
DELTA_ICEBERG_PACKAGE = "io.delta:delta-iceberg_2.13:4.4.1"
KAFKA_SPARK_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.4.1"


def get_spark(
    app_name: str = "mde-spark",
    catalog_url: str | None = None,
    catalog: str | None = None,
    extra_packages: list[str] | None = None,
    extra_conf: dict[str, str] | None = None,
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
        .config("spark.default.parallelism", "2")
    )
    s3 = S3Config.load()
    if s3:
        for key, value in s3.spark_conf().items():
            builder = builder.config(key, value)
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    packages: list[str] = list(extra_packages or [])
    if s3:
        packages.append(HADOOP_AWS_PACKAGE)
    if catalog_url:
        if not catalog:
            raise ValueError("catalog is required when catalog_url is provided")
        builder = (
            builder.config(
                f"spark.sql.catalog.{catalog}",
                "io.unitycatalog.spark.UCSingleCatalog",
            )
            .config(f"spark.sql.catalog.{catalog}.uri", catalog_url)
            .config("spark.sql.defaultCatalog", catalog)
        )
        entra = EntraOidcConfig.load()
        auth_conf = (
            entra.spark_catalog_conf(catalog, catalog_url)
            if entra
            else {f"spark.sql.catalog.{catalog}.token": os.environ.get(UC_TOKEN, "")}
        )
        for key, value in auth_conf.items():
            builder = builder.config(key, value)
        packages += [UC_SPARK_PACKAGE, DELTA_ICEBERG_PACKAGE]
    if packages:
        from delta import configure_spark_with_delta_pip

        return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()
