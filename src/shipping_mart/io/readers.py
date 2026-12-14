from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


def read_parquet(spark: SparkSession, path: str | Path) -> DataFrame:
    return spark.read.parquet(str(path))


def read_delta(spark: SparkSession, path: str | Path) -> DataFrame:
    return spark.read.format("delta").load(str(path))
