from __future__ import annotations

from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from shipping_mart.io import paths, readers, writers

_LAYERS = {
    "raw": paths.RAW,
    "bronze": paths.BRONZE,
    "silver": paths.SILVER,
    "gold": paths.GOLD,
}


def delta_path(table: str):
    layer, sep, entity = table.partition("_")
    if not sep or layer not in _LAYERS or not entity:
        raise ValueError(f"unknown logical table: {table!r}")
    return _LAYERS[layer] / entity


class TableStore(Protocol):
    def read(self, table: str) -> DataFrame: ...
    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None: ...


class DeltaStore:
    def __init__(self, spark: SparkSession):
        self._spark = spark

    def read(self, table: str) -> DataFrame:
        path = delta_path(table)
        if table.startswith("raw_"):
            return readers.read_parquet(self._spark, path)
        return readers.read_delta(self._spark, path)

    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None:
        path = delta_path(table)
        if table.startswith("raw_"):
            writers.write_parquet(df, path, mode)
        else:
            writers.write_delta(df, path, mode)


class MemoryStore:
    def __init__(self, spark: SparkSession, namespace: str):
        self._spark = spark
        self._namespace = namespace
        self._views: list[str] = []

    def _view(self, table: str) -> str:
        return f"{self._namespace}__{table}"

    def read(self, table: str) -> DataFrame:
        return self._spark.table(self._view(table))

    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None:
        view = self._view(table)
        if mode == "append" and view in self._views:
            df = self._spark.table(view).union(df)
        df.createOrReplaceTempView(view)
        if view not in self._views:
            self._views.append(view)

    def drop_namespace(self) -> None:
        for view in self._views:
            self._spark.catalog.dropTempView(view)
        self._views.clear()
