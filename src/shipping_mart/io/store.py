from __future__ import annotations

from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from shipping_mart.io import paths, readers, uc, writers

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
    def __init__(self, spark: SparkSession, catalog_url: str | None = None):
        self._spark = spark
        self._catalog_url = catalog_url

    def read(self, table: str) -> DataFrame:
        path = delta_path(table)
        if table.startswith("raw_"):
            return readers.read_parquet(self._spark, path)
        return readers.read_delta(self._spark, path)

    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None:
        if self._catalog_url:
            name = uc.uc_name(table)
            _, schema, entity = name.split(".")
            path = delta_path(table)
            if table.startswith("raw_"):
                writers.write_parquet(df, path, mode)
                return
            writers.write_delta(df, path, mode)
            uc.ensure_catalog(self._catalog_url)
            uc.ensure_schema(self._catalog_url, schema)
            uc.register_external(
                self._catalog_url,
                schema,
                entity,
                columns=[
                    uc.column_def(f.name, type(f.dataType).__name__, i)
                    for i, f in enumerate(df.schema.fields)
                ],
                location=f"file:///opt/uc-data/lake/{schema}/{entity}",
            )
            return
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
