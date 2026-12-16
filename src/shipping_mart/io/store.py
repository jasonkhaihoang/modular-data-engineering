from __future__ import annotations

from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from shipping_mart.io import paths, readers, uc, writers


def _merge_condition(keys: list[str]) -> str:
    return " AND ".join(f"t.{k} = s.{k}" for k in keys)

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
    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None: ...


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

    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None:
        from delta.tables import DeltaTable

        if self._catalog_url:
            name = uc.uc_name(table)
            try:
                target = DeltaTable.forName(self._spark, name)
            except Exception:
                self.write(table, df, mode="overwrite")
                return
        else:
            import os

            path = str(delta_path(table))
            if not os.path.exists(os.path.join(path, "_delta_log")):
                writers.write_delta(df, path, "overwrite")
                return
            target = DeltaTable.forPath(self._spark, path)
        (
            target.alias("t")
            .merge(df.alias("s"), _merge_condition(keys))
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )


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

    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None:
        view = self._view(table)
        if df.dropDuplicates(keys).count() != df.count():
            raise ValueError(f"merge keys {keys} not unique in {table}")
        if view not in self._views:
            df.createOrReplaceTempView(view)
            self._views.append(view)
            return
        existing = self._spark.table(view)
        if existing.dropDuplicates(keys).count() != existing.count():
            raise ValueError(f"merge keys {keys} not unique in {table}")
        kept = existing.join(df.select(*keys).distinct(), on=keys, how="left_anti")
        merged = kept.unionByName(df, allowMissingColumns=True)
        merged.createOrReplaceTempView(view)

    def drop_namespace(self) -> None:
        for view in self._views:
            self._spark.catalog.dropTempView(view)
        self._views.clear()
