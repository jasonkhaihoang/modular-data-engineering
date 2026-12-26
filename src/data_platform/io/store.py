from __future__ import annotations

import os
from pathlib import Path
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from data_platform.io import paths, readers, uc, writers


def _merge_condition(keys: list[str]) -> str:
    return " AND ".join(f"t.{k} = s.{k}" for k in keys)


def delta_path(table: str, domain: str = "shipping", lake_root: str | Path | None = None):
    layer, sep, entity = table.partition("_")
    if not sep or layer not in paths.LAYERS or not entity:
        raise ValueError(f"unknown logical table: {table!r}")
    if lake_root is not None:
        return Path(lake_root) / domain / layer / entity
    return paths.lake_path(domain, layer, entity)


class TableStore(Protocol):
    def read(self, table: str) -> DataFrame: ...
    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None: ...
    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None: ...
    def exists(self, table: str) -> bool: ...


class DeltaStore:
    def __init__(
        self,
        spark: SparkSession,
        domain: str = "shipping",
        env: str = "dev",
        catalog_url: str | None = None,
        catalog: str | None = None,
        lake_root: str | Path | None = None,
    ):
        self._spark = spark
        self._domain = domain
        self._env = env
        self._catalog = uc.catalog_name(domain, env, catalog)
        self._catalog_url = catalog_url
        self._lake_root = Path(lake_root) if lake_root is not None else None

    def path(self, table: str):
        return delta_path(table, self._domain, self._lake_root)

    @property
    def spark(self) -> SparkSession:
        return self._spark

    def _path(self, table: str):
        return self.path(table)

    def _catalog_active(self) -> bool:
        return bool(
            self._catalog_url
            and self._spark.conf.get("spark.sql.defaultCatalog", "") == self._catalog
        )

    def read(self, table: str) -> DataFrame:
        path = self._path(table)
        if table.startswith("raw_"):
            return readers.read_parquet(self._spark, path)
        layer, _, entity = table.partition("_")
        if self._catalog_active() and layer in ("silver", "gold") and not entity.endswith("_rt"):
            return self._spark.table(f"{self._catalog}.{layer}.{entity}")
        return readers.read_delta(self._spark, path)

    def exists(self, table: str) -> bool:
        path = self._path(table)
        if table.startswith("raw_"):
            return path.exists()
        layer, _, entity = table.partition("_")
        if self._catalog_active() and layer in ("silver", "gold") and not entity.endswith("_rt"):
            return self._spark.catalog.tableExists(f"{self._catalog}.{layer}.{entity}")
        return (path / "_delta_log").exists()

    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None:
        path = self._path(table)
        if table.startswith("raw_"):
            writers.write_parquet(df, path, mode)
            return
        writers.write_delta(
            df,
            path,
            mode,
            change_data_feed=self._cdf_layer(table),
            options={"mergeSchema": "true"} if mode == "append" else None,
        )
        self._register(table, df)

    @staticmethod
    def _cdf_layer(table: str) -> bool:
        layer, _, _ = table.partition("_")
        return layer in ("bronze", "silver")

    def register(self, table: str) -> None:
        """Register an existing lake Delta table in Unity Catalog (no data write)."""
        if table.startswith("raw_"):
            return
        self._register(table, self.read(table))

    def _register(self, table: str, df: DataFrame) -> None:
        if not self._catalog_url:
            return
        layer, _, entity = table.partition("_")
        uc.ensure_catalog(self._catalog_url, self._catalog)
        uc.ensure_schema(self._catalog_url, layer, catalog=self._catalog)
        uc.register_external(
            self._catalog_url,
            layer,
            entity,
            columns=[
                uc.column_def(f.name, type(f.dataType).__name__, i)
                for i, f in enumerate(df.schema.fields)
            ],
            location=self._path(table).resolve().as_uri(),
            catalog=self._catalog,
        )

    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None:
        from delta.tables import DeltaTable

        path = str(self._path(table))
        if not os.path.exists(os.path.join(path, "_delta_log")):
            self.write(table, df, mode="overwrite")
            return
        target = DeltaTable.forPath(self._spark, path)
        (
            target.alias("t")
            .merge(df.alias("s"), _merge_condition(keys))
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        self._register(table, df)


class MemoryStore:
    def __init__(self, spark: SparkSession, namespace: str):
        self._spark = spark
        self._namespace = namespace
        self._views: list[str] = []
        self._persisted: list[DataFrame] = []

    def _view(self, table: str) -> str:
        return f"{self._namespace}__{table}"

    def read(self, table: str) -> DataFrame:
        return self._spark.table(self._view(table))

    def exists(self, table: str) -> bool:
        return self._view(table) in self._views

    def _cache(self, df: DataFrame) -> DataFrame:
        cached = df.persist()
        self._persisted.append(cached)
        return cached

    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None:
        view = self._view(table)
        if mode == "append" and view in self._views:
            df = self._spark.table(view).union(df)
        df = self._cache(df)
        df.createOrReplaceTempView(view)
        if view not in self._views:
            self._views.append(view)

    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None:
        view = self._view(table)
        if df.dropDuplicates(keys).count() != df.count():
            raise ValueError(f"merge keys {keys} not unique in {table}")
        if view not in self._views:
            df = self._cache(df)
            df.createOrReplaceTempView(view)
            self._views.append(view)
            return
        existing = self._spark.table(view)
        if existing.dropDuplicates(keys).count() != existing.count():
            raise ValueError(f"merge keys {keys} not unique in {table}")
        kept = existing.join(df.select(*keys).distinct(), on=keys, how="left_anti")
        merged = self._cache(kept.unionByName(df, allowMissingColumns=True))
        merged.createOrReplaceTempView(view)

    def drop_namespace(self) -> None:
        for df in self._persisted:
            df.unpersist()
        self._persisted.clear()
        for view in self._views:
            self._spark.catalog.dropTempView(view)
        self._views.clear()
