"""In-memory storage adapter for explicit TableStore seam tests only."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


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

    def write(
        self,
        table: str,
        df: DataFrame,
        mode: str = "overwrite",
        *,
        change_data_feed: bool | None = None,
        options: dict[str, str] | None = None,
    ) -> None:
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

    def register(self, table: str) -> None:
        """No catalog to publish to; only check that the table exists."""
        if not table.startswith("raw_"):
            self.read(table)

    def drop_namespace(self) -> None:
        for df in self._persisted:
            df.unpersist()
        self._persisted.clear()
        for view in self._views:
            self._spark.catalog.dropTempView(view)
        self._views.clear()
