"""Delta storage adapter implementing the TableStore seam."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from data_platform.io import readers, storage, uc, writers
from data_platform.io.layout import AddressLayout


def _merge_condition(keys: list[str]) -> str:
    return " AND ".join(f"t.{k} = s.{k}" for k in keys)


def delta_exists(spark, path: str | Path) -> bool:
    if storage.is_remote_path(path):
        from delta.tables import DeltaTable

        return DeltaTable.isDeltaTable(spark, str(path))
    return (Path(path) / "_delta_log").exists()


class DeltaStore:
    def __init__(
        self,
        spark: SparkSession,
        layout: AddressLayout,
        *,
        env: str = "dev",
        catalog_url: str | None = None,
        catalog: str | None = None,
    ):
        self._spark = spark
        self._layout = layout
        self._catalog = uc.catalog_name(layout.domain, env, catalog)
        self._catalog_url = catalog_url

    def path(self, table: str) -> Path | str:
        return self._layout.table_path(table)

    def _path_exists(self, path: Path | str) -> bool:
        if not storage.is_remote_path(path):
            return Path(path).exists()
        jvm = self._spark._jvm
        hadoop_path = jvm.org.apache.hadoop.fs.Path(str(path))
        fs = hadoop_path.getFileSystem(self._spark._jsc.hadoopConfiguration())
        return bool(fs.exists(hadoop_path))

    def _delta_exists(self, path: Path | str) -> bool:
        return delta_exists(self._spark, path)

    @property
    def spark(self) -> SparkSession:
        return self._spark

    def _catalog_active(self) -> bool:
        return bool(
            self._catalog_url
            and self._spark.conf.get("spark.sql.defaultCatalog", "") == self._catalog
        )

    def read(self, table: str) -> DataFrame:
        path = self.path(table)
        if table.startswith("raw_"):
            return readers.read_parquet(self._spark, path)
        layer, _, entity = table.partition("_")
        if self._catalog_active() and layer in ("silver", "gold") and not entity.endswith("_rt"):
            return self._spark.table(f"{self._catalog}.{layer}.{entity}")
        return readers.read_delta(self._spark, path)

    def exists(self, table: str) -> bool:
        path = self.path(table)
        if table.startswith("raw_"):
            return self._path_exists(path)
        layer, _, entity = table.partition("_")
        if self._catalog_active() and layer in ("silver", "gold") and not entity.endswith("_rt"):
            return self._spark.catalog.tableExists(f"{self._catalog}.{layer}.{entity}")
        return self._delta_exists(path)

    def write(
        self,
        table: str,
        df: DataFrame,
        mode: str = "overwrite",
        *,
        change_data_feed: bool | None = None,
        options: dict[str, str] | None = None,
    ) -> None:
        path = self.path(table)
        if table.startswith("raw_"):
            writers.write_parquet(df, path, mode)
            return
        writer_options = dict(options or {})
        if mode == "append":
            writer_options.setdefault("mergeSchema", "true")
        writers.write_delta(
            df,
            path,
            mode,
            change_data_feed=self._cdf_layer(table) if change_data_feed is None else change_data_feed,
            options=writer_options or None,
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
            location=storage.uc_location(self.path(table)),
            catalog=self._catalog,
        )

    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None:
        from delta.tables import DeltaTable

        path = str(self.path(table))
        if not self._delta_exists(path):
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
