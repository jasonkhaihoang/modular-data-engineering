"""Native Iceberg adapter for the RtSink interface through Unity Catalog REST."""

from __future__ import annotations

from pyspark.sql import DataFrame

from data_platform.streaming.iceberg import (
    DEFAULT_CATALOG as DEFAULT_ICEBERG_CATALOG,
    create_table_sql,
    full_name as iceberg_full_name,
)
from data_platform.streaming.rt import (
    RtProduct,
    _validate_key_columns,
    assert_streaming_owned,
    retract_delete_sql,
    upsert_merge_sql,
)


class IcebergRtSink:
    """Native Iceberg sink via the UC Iceberg REST catalog (no UniForm, no Delta)."""

    def __init__(
        self,
        *,
        catalog: str = DEFAULT_ICEBERG_CATALOG,
        namespace: str = "gold",
        properties: dict[str, str] | None = None,
    ):
        self.catalog = catalog
        self.namespace = namespace
        self.properties = properties or {}

    def __post_init_props(self) -> None:
        for key in self.properties:
            lowered = key.lower()
            if lowered.startswith("delta.") or "uniform" in lowered:
                raise ValueError(f"native Iceberg RT table cannot carry Delta/UniForm prop {key}")

    def table_name(self, product: RtProduct) -> str:
        assert_streaming_owned(product.name)
        return iceberg_full_name(self.catalog, self.namespace, product.entity)

    def create_sql(self, product: RtProduct, df: DataFrame | None = None) -> str:
        columns = product.schema_columns(df)
        if not columns:
            raise ValueError(f"product {product.name} needs schema columns for native Iceberg")
        sql = create_table_sql(
            self.catalog,
            self.namespace,
            product.entity,
            columns,
            properties=self.properties,
        )
        for key in self.properties:
            lowered = key.lower()
            if lowered.startswith("delta.") or "uniform" in lowered:
                raise ValueError(f"native Iceberg RT table cannot carry Delta/UniForm prop {key}")
        return sql

    def merge(
        self,
        product: RtProduct,
        df: DataFrame,
        *,
        retract: DataFrame | None = None,
    ) -> None:
        assert_streaming_owned(product.name)
        _validate_key_columns(product, retract, "retraction")
        has_rows = df.limit(1).count() > 0
        has_retract = retract is not None and retract.limit(1).count() > 0
        if not has_rows and not has_retract:
            return
        spark = df.sparkSession
        table = self.table_name(product)
        # UC Iceberg REST maps namespaces to UC schemas; ensure it exists for a
        # fresh environment before creating the native Iceberg table.
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {self.catalog}.{self.namespace}")
        spark.sql(self.create_sql(product, df))
        if has_retract:
            retract_view = f"_rt_retract_{product.entity}"
            retract.dropDuplicates(list(product.keys)).createOrReplaceTempView(retract_view)
            try:
                spark.sql(retract_delete_sql(table, retract_view, product.keys))
            finally:
                spark.catalog.dropTempView(retract_view)
        if has_rows:
            source_view = f"_rt_sink_{product.entity}"
            df.dropDuplicates(list(product.keys)).createOrReplaceTempView(source_view)
            try:
                spark.sql(upsert_merge_sql(table, source_view, df.columns, product.keys))
            finally:
                spark.catalog.dropTempView(source_view)
