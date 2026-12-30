"""Near-real-time products: Delta CDF micro-batch → SQL in foreachBatch → natural-key MERGE.

Streaming owns only `*_rt` tables (single-writer rule): standard silver/gold stay
batch dbt. RT gold products are native Iceberg tables written through the UC
Iceberg REST catalog (see `data_platform.streaming.iceberg`); RT test fixtures
use temp Delta sinks with identical natural-key MERGE semantics.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from data_platform.io import writers
from data_platform.io.layout import AddressLayout
from data_platform.streaming.iceberg import (
    DEFAULT_CATALOG as DEFAULT_ICEBERG_CATALOG,
    create_table_sql,
    full_name as iceberg_full_name,
)

DEFAULT_TRIGGER_MINUTES = 30
MIN_TRIGGER_MINUTES = 1
MAX_TRIGGER_MINUTES = 50
RT_SUFFIX = "_rt"
STREAMING_LAYERS = ("silver", "gold")
CHANGES_VIEW = "rt_changes"


def validate_trigger_minutes(minutes: int) -> int:
    if not isinstance(minutes, int) or isinstance(minutes, bool):
        raise ValueError(f"trigger minutes must be an integer, got {minutes!r}")
    if minutes < MIN_TRIGGER_MINUTES or minutes > MAX_TRIGGER_MINUTES:
        raise ValueError(
            f"trigger minutes {minutes} outside [{MIN_TRIGGER_MINUTES}, {MAX_TRIGGER_MINUTES}]"
        )
    return minutes


@dataclass(frozen=True)
class RtProduct:
    """A streaming-owned near-real-time product fed by one Delta CDF upstream."""

    name: str
    domain: str
    layer: str
    entity: str
    upstream: str
    keys: tuple[str, ...]
    sql: str
    retract_sql: str = ""
    snapshots: tuple[str, ...] = ()
    trigger_minutes: int = DEFAULT_TRIGGER_MINUTES
    sink_format: str = "iceberg"
    schema: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if self.layer not in STREAMING_LAYERS:
            raise ValueError(f"streaming product layer must be silver|gold, got {self.layer}")
        if not self.entity.endswith(RT_SUFFIX):
            raise ValueError(f"streaming product must end with {RT_SUFFIX}: {self.entity}")
        if self.name != f"{self.layer}_{self.entity}":
            raise ValueError(
                f"product name {self.name} must equal {self.layer}_{self.entity}"
            )
        if not self.keys:
            raise ValueError(f"product {self.name} needs natural keys")
        validate_trigger_minutes(self.trigger_minutes)

    @property
    def trigger_spec(self) -> str:
        return f"{self.trigger_minutes} minutes"

    def with_trigger(self, minutes: int) -> "RtProduct":
        return replace(self, trigger_minutes=validate_trigger_minutes(minutes))

    def schema_columns(self, df: DataFrame | None = None) -> tuple[tuple[str, str], ...]:
        if self.schema:
            return self.schema
        if df is not None:
            return tuple((field.name, field.dataType.simpleString()) for field in df.schema.fields)
        return ()


def assert_streaming_owned(table: str) -> str:
    """Single-writer guard: streaming may only write `*_rt` tables."""
    if not table.endswith(RT_SUFFIX):
        raise ValueError(
            f"streaming cannot write {table!r}: only {STREAMING_LAYERS} *_rt tables are streaming-owned"
        )
    return table


def _key_condition(keys: Sequence[str], left: str = "t", right: str = "s") -> str:
    return " AND ".join(f"{left}.{key} = {right}.{key}" for key in keys)


def _validate_key_columns(product: RtProduct, frame: DataFrame | None, role: str) -> None:
    if frame is None:
        return
    missing = [key for key in product.keys if key not in frame.columns]
    if missing:
        raise ValueError(
            f"{role} frame for {product.name} missing natural key columns {missing}"
        )


def upsert_merge_sql(
    table: str, source: str, columns: Sequence[str], keys: Sequence[str]
) -> str:
    """Natural-key MERGE (update matched, insert unmatched) for a native Iceberg sink."""
    condition = _key_condition(keys)
    assignments = ", ".join(f"t.{column} = s.{column}" for column in columns)
    insert_columns = ", ".join(columns)
    insert_values = ", ".join(f"s.{column}" for column in columns)
    return (
        f"MERGE INTO {table} t USING {source} s ON {condition} "
        f"WHEN MATCHED THEN UPDATE SET {assignments} "
        f"WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})"
    )


def retract_delete_sql(table: str, source: str, keys: Sequence[str]) -> str:
    """Natural-key MERGE delete for rows leaving a filtered RT product."""
    condition = _key_condition(keys)
    return f"MERGE INTO {table} t USING {source} s ON {condition} WHEN MATCHED THEN DELETE"


class RtSink(Protocol):
    def merge(
        self,
        product: RtProduct,
        df: DataFrame,
        *,
        retract: DataFrame | None = None,
    ) -> None: ...


class DeltaRtSink:
    """Temp Delta sink for behavior/streaming tests (same MERGE semantics, no Iceberg)."""

    def __init__(self, lake_root: str | Path):
        self.lake_root = Path(lake_root)

    def path(self, product: RtProduct) -> Path:
        assert_streaming_owned(product.name)
        return self.lake_root / product.domain / product.layer / product.entity

    def merge(
        self,
        product: RtProduct,
        df: DataFrame,
        *,
        retract: DataFrame | None = None,
    ) -> None:
        from delta.tables import DeltaTable

        assert_streaming_owned(product.name)
        _validate_key_columns(product, retract, "retraction")
        has_rows = df.limit(1).count() > 0
        has_retract = retract is not None and retract.limit(1).count() > 0
        if not has_rows and not has_retract:
            return
        path = self.path(product)
        if not (path / "_delta_log").exists():
            if not has_rows:
                return
            writers.write_delta(df, path, mode="overwrite")
            return
        condition = _key_condition(product.keys)
        if has_retract:
            target = DeltaTable.forPath(df.sparkSession, str(path))
            (
                target.alias("t")
                .merge(
                    retract.dropDuplicates(list(product.keys)).alias("s"), condition
                )
                .whenMatchedDelete()
                .execute()
            )
        if has_rows:
            target = DeltaTable.forPath(df.sparkSession, str(path))
            (
                target.alias("t")
                .merge(
                    df.dropDuplicates(list(product.keys)).alias("s"), condition
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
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


def apply_rt_micro_batch(
    spark: SparkSession,
    product: RtProduct,
    changes_df: DataFrame,
    snapshots: dict[str, DataFrame],
    sink: RtSink,
) -> DataFrame:
    """foreachBatch body: register CDF window + snapshots, run product SQL, MERGE sink.

    Products may also define `retract_sql`: SQL over the same registered views
    selecting the natural keys of changed rows that no longer qualify for the
    product filter. Those keys are deleted from the sink before the upsert
    MERGE, so a row leaving the filter is retracted rather than left stale.
    """
    assert_streaming_owned(product.name)
    changes_df.createOrReplaceTempView(CHANGES_VIEW)
    for logical, frame in snapshots.items():
        frame.createOrReplaceTempView(logical)
    try:
        result = spark.sql(product.sql)
        retract = spark.sql(product.retract_sql) if product.retract_sql else None
        sink.merge(product, result, retract=retract)
        return result
    finally:
        spark.catalog.dropTempView(CHANGES_VIEW)
        for logical in snapshots:
            spark.catalog.dropTempView(logical)


def cdf_window(
    spark: SparkSession,
    path: str | Path,
    *,
    starting_version: int,
    ending_version: int | None = None,
) -> DataFrame:
    """Read a fixed Delta CDF version window (used for fixtures and backfills)."""
    reader = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", starting_version)
    )
    if ending_version is not None:
        reader = reader.option("endingVersion", ending_version)
    return reader.load(str(path))


def _catalog_table(logical: str, catalog: str) -> str:
    layer, _, entity = logical.partition("_")
    if layer not in ("bronze", "silver", "gold") or not entity:
        raise ValueError(f"unknown streaming upstream logical table: {logical!r}")
    return f"{catalog}.{layer}.{entity}"


def stream_rt(
    spark: SparkSession,
    product: RtProduct,
    *,
    store,
    sink: RtSink,
    checkpoint_dir: str | Path,
    available_now: bool = False,
    starting_version: int | None = None,
    trigger_minutes: int | None = None,
    source_catalog: str | None = None,
    layout: AddressLayout | None = None,
):
    """Run the Delta CDF → RT micro-batch streaming query for one product."""
    assert_streaming_owned(product.name)
    if trigger_minutes is not None:
        product = product.with_trigger(trigger_minutes)

    def table_path(logical: str) -> Path:
        if hasattr(store, "path"):
            return store.path(logical)
        if layout is None:
            raise ValueError("stream_rt needs store.path or an explicit AddressLayout")
        return layout.table_path(logical)

    def read_source(reader):
        if source_catalog:
            return reader.table(_catalog_table(product.upstream, source_catalog))
        return reader.load(str(table_path(product.upstream)))

    reader = spark.readStream.format("delta").option("readChangeFeed", "true")
    offsets = Path(checkpoint_dir) / "offsets"
    has_checkpoint = offsets.exists() and any(offsets.iterdir())
    if starting_version is None and not has_checkpoint:
        starting_version = 0
    if starting_version is not None:
        reader = reader.option("startingVersion", str(starting_version))
    stream = read_source(reader)

    def batch(changes_df: DataFrame, batch_id: int) -> None:
        session = changes_df.sparkSession
        if source_catalog:
            snapshots = {
                logical: session.read.format("delta").table(
                    _catalog_table(logical, source_catalog)
                )
                for logical in product.snapshots
            }
        else:
            snapshots = {
                logical: session.read.format("delta").load(str(table_path(logical)))
                for logical in product.snapshots
            }
        apply_rt_micro_batch(session, product, changes_df, snapshots, sink)

    writer = (
        stream.writeStream.foreachBatch(batch)
        .option("checkpointLocation", str(checkpoint_dir))
        .queryName(f"{product.domain}.{product.name}")
    )
    if available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=product.trigger_spec).start()
