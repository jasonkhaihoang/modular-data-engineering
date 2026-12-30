"""Temp Delta adapter for the RtSink interface (behavior/streaming tests)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame

from data_platform.io import writers
from data_platform.io.layout import AddressLayout
from data_platform.streaming.rt import (
    RtProduct,
    _key_condition,
    _validate_key_columns,
    assert_streaming_owned,
)


class DeltaRtSink:
    """Temp Delta sink with the same natural-key MERGE semantics as the Iceberg sink."""

    def __init__(self, lake_root: str | Path):
        self.lake_root = Path(lake_root)

    def path(self, product: RtProduct) -> Path:
        assert_streaming_owned(product.name)
        return AddressLayout(product.domain, self.lake_root).layer_path(
            product.layer, product.entity
        )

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
