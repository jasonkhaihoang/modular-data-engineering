"""Streaming RT sink interface; concrete adapters live in separate modules."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from data_platform.streaming.rt import RtProduct


class RtSink(Protocol):
    def merge(
        self,
        product: RtProduct,
        df: DataFrame,
        *,
        retract: DataFrame | None = None,
    ) -> None: ...
