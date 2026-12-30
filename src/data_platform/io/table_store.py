"""Storage interface used by shells; concrete adapters live in separate modules."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


class TableStore(Protocol):
    def read(self, table: str) -> DataFrame: ...
    def write(self, table: str, df: DataFrame, mode: str = "overwrite") -> None: ...
    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None: ...
    def exists(self, table: str) -> bool: ...
