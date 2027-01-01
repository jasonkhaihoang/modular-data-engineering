"""Storage interface used by shells; concrete adapters live in separate modules."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


class TableStore(Protocol):
    def read(self, table: str) -> DataFrame: ...
    def write(
        self,
        table: str,
        df: DataFrame,
        mode: str = "overwrite",
        *,
        change_data_feed: bool | None = None,
        options: dict[str, str] | None = None,
    ) -> None: ...
    def merge(self, table: str, df: DataFrame, keys: list[str]) -> None: ...
    def exists(self, table: str) -> bool: ...
    def register(self, table: str) -> None:
        """Publish an existing table to the store's catalog, if it has one.

        Writes no data. Raises when the table does not exist; `raw_*` inputs are
        never published.
        """
        ...
