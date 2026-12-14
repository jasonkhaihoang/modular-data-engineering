from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame


def write_delta(df: DataFrame, path: str | Path, mode: str = "overwrite") -> None:
    df.write.format("delta").mode(mode).save(str(path))


def write_parquet(df: DataFrame, path: str | Path, mode: str = "overwrite") -> None:
    df.write.parquet(str(path), mode=mode)
