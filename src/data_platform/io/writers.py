from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame


def write_delta(df: DataFrame, path: str | Path, mode: str = "overwrite") -> None:
    writer = df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.save(str(path))


def write_parquet(df: DataFrame, path: str | Path, mode: str = "overwrite") -> None:
    df.write.parquet(str(path), mode=mode)
