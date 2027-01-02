"""Landed shipping reference sources: the reader entrypoints pass to `run_batch_ingest`."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from data_platform.io import paths, readers


def read_reference_entity(spark: SparkSession, entity: str) -> DataFrame:
    path = Path(os.environ.get("REFERENCE_ROOT", str(paths.REFERENCE))) / entity
    if not path.exists():
        raise FileNotFoundError(
            f"reference source for {entity!r} not found at {path}; "
            "export/land the reference source or use the demo seed path"
        )
    return readers.read_parquet(spark, path)
