from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shipping_mart.contracts.check import enforce_source
from shipping_mart.io.store import TableStore
from shipping_mart.quarantine import quarantine_frame

SOURCE_FILE = "_source_file"
INGEST_TS = "_ingest_ts"


def _stamp(df: DataFrame, source: str) -> DataFrame:
    return df.withColumn(INGEST_TS, F.lit(datetime.now(timezone.utc))).withColumn(
        SOURCE_FILE, F.lit(source)
    )


def ingest(
    store: TableStore,
    name: str,
    pk: str,
    read_fn: Callable[[], DataFrame],
    contract: str,
) -> tuple[DataFrame, DataFrame]:
    raw = read_fn()
    valid, rejected = enforce_source(raw, contract)
    bronze = _stamp(valid, name)
    quarantine = quarantine_frame(rejected, name)
    store.write(f"bronze_{name}", bronze)
    store.write(f"bronze_{name}_quarantine", quarantine)
    return bronze, quarantine
