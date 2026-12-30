from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shipping.contracts.check import enforce_source
from data_platform.io.table_store import TableStore
from data_platform.quarantine import quarantine_frame

SOURCE_FILE = "_source_file"
INGEST_TS = "_ingest_ts"


def ingest(
    store: TableStore,
    name: str,
    read_fn: Callable[[], DataFrame],
    contract: str,
    now: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    raw = read_fn()
    valid, rejected = enforce_source(raw, contract)
    stamp = now or datetime.now(timezone.utc)
    bronze = valid.withColumn(INGEST_TS, F.lit(stamp)).withColumn(SOURCE_FILE, F.lit(name))
    quarantine = quarantine_frame(rejected, name, now=stamp)
    store.write(f"bronze_{name}", bronze, mode="append")
    store.write(f"bronze_{name}_quarantine", quarantine, mode="append")
    return bronze, quarantine
