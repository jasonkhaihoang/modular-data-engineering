from __future__ import annotations

from datetime import datetime
from typing import Callable

from pyspark.sql import DataFrame

from shipping_mart.io.store import TableStore
from shipping_mart.quarantine import quarantine_frame


def clean_stage(
    store: TableStore,
    name: str,
    clean_fn: Callable[..., tuple[DataFrame, DataFrame]],
    *args,
    now: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    bronze = store.read(f"bronze_{name}")
    clean, rejected = clean_fn(bronze, *args) if args else clean_fn(bronze)
    quarantine = quarantine_frame(rejected, f"silver_{name}", now=now)
    store.write(f"silver_{name}", clean)
    store.write(f"silver_{name}_quarantine", quarantine)
    return clean, quarantine
