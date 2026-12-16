from __future__ import annotations

from datetime import datetime
from typing import Callable

from pyspark.sql import DataFrame

from shipping_mart.contracts.check import SILVER_KEYS, audit_silver
from shipping_mart.io.store import TableStore
from shipping_mart.quarantine import quarantine_frame


def clean_stage(
    store: TableStore,
    name: str,
    clean_fn: Callable[..., tuple[DataFrame, DataFrame]],
    *args,
    now: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    from pyspark.sql import functions as F

    bronze = store.read(f"bronze_{name}")
    clean, rejected = clean_fn(bronze, *args) if args else clean_fn(bronze)
    locodes = list(args[0]) if args else None
    reasons = audit_silver(clean, name, locodes)
    if reasons:
        failed = clean.withColumn("reason_code", F.lit(f"audit_failed:{';'.join(reasons)}"))
        quarantine = quarantine_frame(failed, f"silver_{name}", now=now)
        store.write(f"silver_{name}_quarantine", quarantine, mode="append")
        return clean, quarantine
    quarantine = quarantine_frame(rejected, f"silver_{name}", now=now)
    store.merge(f"silver_{name}", clean, SILVER_KEYS[name])
    store.write(f"silver_{name}_quarantine", quarantine, mode="append")
    return clean, quarantine
