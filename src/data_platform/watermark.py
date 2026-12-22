"""Watermark ingestion for non-CDC reference sources (e.g. CPPI CSV with updated_at).

A batch shell appends only rows whose ``updated_at`` is newer than the persisted
watermark to bronze (append-only), advances the watermark, and keeps reruns
idempotent. Late-arriving rows (older ``updated_at`` than the watermark) are
only appended when their natural key is not in bronze yet, so nothing is
silently lost and reruns append nothing. Rows with a missing/invalid
``updated_at`` or a null natural key are quarantined with a reason code.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from data_platform.quarantine import quarantine_frame

WATERMARK_COLUMN = "updated_at"
CONTROL_PREFIX = "control_watermark_"
INGEST_TS = "_ingest_ts"
SOURCE_FILE = "_source_file"
BAD_WATERMARK = "bad_watermark"
NULL_KEY = "null_key"


def watermark_table(name: str) -> str:
    return f"{CONTROL_PREFIX}{name}"


def _add_reason(df: DataFrame, reason: str) -> DataFrame:
    return df.withColumn("reason_code", F.lit(reason))


def ingest_watermark(
    store,
    name: str,
    read_fn: Callable[[], DataFrame],
    contract: str,
    gate: Callable[[DataFrame, str], tuple[DataFrame, DataFrame]],
    *,
    key_columns: tuple[str, ...] | list[str],
    watermark_column: str = WATERMARK_COLUMN,
    now: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Ingest only rows newer than the persisted ``updated_at`` watermark.

    Returns ``(bronze_rows_appended, quarantine_rows)``.
    """
    stamp = now or datetime.now(timezone.utc)
    keys = list(key_columns)
    raw = read_fn()
    valid, rejected = gate(raw, contract)

    parsed = valid.withColumn("_wm_ts", F.try_to_timestamp(F.col(watermark_column)))
    bad_watermark = parsed.filter(F.col("_wm_ts").isNull()).drop("_wm_ts")
    with_wm = parsed.filter(F.col("_wm_ts").isNotNull())

    key_null_cond = F.lit(False)
    for key in keys:
        key_null_cond = key_null_cond | F.col(key).isNull()
    null_keys = with_wm.filter(key_null_cond).drop("_wm_ts")
    good = with_wm.filter(~key_null_cond)

    control = watermark_table(name)
    previous = None
    if store.exists(control):
        rows = (
            store.read(control)
            .filter(F.col("source") == name)
            .select("watermark")
            .collect()
        )
        if rows:
            previous = rows[0]["watermark"]

    if previous is None:
        pending = good
    else:
        newer = good.filter(F.col("_wm_ts") > F.lit(previous))
        candidates = good.filter(F.col("_wm_ts") <= F.lit(previous))
        bronze = f"bronze_{name}"
        if store.exists(bronze):
            existing = store.read(bronze).select(*keys).distinct()
            late = candidates.join(existing, on=keys, how="left_anti")
        else:
            late = candidates
        pending = newer.unionByName(late)

    if not pending.isEmpty():
        max_wm = pending.agg(F.max("_wm_ts").alias("wm")).collect()[0]["wm"]
    else:
        max_wm = None
    pending = pending.drop("_wm_ts")

    bronze_rows = pending.withColumn(INGEST_TS, F.lit(stamp)).withColumn(
        SOURCE_FILE, F.lit(name)
    )
    reject_frames = []
    if rejected is not None:
        if "reason_code" not in rejected.columns:
            rejected = _add_reason(rejected, "rejected")
        reject_frames.append(quarantine_frame(rejected, name, now=stamp))
    if not bad_watermark.isEmpty():
        reject_frames.append(
            quarantine_frame(_add_reason(bad_watermark, BAD_WATERMARK), name, now=stamp)
        )
    if not null_keys.isEmpty():
        reject_frames.append(
            quarantine_frame(_add_reason(null_keys, NULL_KEY), name, now=stamp)
        )
    quarantine = None
    for frame in reject_frames:
        quarantine = frame if quarantine is None else quarantine.unionByName(
            frame, allowMissingColumns=True
        )
    if quarantine is None:
        quarantine = bronze_rows.limit(0).withColumn(
            "reason_code", F.lit("rejected")
        )
        quarantine = quarantine_frame(quarantine, name, now=stamp)

    bronze_rows = bronze_rows.localCheckpoint(eager=True)
    quarantine = quarantine.cache()
    if not bronze_rows.isEmpty():
        store.write(f"bronze_{name}", bronze_rows, mode="append")
    if not quarantine.isEmpty():
        store.write(f"bronze_{name}_quarantine", quarantine, mode="append")

    new_watermark = previous
    if max_wm is not None and (previous is None or max_wm > previous):
        new_watermark = max_wm
    if new_watermark is not None and new_watermark != previous:
        spark = bronze_rows.sparkSession
        state = spark.createDataFrame(
            [(name, new_watermark, stamp)],
            "source string, watermark timestamp, updated_at timestamp",
        )
        store.merge(control, state, ["source"])
    return bronze_rows, quarantine
