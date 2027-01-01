"""Watermark ingestion for non-CDC reference sources (e.g. CPPI CSV with updated_at).

A batch shell appends only rows whose ``updated_at`` is newer than the persisted
watermark to bronze (append-only), then advances the watermark. Late-arriving
rows (not newer than the watermark) are only appended when their natural key is
not in bronze yet. Rows with a missing/invalid ``updated_at`` or a null natural
key are quarantined with a reason code.

Bronze, quarantine and the watermark are three separate commits. Each append
therefore skips rows an earlier run already wrote, so a rerun, including one
after a crash between commits, loses nothing and writes nothing twice.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from functools import reduce
from operator import and_, or_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from data_platform.quarantine import quarantine_frame

WATERMARK_COLUMN = "updated_at"
CONTROL_PREFIX = "control_watermark_"
INGEST_TS = "_ingest_ts"
SOURCE_FILE = "_source_file"
REJECTED_AT = "rejected_at"
_WM_TS = "_wm_ts"
BAD_WATERMARK = "bad_watermark"
NULL_KEY = "null_key"


def watermark_table(name: str) -> str:
    return f"{CONTROL_PREFIX}{name}"


def split_by_watermark(
    valid: DataFrame, keys: Sequence[str], watermark_column: str = WATERMARK_COLUMN
) -> tuple[DataFrame, DataFrame]:
    """Split into loadable rows (with a parsed ``_wm_ts``) and reason-coded rejects."""
    parsed = valid.withColumn(_WM_TS, F.try_to_timestamp(F.col(watermark_column)))
    null_key = reduce(or_, (F.col(key).isNull() for key in keys))
    reason = F.when(F.col(_WM_TS).isNull(), BAD_WATERMARK).when(null_key, NULL_KEY)
    tagged = parsed.withColumn("reason_code", reason)
    good = tagged.filter(F.col("reason_code").isNull()).drop("reason_code")
    return good, tagged.filter(F.col("reason_code").isNotNull()).drop(_WM_TS)


def select_pending(
    good: DataFrame,
    bronze: DataFrame | None,
    previous: datetime | None,
    keys: Sequence[str],
    watermark_column: str = WATERMARK_COLUMN,
) -> DataFrame:
    """Rows of ``good`` to append, given what bronze already holds.

    A newer row is skipped if bronze has the same key and ``updated_at``: a run
    that crashed before advancing the watermark already wrote it. A late row is
    skipped if bronze has its key at all.
    """
    if bronze is None:
        return good
    keys = list(keys)
    loaded = bronze.select(*keys, F.try_to_timestamp(F.col(watermark_column)).alias(_WM_TS))
    is_newer = F.lit(True) if previous is None else F.col(_WM_TS) > F.lit(previous)
    newer = good.filter(is_newer).join(loaded.distinct(), on=[*keys, _WM_TS], how="left_anti")
    late = good.filter(~is_newer).join(
        loaded.select(*keys).distinct(), on=keys, how="left_anti"
    )
    return newer.unionByName(late)


def select_new_rejects(rejects: DataFrame, quarantine: DataFrame | None) -> DataFrame:
    """Rejects not recorded yet; the same row with the same reason is recorded once."""
    if quarantine is None:
        return rejects
    compared = [column for column in rejects.columns if column != REJECTED_AT]
    recorded = quarantine.select(
        *(
            (F.col(column) if column in quarantine.columns else F.lit(None)).alias(f"_q_{column}")
            for column in compared
        )
    )
    same = reduce(
        and_, (F.col(column).eqNullSafe(F.col(f"_q_{column}")) for column in compared)
    )
    return rejects.join(recorded, on=same, how="left_anti")


def _read_if_exists(store, table: str) -> DataFrame | None:
    return store.read(table) if store.exists(table) else None


def _read_watermark(store, name: str) -> datetime | None:
    control = _read_if_exists(store, watermark_table(name))
    if control is None:
        return None
    rows = control.filter(F.col("source") == name).select("watermark").collect()
    return rows[0]["watermark"] if rows else None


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

    Returns ``(bronze_rows_appended, quarantine_rows_appended)``.
    """
    stamp = now or datetime.now(timezone.utc)
    bronze_table, quarantine_table = f"bronze_{name}", f"bronze_{name}_quarantine"
    valid, rejected = gate(read_fn(), contract)
    good, rejects = split_by_watermark(valid, key_columns, watermark_column)
    if rejected is not None:
        if "reason_code" not in rejected.columns:
            rejected = rejected.withColumn("reason_code", F.lit("rejected"))
        rejects = rejected.unionByName(rejects, allowMissingColumns=True)

    previous = _read_watermark(store, name)
    pending = select_pending(
        good, _read_if_exists(store, bronze_table), previous, key_columns, watermark_column
    )
    new_rejects = select_new_rejects(
        quarantine_frame(rejects, name, now=stamp), _read_if_exists(store, quarantine_table)
    )

    # Both selections read the tables appended to below, so fix their results first.
    bronze_rows = (
        pending.drop(_WM_TS)
        .withColumn(INGEST_TS, F.lit(stamp))
        .withColumn(SOURCE_FILE, F.lit(name))
        .localCheckpoint(eager=True)
    )
    quarantine = new_rejects.localCheckpoint(eager=True)
    # From every good row, not only pending ones: after a crash nothing may be pending.
    latest = good.agg(F.max(_WM_TS).alias("wm")).collect()[0]["wm"]

    if not bronze_rows.isEmpty():
        store.write(bronze_table, bronze_rows, mode="append")
    if not quarantine.isEmpty():
        store.write(quarantine_table, quarantine, mode="append")
    if latest is not None and (previous is None or latest > previous):
        state = bronze_rows.sparkSession.createDataFrame(
            [(name, latest, stamp)],
            "source string, watermark timestamp, updated_at timestamp",
        )
        store.merge(watermark_table(name), state, ["source"])
    return bronze_rows, quarantine
