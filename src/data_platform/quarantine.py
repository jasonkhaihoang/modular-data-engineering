from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

REJECT_COLUMNS = ["reason_code", "rejected_at", "source_table"]


def quarantine_frame(
    rejected: DataFrame, source_table: str, now: datetime | None = None
) -> DataFrame:
    """Add the reject columns; rows without a `reason_code` get `rejected`."""
    missing = [c for c in REJECT_COLUMNS if c not in rejected.columns]
    out = rejected
    if "reason_code" in missing:
        out = out.withColumn("reason_code", F.lit("rejected"))
    out = out.withColumn("rejected_at", F.lit(now or datetime.now(timezone.utc))).withColumn(
        "source_table", F.lit(source_table)
    )
    return out
