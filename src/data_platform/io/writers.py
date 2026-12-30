from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame

from data_platform.io.storage import is_remote_path


def _cdf_enabled(path: Path) -> bool:
    latest: dict = {}
    for log_file in sorted((path / "_delta_log").glob("*.json")):
        for line in log_file.read_text().splitlines():
            if not line.strip():
                continue
            action = json.loads(line)
            if "metaData" in action:
                latest = action["metaData"]
    config = latest.get("configuration", {})
    return str(config.get("delta.enableChangeDataFeed", "")).lower() == "true"


def _enable_cdf(df: DataFrame, path: Path) -> None:
    """Enable Delta CDF on an existing table before the next commit.

    Delta's writer option sets the table property at creation only; appending to
    a table created before CDF was enabled needs an explicit ALTER first so the
    new commit records change data.
    """
    if _cdf_enabled(path):
        return
    spark = df.sparkSession
    resolved = str(path.resolve())
    spark.sql(
        f"ALTER TABLE delta.`{resolved}` "
        "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )


def write_delta(
    df: DataFrame,
    path: str | Path,
    mode: str = "overwrite",
    change_data_feed: bool = False,
    options: dict[str, str] | None = None,
) -> None:
    if is_remote_path(path):
        if change_data_feed:
            from delta.tables import DeltaTable

            if DeltaTable.isDeltaTable(df.sparkSession, str(path)):
                df.sparkSession.sql(
                    f"ALTER TABLE delta.`{path}` "
                    "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
                )
    else:
        path = Path(path)
        if change_data_feed and (path / "_delta_log").exists():
            _enable_cdf(df, path)
    writer = df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    if change_data_feed:
        writer = writer.option("delta.enableChangeDataFeed", "true")
    for key, value in (options or {}).items():
        writer = writer.option(key, str(value))
    writer.save(str(path))


def write_parquet(df: DataFrame, path: str | Path, mode: str = "overwrite") -> None:
    df.write.parquet(str(path), mode=mode)
