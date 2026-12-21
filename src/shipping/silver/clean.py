from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def _dedupe(df: DataFrame, pk: str) -> tuple[DataFrame, DataFrame]:
    w = Window.partitionBy(pk).orderBy(F.lit(1))
    ranked = df.withColumn("_rn", F.row_number().over(w))
    dupes = ranked.filter("_rn > 1").drop("_rn").withColumn(
        "reason_code", F.lit("duplicate")
    )
    deduped = ranked.filter("_rn = 1").drop("_rn")
    return deduped, dupes


def _positive(df: DataFrame, col: str) -> DataFrame:
    return df.filter(F.col(col).isNotNull() & (F.col(col) > 0))


def _bad_number(df: DataFrame, col: str, reason: str) -> DataFrame:
    return df.filter(F.col(col).isNull() | (F.col(col) <= 0)).withColumn(
        "reason_code", F.lit(reason)
    )


def clean_vessels(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    nulls = df.filter(F.col("vessel_id").isNull()).withColumn(
        "reason_code", F.lit("null_key")
    )
    non_null = df.filter(F.col("vessel_id").isNotNull())
    bad_teu = _bad_number(non_null, "capacity_teu", "bad_teu")
    ok = _positive(non_null, "capacity_teu")
    ok, dupes = _dedupe(ok, "vessel_id")
    quarantine = nulls.unionByName(bad_teu, allowMissingColumns=True).unionByName(
        dupes, allowMissingColumns=True
    )
    return ok, quarantine


def clean_voyages(df: DataFrame, valid_locodes: list[str]) -> tuple[DataFrame, DataFrame]:
    nulls = df.filter(
        F.col("voyage_id").isNull() | F.col("vessel_id").isNull()
    ).withColumn("reason_code", F.lit("null_key"))
    non_null = df.filter(
        F.col("voyage_id").isNotNull() & F.col("vessel_id").isNotNull()
    )
    bad_loc = non_null.filter(
        (~F.col("origin").isin(valid_locodes)) | (~F.col("dest").isin(valid_locodes))
    ).withColumn("reason_code", F.lit("invalid_locode"))
    ok_loc = non_null.filter(
        F.col("origin").isin(valid_locodes) & F.col("dest").isin(valid_locodes)
    )
    bad_time = ok_loc.filter(F.col("arr_actual") < F.col("dep_actual")).withColumn(
        "reason_code", F.lit("arr_before_dep")
    )
    ok = ok_loc.filter(F.col("arr_actual") >= F.col("dep_actual"))
    ok, dupes = _dedupe(ok, "voyage_id")
    quarantine = (
        nulls.unionByName(bad_loc, allowMissingColumns=True)
        .unionByName(bad_time, allowMissingColumns=True)
        .unionByName(dupes, allowMissingColumns=True)
    )
    return ok, quarantine


def clean_events(df: DataFrame, valid_locodes: list[str]) -> tuple[DataFrame, DataFrame]:
    nulls = df.filter(
        F.col("event_id").isNull() | F.col("voyage_id").isNull()
    ).withColumn("reason_code", F.lit("null_key"))
    non_null = df.filter(
        F.col("event_id").isNotNull() & F.col("voyage_id").isNotNull()
    )
    bad_ts = non_null.filter(F.try_to_timestamp("event_time").isNull()).withColumn(
        "reason_code", F.lit("bad_timestamp")
    )
    ok_ts = non_null.filter(F.try_to_timestamp("event_time").isNotNull())
    bad_loc = ok_ts.filter(~F.col("port").isin(valid_locodes)).withColumn(
        "reason_code", F.lit("invalid_locode")
    )
    ok_loc = ok_ts.filter(F.col("port").isin(valid_locodes))
    bad_teu = _bad_number(ok_loc, "teu", "bad_teu")
    ok = _positive(ok_loc, "teu")
    ok, dupes = _dedupe(ok, "event_id")
    quarantine = (
        nulls.unionByName(bad_ts, allowMissingColumns=True)
        .unionByName(bad_loc, allowMissingColumns=True)
        .unionByName(bad_teu, allowMissingColumns=True)
        .unionByName(dupes, allowMissingColumns=True)
    )
    return ok, quarantine
