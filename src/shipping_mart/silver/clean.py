from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _dedupe(df: DataFrame, pk: str) -> tuple[DataFrame, DataFrame]:
    dupes = df.groupBy(pk).count().filter("count > 1").select(pk)
    dup_rows = df.join(F.broadcast(dupes), pk, "left_semi").withColumn(
        "reason_code", F.lit("duplicate")
    )
    deduped = df.dropDuplicates([pk])
    return deduped, dup_rows


def clean_vessels(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    nulls = df.filter(F.col("vessel_id").isNull()).withColumn(
        "reason_code", F.lit("null_key")
    )
    non_null = df.filter(F.col("vessel_id").isNotNull())
    bad_teu = non_null.filter((F.col("capacity_teu").isNull()) | (F.col("capacity_teu") <= 0)).withColumn(
        "reason_code", F.lit("bad_teu")
    )
    ok = non_null.filter(F.col("capacity_teu") > 0)
    ok, dupes = _dedupe(ok, "vessel_id")
    quarantine = nulls.unionByName(bad_teu, allowMissingColumns=True).unionByName(
        dupes, allowMissingColumns=True
    )
    return ok, quarantine


def clean_voyages(df: DataFrame, valid_locodes: list[str]) -> tuple[DataFrame, DataFrame]:
    nulls = df.filter(F.col("voyage_id").isNull()).withColumn(
        "reason_code", F.lit("null_key")
    )
    non_null = df.filter(F.col("voyage_id").isNotNull())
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
    nulls = df.filter(F.col("event_id").isNull()).withColumn(
        "reason_code", F.lit("null_key")
    )
    non_null = df.filter(F.col("event_id").isNotNull())
    bad_loc = non_null.filter(~F.col("port").isin(valid_locodes)).withColumn(
        "reason_code", F.lit("invalid_locode")
    )
    ok_loc = non_null.filter(F.col("port").isin(valid_locodes))
    bad_teu = ok_loc.filter((F.col("teu").isNull()) | (F.col("teu") <= 0)).withColumn(
        "reason_code", F.lit("bad_teu")
    )
    ok = ok_loc.filter(F.col("teu") > 0)
    ok, dupes = _dedupe(ok, "event_id")
    quarantine = (
        nulls.unionByName(bad_loc, allowMissingColumns=True)
        .unionByName(bad_teu, allowMissingColumns=True)
        .unionByName(dupes, allowMissingColumns=True)
    )
    return ok, quarantine
