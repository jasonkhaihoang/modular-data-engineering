"""Shared mechanics for domain contract gates; each domain owns its rules."""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


class ContractBreach(Exception):
    """Data does not have the shape or bounds its contract requires."""


def split_by_rules(
    df: DataFrame, rules: Sequence[tuple[str, Column]]
) -> tuple[DataFrame, DataFrame]:
    """Split rows into valid and rejected using ordered ``(reason, is_bad)`` rules.

    A rejected row carries the ``reason_code`` of the first rule it fails. A rule
    that evaluates to null fails the row, so no row is lost or passes unproven.
    """
    reasons = [F.when(F.coalesce(is_bad, F.lit(True)), F.lit(reason)) for reason, is_bad in rules]
    checked = df.withColumn("reason_code", F.coalesce(*reasons))
    valid = checked.filter(F.col("reason_code").isNull()).drop("reason_code")
    return valid, checked.filter(F.col("reason_code").isNotNull())
