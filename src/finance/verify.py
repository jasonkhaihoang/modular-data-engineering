"""Pure finance gold verification calculations."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from finance import rules


def _valid_discrepancy_fields() -> Column:
    code = F.col("discrepancy_code")
    valid = (
        F.col("presentation_id").isNotNull()
        & F.col("presented_date").isNotNull()
        & F.col("doc_type").isin(*rules.DOC_TYPES)
        & code.isin(*rules.DISCREPANCY_CODES)
        & ((code == rules.NO_DISCREPANCY_CODE) == F.col("discrepancy_reason").isNull())
    )
    # A null type or code makes `valid` null, which a filter would skip over.
    return F.coalesce(valid, F.lit(False))


def summarize_gold(
    exposure: DataFrame,
    portfolio_summary: DataFrame,
    discrepancies: DataFrame,
) -> dict[str, int | bool]:
    cohorts = (
        discrepancies.withColumn("month", F.date_trunc("month", F.col("presented_date")))
        .groupBy("month", "doc_type")
        .agg(
            F.count("*").alias("presentation_count"),
            F.sum(F.when(F.col("discrepancy_code") != rules.NO_DISCREPANCY_CODE, 1).otherwise(0)).alias(
                "discrepancy_count"
            ),
        )
    )
    invalid_cohorts = cohorts.filter(
        "presentation_count <= 0 OR discrepancy_count < 0 "
        "OR discrepancy_count > presentation_count"
    ).count()
    out_of_bounds_rates = cohorts.filter(
        "100.0 * discrepancy_count / presentation_count < 0 "
        "OR 100.0 * discrepancy_count / presentation_count > 100"
    ).count()
    invalid_fields = discrepancies.filter(~_valid_discrepancy_fields()).count()
    return {
        "lc_exposure_rows": exposure.count(),
        "portfolio_summary_rows": portfolio_summary.count(),
        "document_discrepancies_and_causes_rows": discrepancies.count(),
        "amounts_ok": exposure.filter("total_issued < 0 OR total_drawn < 0").count() == 0
        and portfolio_summary.filter("issued_amount < 0 OR drawn_amount < 0").count() == 0,
        "utilization_ok": exposure.filter(
            "utilization_pct < 0 OR utilization_pct > 100"
        ).count()
        == 0
        and portfolio_summary.filter(
            "utilization_pct < 0 OR utilization_pct > 100"
        ).count()
        == 0,
        "discrepancy_fields_ok": invalid_fields == 0,
        "discrepancy_rate_ok": invalid_cohorts == 0 and out_of_bounds_rates == 0,
    }
