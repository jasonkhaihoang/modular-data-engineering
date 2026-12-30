"""Pure finance gold verification calculations."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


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
            F.sum(F.when(F.col("discrepancy_code") != "NONE", 1).otherwise(0)).alias(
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
    invalid_fields = discrepancies.filter(
        "presentation_id IS NULL OR presented_date IS NULL "
        "OR doc_type NOT IN ('INVOICE', 'BILL_OF_LADING', 'INSURANCE', 'PACKING_LIST') "
        "OR discrepancy_code NOT IN "
        "('NONE', 'LATE_PRESENTATION', 'AMOUNT_MISMATCH', 'MISSING_DOCUMENT') "
        "OR (discrepancy_code = 'NONE' AND discrepancy_reason IS NOT NULL) "
        "OR (discrepancy_code <> 'NONE' AND discrepancy_reason IS NULL)"
    ).count()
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
