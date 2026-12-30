"""Pure shipping gold verification calculations."""

from __future__ import annotations

from pyspark.sql import DataFrame


def summarize_gold(
    port_performance: DataFrame,
    voyage_economics: DataFrame,
    container_journeys: DataFrame,
) -> dict[str, int | bool]:
    return {
        "port_performance_rows": port_performance.count(),
        "voyage_economics_rows": voyage_economics.count(),
        "container_journeys_rows": container_journeys.count(),
        "dwell_ok": port_performance.filter("avg_dwell_hrs < 0").count() == 0,
        "on_time_ok": port_performance.filter(
            "on_time_pct < 0 OR on_time_pct > 100"
        ).count()
        == 0,
        "teu_ok": port_performance.filter("total_teu <= 0").count() == 0,
        "journeys_ok": container_journeys.filter(
            "total_dwell_hrs < 0 OR transship_count < 0"
        ).count()
        == 0,
    }
