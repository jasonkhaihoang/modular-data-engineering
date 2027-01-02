"""Composed pipeline harness: generate → bronze → dbt silver → dbt gold on a temp Delta lake."""

from __future__ import annotations

from datetime import datetime
from importlib import import_module
from pathlib import Path

from pyspark.sql import DataFrame

from data_platform import batch
from data_platform.domain_binding import load_binding
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout

EXTRA_TABLES = {
    "shipping": ("bronze_vessels", "silver_vessels"),
    "finance": ("bronze_applicants", "silver_applicants"),
}


def run_synthetic(
    spark,
    domain: str,
    *,
    lake_root: Path,
    seed: int = 7,
    scale: str = "tiny",
    now: datetime | None = None,
) -> dict[str, DataFrame]:
    """Run one domain end to end on `lake_root`; return its stage frames by logical name."""
    binding = load_binding(domain)
    layout = AddressLayout(domain, lake_root)
    store = DeltaStore(spark, layout)
    import_module(f"{domain}.pipeline").run_demo(spark, store, seed, scale, now=now)
    batch.run_dbt(
        "run", select="tag:silver tag:gold", lake_root=lake_root, project=binding.dbt_project
    )
    out: dict[str, DataFrame] = {}
    for table in (*EXTRA_TABLES[domain], *binding.gold_tables):
        out[table] = store.read(table).cache()
        out[table].count()
    return out
