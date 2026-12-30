from __future__ import annotations

import argparse
import os
import shutil
import tempfile
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from data_platform import batch
from data_platform.io import paths, uc
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.spark import get_spark
from data_platform.io.table_store import TableStore
from finance.bronze.ingest import ingest
from finance.cdc import CDC_ENTITIES as _CDC_ENTITIES
from finance.contracts.check import assert_product
from finance.generate import APPLICANT_COLUMNS, LC_COLUMNS, PRESENTATION_COLUMNS
from finance.generate.generator import generate_all
from finance.streaming import RT_TABLES

CDC_ENTITIES = list(_CDC_ENTITIES)
BATCH_ENTITIES: list[str] = []
ENTITIES = CDC_ENTITIES
SILVER_TABLES = [
    "silver_applicants",
    "silver_letters_of_credit",
    "silver_presentations",
    "silver_applicants_quarantine",
    "silver_letters_of_credit_quarantine",
    "silver_presentations_quarantine",
    "silver_applicants_history",
]
GOLD_TABLES = [
    "gold_lc_exposure",
    "gold_portfolio_summary",
    "gold_document_discrepancies_and_causes",
]
STREAMING_RT_TABLES = list(RT_TABLES)
GOLD_ENTITIES = (
    "lc_exposure",
    "portfolio_summary",
    "document_discrepancies_and_causes",
)
ENTITY_CONTRACTS = {entity: "source_trade_finance" for entity in ENTITIES}
COLUMNS = {
    "applicants": APPLICANT_COLUMNS,
    "letters_of_credit": LC_COLUMNS,
    "presentations": PRESENTATION_COLUMNS,
}


def seed_store(spark, store: TableStore, seed: int, scale: str) -> None:
    """Test/demo-only raw generator seed. Never called by production/dev ingestion."""
    data = generate_all(seed, scale)
    data.pop("_manifest", None)
    for entity, rows in data.items():
        df = spark.createDataFrame(rows).select(*COLUMNS[entity])
        store.write(f"raw_{entity}", df)


def run_bronze(
    store: TableStore,
    entities: list[str] | None = None,
    now: datetime | None = None,
) -> None:
    """Test/demo helper: batch-ingest seeded raw bronze for local demos and temp-Delta tests."""
    for entity in entities or ENTITIES:
        ingest(
            store,
            entity,
            lambda e=entity: store.read(f"raw_{e}"),
            ENTITY_CONTRACTS[entity],
            now=now,
        )


def validate_batch_sources(entities: list[str] | None = None) -> list[str]:
    """Finance is CDC-only today; reject any CDC-owned table configured as batch."""
    selected = list(BATCH_ENTITIES if entities is None else entities)
    overlap = [entity for entity in selected if entity in CDC_ENTITIES]
    if overlap:
        raise ValueError(
            f"finance batch ingest cannot write CDC-owned bronze entities {overlap}; "
            "use the CDC streaming ingest service"
        )
    unknown = [entity for entity in selected if entity not in ENTITY_CONTRACTS]
    if unknown:
        raise ValueError(f"unknown finance batch reference entities {unknown}")
    return selected


def run_batch_ingest(
    store: TableStore,
    entities: list[str] | None = None,
    now: datetime | None = None,
) -> list[str]:
    selected = validate_batch_sources(entities)
    for entity in selected:
        ingest(
            store,
            entity,
            lambda e=entity: store.read(f"raw_{e}"),
            ENTITY_CONTRACTS[entity],
            now=now,
        )
    return selected


def run_demo(
    spark,
    store: TableStore,
    seed: int = 7,
    scale: str = "tiny",
    now: datetime | None = None,
) -> None:
    """Explicit local demo/test path: seed synthetic raw data then batch-ingest all entities."""
    seed_store(spark, store, seed, scale)
    run_bronze(store, ENTITIES, now=now)


def run_silver(lake_root: str | Path | None = None, full_refresh: bool = False) -> None:
    """Run the dbt finance silver models (valid, quarantine and SCD2 history)."""
    batch.run_layer("silver", full_refresh=full_refresh, lake_root=lake_root, project="finance")


def run_gold(
    lake_root: str | Path | None = None,
    full_refresh: bool = False,
    store: TableStore | None = None,
) -> dict[str, DataFrame]:
    """Run the dbt finance gold models and assert YAML product contracts."""
    batch.run_layer("gold", full_refresh=full_refresh, lake_root=lake_root, project="finance")
    out: dict[str, DataFrame] = {}
    if store is not None:
        for name in GOLD_TABLES:
            df = store.read(name)
            assert_product(df, name)
            out[name] = df
    return out


def run_verify(store: TableStore) -> dict[str, int | bool]:
    exposure = store.read("gold_lc_exposure")
    summary = store.read("gold_portfolio_summary")
    discrepancies = store.read("gold_document_discrepancies_and_causes")
    cohorts = (
        discrepancies.withColumn("month", F.date_trunc("month", F.col("presented_date")))
        .groupBy("month", "doc_type")
        .agg(
            F.count("*").alias("presentation_count"),
            F.sum(
                F.when(F.col("discrepancy_code") != "NONE", 1).otherwise(0)
            ).alias("discrepancy_count"),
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
        "portfolio_summary_rows": summary.count(),
        "document_discrepancies_and_causes_rows": discrepancies.count(),
        "amounts_ok": exposure.filter("total_issued < 0 OR total_drawn < 0").count() == 0
        and summary.filter("issued_amount < 0 OR drawn_amount < 0").count() == 0,
        "utilization_ok": exposure.filter("utilization_pct < 0 OR utilization_pct > 100").count()
        == 0
        and summary.filter("utilization_pct < 0 OR utilization_pct > 100").count() == 0,
        "discrepancy_fields_ok": invalid_fields == 0,
        "discrepancy_rate_ok": invalid_cohorts == 0 and out_of_bounds_rates == 0,
    }


def run_streaming_health(store: TableStore) -> dict[str, int | bool | str]:
    """Health summary for streaming-owned *_rt tables (batch DAG streaming task)."""
    result: dict[str, int | bool | str] = {}
    for table in STREAMING_RT_TABLES:
        if store.exists(table):
            result[f"{table}_rows"] = store.read(table).count()
        else:
            result[f"{table}_rows"] = 0
    if not any(v for k, v in result.items() if k.endswith("_rows")):
        result["status"] = "not_materialized"
    return result


def run_synthetic(
    spark,
    seed: int = 7,
    scale: str = "tiny",
    now: datetime | None = None,
    lake_root: str | Path | None = None,
) -> dict[str, DataFrame]:
    """Pipeline behavior e2e on real temporary Delta tables (never the production lake)."""
    owns_lake = lake_root is None
    lake = (
        Path(lake_root)
        if lake_root is not None
        else Path(tempfile.mkdtemp(prefix="finance_pipeline_lake_"))
    )
    store = DeltaStore(spark, AddressLayout("finance", lake))
    try:
        run_demo(spark, store, seed, scale, now=now)
        batch.run_dbt("run", select="tag:silver tag:gold", lake_root=lake, project="finance")
        out: dict[str, DataFrame] = {}
        for logical, layer, entity in (
            ("bronze_applicants", "bronze", "applicants"),
            ("silver_applicants", "silver", "applicants"),
            ("gold_lc_exposure", "gold", "lc_exposure"),
            ("gold_portfolio_summary", "gold", "portfolio_summary"),
            ("gold_document_discrepancies_and_causes", "gold", "document_discrepancies_and_causes"),
        ):
            df = spark.read.format("delta").load(str(lake / "finance" / layer / entity)).cache()
            df.count()
            out[logical] = df
        return out
    finally:
        if owns_lake:
            shutil.rmtree(lake, ignore_errors=True)


def run_demo_cli(
    seed: int = 7, scale: str = "tiny", catalog_url: str | None = None, env: str | None = None
) -> None:
    env = env or os.environ.get("ENV", "dev")
    catalog = f"finance_{env}"
    if catalog_url:
        uc.ensure_catalog(catalog_url, catalog)
    spark = get_spark("finance-mart-demo", catalog_url=catalog_url, catalog=catalog)
    store = DeltaStore(
        spark,
        AddressLayout("finance", paths.lake_root_from_env()),
        env=env,
        catalog_url=catalog_url,
    )
    try:
        run_demo(spark, store, seed, scale)
        run_silver()
        for table in SILVER_TABLES:
            store.register(table)
        run_gold(store=store)
        result = run_verify(store)
        failed = [
            k
            for k, v in result.items()
            if v is False or (k.endswith("_rows") and v == 0)
        ]
        if failed:
            raise ValueError(f"verify failed: {failed} :: {result}")
    finally:
        spark.stop()
        batch.stop_thrift_server()


def run_real(
    catalog_url: str | None = None, env: str | None = None
) -> None:
    env = env or os.environ.get("ENV", "dev")
    catalog = f"finance_{env}"
    if catalog_url:
        uc.ensure_catalog(catalog_url, catalog)
    spark = get_spark("finance-mart-pipeline", catalog_url=catalog_url, catalog=catalog)
    store = DeltaStore(
        spark,
        AddressLayout("finance", paths.lake_root_from_env()),
        env=env,
        catalog_url=catalog_url,
    )
    try:
        run_batch_ingest(store)
        run_silver()
        for table in SILVER_TABLES:
            store.register(table)
        run_gold(store=store)
        result = run_verify(store)
        failed = [
            k
            for k, v in result.items()
            if v is False or (k.endswith("_rows") and v == 0)
        ]
        if failed:
            raise ValueError(f"verify failed: {failed} :: {result}")
    finally:
        spark.stop()
        batch.stop_thrift_server()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="finance-mart")
    parser.add_argument("--demo", action="store_true", help="local/test seeded demo path")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--scale", choices=["tiny", "small"], default="tiny")
    parser.add_argument("--catalog-url", default=os.environ.get("UNITY_CATALOG_URL"))
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    args = parser.parse_args(argv)
    if args.demo:
        run_demo_cli(args.seed, args.scale, args.catalog_url, args.env)
    else:
        run_real(args.catalog_url, args.env)


if __name__ == "__main__":
    main()
