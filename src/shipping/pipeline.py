from __future__ import annotations

import argparse
import os
import shutil
import tempfile
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame

from data_platform import batch
from data_platform.io import paths, readers
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.spark import get_spark
from data_platform.io.table_store import TableStore
from data_platform.watermark import ingest_watermark
from shipping.bronze.ingest import ingest
from shipping.cdc import CDC_ENTITIES as _CDC_ENTITIES
from shipping.contracts.check import assert_product, enforce_source
from shipping.generate import CPPI_COLUMNS, EVENT_COLUMNS, VESSEL_COLUMNS, VOYAGE_COLUMNS
from shipping.generate.generator import generate_all
from shipping.streaming import RT_TABLES

CDC_ENTITIES = list(_CDC_ENTITIES)
BATCH_ENTITIES = ["cppi"]
REFERENCE_ENTITIES = tuple(BATCH_ENTITIES)
ENTITIES = CDC_ENTITIES + BATCH_ENTITIES
SILVER_TABLES = [
    "silver_vessels",
    "silver_voyages",
    "silver_container_events",
    "silver_vessels_quarantine",
    "silver_voyages_quarantine",
    "silver_container_events_quarantine",
    "silver_port_reference_history",
]
GOLD_TABLES = ["gold_port_performance", "gold_voyage_economics", "gold_container_journeys"]
STREAMING_RT_TABLES = list(RT_TABLES)

ENTITY_CONTRACTS = {
    "vessels": "source_container_events",
    "voyages": "source_container_events",
    "container_events": "source_container_events",
    "cppi": "source_cppi",
}

# Non-CDC reference sources ingested incrementally on updated_at.
WATERMARK_KEYS = {"cppi": ("locode", "year")}


def _reference_root() -> Path:
    return Path(os.environ.get("REFERENCE_ROOT", str(paths.REFERENCE)))


def _read_reference_entity(store: TableStore, entity: str) -> DataFrame:
    path = _reference_root() / entity
    if not path.exists():
        raise FileNotFoundError(
            f"reference source for {entity!r} not found at {path}; "
            "export/land the reference source or use the demo seed path"
        )
    return readers.read_parquet(store.spark, path)


def seed_store(spark, store: TableStore, seed: int, scale: str) -> None:
    """Test/demo-only raw generator seed. Never called by production/dev ingestion."""
    data = generate_all(seed, scale)
    data.pop("_manifest", None)
    columns = {
        "vessels": VESSEL_COLUMNS,
        "voyages": VOYAGE_COLUMNS,
        "container_events": EVENT_COLUMNS,
        "cppi": CPPI_COLUMNS,
    }
    for entity, rows in data.items():
        df = spark.createDataFrame(rows).select(*columns[entity])
        store.write(f"raw_{entity}", df)


def run_bronze(
    store: TableStore,
    entities: list[str] | None = None,
    now: datetime | None = None,
) -> None:
    """Test/demo helper: batch-ingest seeded raw bronze for local demos and temp-Delta tests.

    Production/dev CDC source tables are written only by `streaming.cli ingest`;
    production/dev batch reference tables use `run_batch_ingest`.
    """
    for entity in entities or ENTITIES:
        if entity in WATERMARK_KEYS:
            ingest_watermark(
                store,
                entity,
                lambda e=entity: store.read(f"raw_{e}"),
                ENTITY_CONTRACTS[entity],
                enforce_source,
                key_columns=WATERMARK_KEYS[entity],
                now=now,
            )
            continue
        ingest(
            store,
            entity,
            lambda e=entity: store.read(f"raw_{e}"),
            ENTITY_CONTRACTS[entity],
            now=now,
        )


def run_batch_ingest(
    store: TableStore,
    entities: list[str] | None = None,
    now: datetime | None = None,
    read_fn=None,
) -> None:
    """Production-shaped batch reference/watermark ingestion.

    CDC-owned source tables are rejected: CDC streaming is their only writer.
    """
    selected = list(entities or BATCH_ENTITIES)
    overlap = [entity for entity in selected if entity in CDC_ENTITIES]
    if overlap:
        raise ValueError(
            f"batch ingest cannot write CDC-owned bronze entities {overlap}; "
            "use the CDC streaming ingest service"
        )
    for entity in selected:
        if entity not in WATERMARK_KEYS:
            raise ValueError(f"unknown batch reference entity {entity!r}")
        reader = (
            (lambda e=entity: read_fn(e))
            if read_fn is not None
            else (lambda e=entity: _read_reference_entity(store, e))
        )
        ingest_watermark(
            store,
            entity,
            reader,
            ENTITY_CONTRACTS[entity],
            enforce_source,
            key_columns=WATERMARK_KEYS[entity],
            now=now,
        )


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


def run_silver(
    lake_root: str | Path | None = None,
    full_refresh: bool = False,
) -> None:
    """Run the dbt shipping silver models (valid + quarantine) on Delta CDF."""
    batch.run_layer("silver", full_refresh=full_refresh, lake_root=lake_root)


def run_gold(
    lake_root: str | Path | None = None,
    full_refresh: bool = False,
    store: TableStore | None = None,
) -> dict[str, DataFrame]:
    """Run the dbt shipping gold models and assert YAML product contracts."""
    batch.run_layer("gold", full_refresh=full_refresh, lake_root=lake_root)
    out: dict[str, DataFrame] = {}
    if store is not None:
        for name in GOLD_TABLES:
            df = store.read(name)
            assert_product(df, name)
            out[name] = df
    return out


def run_verify(store: TableStore) -> dict[str, int | bool]:
    perf = store.read("gold_port_performance")
    journeys = store.read("gold_container_journeys")
    result: dict[str, int | bool] = {
        "port_performance_rows": perf.count(),
        "voyage_economics_rows": store.read("gold_voyage_economics").count(),
        "container_journeys_rows": journeys.count(),
    }
    result["dwell_ok"] = perf.filter("avg_dwell_hrs < 0").count() == 0
    result["on_time_ok"] = perf.filter("on_time_pct < 0 OR on_time_pct > 100").count() == 0
    result["teu_ok"] = perf.filter("total_teu <= 0").count() == 0
    result["journeys_ok"] = journeys.filter("total_dwell_hrs < 0 OR transship_count < 0").count() == 0
    return result


def run_streaming_health(store: TableStore) -> dict[str, int | bool | str]:
    """Health summary for streaming-owned *_rt tables (batch DAG streaming task)."""
    result: dict[str, int | bool | str] = {}
    for table in STREAMING_RT_TABLES:
        if store.exists(table):
            df = store.read(table)
            result[f"{table}_rows"] = df.count()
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
        else Path(tempfile.mkdtemp(prefix="shipping_pipeline_lake_"))
    )
    store = DeltaStore(spark, AddressLayout("shipping", lake))
    try:
        run_demo(spark, store, seed, scale, now=now)
        batch.run_dbt("run", select="tag:silver tag:gold", lake_root=lake)
        out: dict[str, DataFrame] = {}
        for logical, layer, entity in (
            ("bronze_vessels", "bronze", "vessels"),
            ("silver_vessels", "silver", "vessels"),
            ("gold_port_performance", "gold", "port_performance"),
            ("gold_voyage_economics", "gold", "voyage_economics"),
            ("gold_container_journeys", "gold", "container_journeys"),
        ):
            df = spark.read.format("delta").load(str(lake / "shipping" / layer / entity)).cache()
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
    catalog = f"shipping_{env}"
    spark = get_spark("shipping-mart-demo", catalog_url=catalog_url, catalog=catalog)
    store = DeltaStore(
        spark,
        AddressLayout("shipping", paths.lake_root_from_env()),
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
    catalog = f"shipping_{env}"
    spark = get_spark("shipping-mart-pipeline", catalog_url=catalog_url, catalog=catalog)
    store = DeltaStore(
        spark,
        AddressLayout("shipping", paths.lake_root_from_env()),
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
    parser = argparse.ArgumentParser(prog="shipping-mart")
    parser.add_argument("--demo", action="store_true", help="local/test seeded demo path")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--scale", choices=["tiny", "small"], default="tiny")
    parser.add_argument(
        "--catalog-url", default=os.environ.get("UNITY_CATALOG_URL")
    )
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    args = parser.parse_args(argv)
    if args.demo:
        run_demo_cli(args.seed, args.scale, args.catalog_url, args.env)
    else:
        run_real(args.catalog_url, args.env)


if __name__ == "__main__":
    main()
