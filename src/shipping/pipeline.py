from __future__ import annotations

import argparse
import itertools
import os
import shutil
import tempfile
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame

from data_platform import batch
from data_platform.io import paths, writers
from data_platform.io.spark import get_spark
from data_platform.io.store import DeltaStore, MemoryStore, TableStore
from data_platform.io import uc
from data_platform.watermark import ingest_watermark
from shipping.bronze.ingest import ingest
from shipping.contracts.check import assert_product, enforce_source
from shipping.generate import CPPI_COLUMNS, EVENT_COLUMNS, LOCODE_SET, VESSEL_COLUMNS, VOYAGE_COLUMNS
from shipping.generate.generator import generate_all
from shipping.streaming import RT_TABLES

ENTITIES = ["vessels", "voyages", "container_events", "cppi"]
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


def seed_store(spark, store: TableStore, seed: int, scale: str) -> None:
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


def run_bronze(store: TableStore, entities: list[str], now: datetime | None = None) -> None:
    for entity in entities:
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


_FAKE_RUNS = itertools.count(1)


def run_fake(
    spark, seed: int = 7, scale: str = "tiny", now: datetime | None = None
) -> dict[str, DataFrame]:
    """Fake-world e2e: MemoryStore ingestion shells + isolated Delta dbt models."""
    store = MemoryStore(spark, namespace=f"fake_{seed}_{scale}_{next(_FAKE_RUNS)}")
    lake = Path(tempfile.mkdtemp(prefix="shipping_fake_lake_"))
    try:
        seed_store(spark, store, seed, scale)
        run_bronze(store, ENTITIES, now=now)
        for entity in ("vessels", "voyages", "container_events", "cppi"):
            writers.write_delta(
                store.read(f"bronze_{entity}"),
                lake / "shipping" / "bronze" / entity,
                mode="overwrite",
                change_data_feed=True,
            )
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
        store.drop_namespace()
        shutil.rmtree(lake, ignore_errors=True)


def run_real(
    seed: int = 7, scale: str = "tiny", catalog_url: str | None = None, env: str | None = None
) -> None:
    env = env or os.environ.get("ENV", "dev")
    catalog = f"shipping_{env}"
    spark = get_spark("shipping-mart-pipeline", catalog_url=catalog_url, catalog=catalog)
    store = DeltaStore(spark, domain="shipping", env=env, catalog_url=catalog_url)
    try:
        seed_store(spark, store, seed, scale)
        run_bronze(store, ENTITIES)
        run_silver()
        for table in SILVER_TABLES:
            store.register(table)
        run_gold(store=store)
        if catalog_url:
            for table in ("port_performance", "voyage_economics", "container_journeys"):
                uc.publish_uniform_table(
                    catalog_url,
                    catalog=catalog,
                    schema="gold",
                    table=table,
                    table_path=paths.lake_path("shipping", "gold", table),
                )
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
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--scale", choices=["tiny", "small"], default="tiny")
    parser.add_argument(
        "--catalog-url", default=os.environ.get("UNITY_CATALOG_URL")
    )
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    args = parser.parse_args(argv)
    run_real(args.seed, args.scale, args.catalog_url, args.env)


if __name__ == "__main__":
    main()
