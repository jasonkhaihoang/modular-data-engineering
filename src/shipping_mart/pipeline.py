from __future__ import annotations

import argparse
from datetime import datetime

from pyspark.sql import DataFrame

from shipping_mart.bronze.ingest import ingest
from shipping_mart.generate import CPPI_COLUMNS, EVENT_COLUMNS, LOCODE_SET, VESSEL_COLUMNS, VOYAGE_COLUMNS
from shipping_mart.generate.generator import generate_all
from shipping_mart.gold.runner import QUERIES, run_product
from shipping_mart.io.spark import get_spark
from shipping_mart.io.store import DeltaStore, MemoryStore, TableStore
from shipping_mart.silver.clean import clean_events, clean_vessels, clean_voyages
from shipping_mart.silver.stage import clean_stage

ENTITY_CONTRACTS = {
    "vessels": "source_container_events",
    "voyages": "source_container_events",
    "container_events": "source_container_events",
    "cppi": "source_cppi",
}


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
        ingest(
            store,
            entity,
            lambda e=entity: store.read(f"raw_{e}"),
            ENTITY_CONTRACTS[entity],
            now=now,
        )


def run_silver(store: TableStore, now: datetime | None = None) -> None:
    locodes = sorted(LOCODE_SET)
    clean_stage(store, "vessels", clean_vessels, now=now)
    clean_stage(store, "voyages", clean_voyages, locodes, now=now)
    clean_stage(store, "container_events", clean_events, locodes, now=now)


def run_gold(spark, store: TableStore) -> dict[str, DataFrame]:
    silver = {
        "vessels": store.read("silver_vessels"),
        "voyages": store.read("silver_voyages"),
        "container_events": store.read("silver_container_events"),
    }
    out = {}
    for name in QUERIES:
        out[f"gold_{name}"] = run_product(spark, store, name, silver)
    return out


def run_fake(
    spark, seed: int = 7, scale: str = "tiny", now: datetime | None = None
) -> dict[str, DataFrame]:
    store = MemoryStore(spark, namespace=f"fake_{seed}_{scale}")
    try:
        seed_store(spark, store, seed, scale)
        run_bronze(store, ["vessels", "voyages", "container_events", "cppi"], now=now)
        run_silver(store, now=now)
        gold = run_gold(spark, store)
        result = {t: store.read(t) for t in ("bronze_vessels", "silver_vessels")}
        result.update(gold)
        return result
    finally:
        store.drop_namespace()


def run_real(seed: int = 7, scale: str = "tiny") -> None:
    spark = get_spark("shipping-mart-pipeline")
    store = DeltaStore(spark)
    entities = ["vessels", "voyages", "container_events", "cppi"]
    seed_store(spark, store, seed, scale)
    run_bronze(store, entities)
    run_silver(store)
    run_gold(spark, store)
    spark.stop()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="shipping-mart")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--scale", choices=["tiny", "small"], default="tiny")
    args = parser.parse_args(argv)
    run_real(args.seed, args.scale)


if __name__ == "__main__":
    main()
