from __future__ import annotations

import argparse
import itertools
import os
from datetime import datetime

from pyspark.sql import DataFrame

from shipping.bronze.ingest import ingest
from shipping.generate import CPPI_COLUMNS, EVENT_COLUMNS, LOCODE_SET, VESSEL_COLUMNS, VOYAGE_COLUMNS
from shipping.generate.generator import generate_all
from shipping.gold.runner import QUERIES, run_product
from data_platform.io.spark import get_spark
from data_platform.io.store import DeltaStore, MemoryStore, TableStore
from shipping.silver.clean import clean_events, clean_vessels, clean_voyages
from shipping.silver.stage import clean_stage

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


_FAKE_RUNS = itertools.count(1)


def run_fake(
    spark, seed: int = 7, scale: str = "tiny", now: datetime | None = None
) -> dict[str, DataFrame]:
    store = MemoryStore(spark, namespace=f"fake_{seed}_{scale}_{next(_FAKE_RUNS)}")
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


def run_real(
    seed: int = 7, scale: str = "tiny", catalog_url: str | None = None, env: str | None = None
) -> None:
    env = env or os.environ.get("ENV", "dev")
    catalog = f"shipping_{env}"
    spark = get_spark("shipping-mart-pipeline", catalog_url=catalog_url, catalog=catalog)
    store = DeltaStore(spark, domain="shipping", env=env, catalog_url=catalog_url)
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
    parser.add_argument(
        "--catalog-url", default=os.environ.get("UNITY_CATALOG_URL")
    )
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    args = parser.parse_args(argv)
    run_real(args.seed, args.scale, args.catalog_url, args.env)


if __name__ == "__main__":
    main()
