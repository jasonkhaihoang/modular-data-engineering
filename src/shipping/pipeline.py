from __future__ import annotations

import argparse
import os
import shutil
import sys
import tempfile
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from data_platform import batch
from data_platform.domain_binding import select_batch_entities
from data_platform.io import paths, readers
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.spark import get_spark
from data_platform.io.table_store import TableStore
from data_platform.pipeline import run_batch_pipeline
from data_platform.verify import VerifySummary, failure_message
from data_platform.watermark import ingest_watermark
from shipping.binding import BINDING
from shipping.bronze.ingest import ingest
from shipping.contracts.check import assert_product, enforce_source
from shipping.generate import CPPI_COLUMNS, EVENT_COLUMNS, VESSEL_COLUMNS, VOYAGE_COLUMNS
from shipping.generate.generator import generate_all
from shipping.verify import summarize_gold

CDC_ENTITIES = list(BINDING.cdc_entities)
BATCH_ENTITIES = list(BINDING.batch_entities)
REFERENCE_ENTITIES = tuple(BATCH_ENTITIES)
ENTITIES = CDC_ENTITIES + BATCH_ENTITIES
SILVER_TABLES = list(BINDING.silver_tables)
GOLD_TABLES = list(BINDING.gold_tables)
STREAMING_RT_TABLES = list(BINDING.rt_tables)
ENTITY_CONTRACTS = dict(BINDING.entity_contracts)
WATERMARK_KEYS = dict(BINDING.watermark_keys)


def _reference_root() -> Path:
    return Path(os.environ.get("REFERENCE_ROOT", str(paths.REFERENCE)))


def read_reference_entity(spark: SparkSession, entity: str) -> DataFrame:
    """Read a landed reference source; entrypoints pass it to `run_batch_ingest`."""
    path = _reference_root() / entity
    if not path.exists():
        raise FileNotFoundError(
            f"reference source for {entity!r} not found at {path}; "
            "export/land the reference source or use the demo seed path"
        )
    return readers.read_parquet(spark, path)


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


def _register_bronze(store: TableStore, entities: list[str] | tuple[str, ...]) -> None:
    for entity in entities:
        table = f"bronze_{entity}"
        if store.exists(table):
            store.register(table)


def run_bronze(
    store: TableStore,
    entities: list[str] | None = None,
    now: datetime | None = None,
) -> None:
    """Test/demo helper: batch-ingest seeded raw bronze for local demos and temp-Delta tests.

    Production/dev CDC source tables are written only by `streaming.cli ingest`;
    production/dev batch reference tables use `run_batch_ingest`.
    """
    selected = list(entities or ENTITIES)
    for entity in selected:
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
    _register_bronze(store, selected)


def run_batch_ingest(
    store: TableStore,
    entities: list[str] | None = None,
    now: datetime | None = None,
    *,
    read_fn: Callable[[str], DataFrame],
) -> None:
    """Production-shaped batch reference/watermark ingestion.

    `read_fn` reads one source entity by name; the entrypoint supplies it.
    CDC-owned source tables are rejected: CDC streaming is their only writer.
    """
    selected = select_batch_entities(BINDING, entities)
    for entity in selected:
        ingest_watermark(
            store,
            entity,
            lambda e=entity: read_fn(e),
            ENTITY_CONTRACTS[entity],
            enforce_source,
            key_columns=WATERMARK_KEYS[entity],
            now=now,
        )
    _register_bronze(store, selected)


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
    batch.run_layer(
        "silver", full_refresh=full_refresh, lake_root=lake_root, project=BINDING.dbt_project
    )


def run_gold(
    lake_root: str | Path | None = None,
    full_refresh: bool = False,
    store: TableStore | None = None,
) -> dict[str, DataFrame]:
    """Run the dbt shipping gold models and assert YAML product contracts."""
    batch.run_layer(
        "gold", full_refresh=full_refresh, lake_root=lake_root, project=BINDING.dbt_project
    )
    out: dict[str, DataFrame] = {}
    if store is not None:
        for name in GOLD_TABLES:
            df = store.read(name)
            assert_product(df, name)
            out[name] = df
    return out


def run_verify(store: TableStore) -> dict[str, int | bool]:
    return summarize_gold(
        store.read("gold_port_performance"),
        store.read("gold_voyage_economics"),
        store.read("gold_container_journeys"),
    )


def _register_silver(store: TableStore) -> None:
    for table in SILVER_TABLES:
        store.register(table)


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
    store = DeltaStore(spark, AddressLayout(BINDING.domain, lake))
    try:
        run_demo(spark, store, seed, scale, now=now)
        batch.run_dbt(
            "run",
            select="tag:silver tag:gold",
            lake_root=lake,
            project=BINDING.dbt_project,
        )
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


def _run_pipeline(
    *,
    app_name: str,
    catalog_url: str | None,
    env: str | None,
    demo: bool,
    seed: int = 7,
    scale: str = "tiny",
) -> VerifySummary:
    env = env or os.environ.get("ENV", "dev")
    catalog = BINDING.catalog_name(env)
    spark = get_spark(app_name, catalog_url=catalog_url, catalog=catalog)
    store = DeltaStore(
        spark,
        AddressLayout(BINDING.domain, paths.lake_root_from_env()),
        env=env,
        catalog_url=catalog_url,
    )
    try:
        ingest_fn = (
            (lambda s: run_demo(spark, s, seed, scale))
            if demo
            else (lambda s: run_batch_ingest(s, read_fn=lambda e: read_reference_entity(spark, e)))
        )
        return run_batch_pipeline(
            store,
            ingest=ingest_fn,
            run_silver=run_silver,
            register_silver=_register_silver,
            run_gold=lambda s: run_gold(store=s),
            run_verify=run_verify,
        )
    finally:
        spark.stop()
        batch.stop_thrift_server()


def run_test_cli(
    seed: int = 7, scale: str = "tiny", catalog_url: str | None = None, env: str | None = None
) -> VerifySummary:
    return _run_pipeline(
        app_name="shipping-mart-demo",
        catalog_url=catalog_url,
        env=env,
        demo=True,
        seed=seed,
        scale=scale,
    )


def run_real(catalog_url: str | None = None, env: str | None = None) -> VerifySummary:
    return _run_pipeline(
        app_name="shipping-mart-pipeline",
        catalog_url=catalog_url,
        env=env,
        demo=False,
    )


def main(
    argv: list[str] | None = None,
    *,
    pipeline_runner: Callable[[argparse.Namespace], VerifySummary] | None = None,
) -> int:
    parser = argparse.ArgumentParser(prog="shipping-mart")
    parser.add_argument("--demo", action="store_true", help="local/test seeded demo path")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--scale", choices=["tiny", "small"], default="tiny")
    parser.add_argument("--catalog-url", default=os.environ.get("UNITY_CATALOG_URL"))
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    args = parser.parse_args(argv)
    if pipeline_runner is not None:
        result = pipeline_runner(args)
    elif args.demo:
        result = run_test_cli(args.seed, args.scale, args.catalog_url, args.env)
    else:
        result = run_real(args.catalog_url, args.env)
    message = failure_message(result)
    if message:
        print(message, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
