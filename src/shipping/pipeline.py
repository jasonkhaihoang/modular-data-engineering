from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame

from data_platform import batch
from data_platform.domain_binding import select_batch_entities
from data_platform.io.table_store import TableStore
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


def register_silver(store: TableStore) -> None:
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


if __name__ == "__main__":
    raise SystemExit("moved: run `python -m shipping`")
