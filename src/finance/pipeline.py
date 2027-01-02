from __future__ import annotations

from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame

from data_platform import batch
from data_platform.domain_binding import select_batch_entities
from data_platform.io.table_store import TableStore
from finance.binding import BINDING
from finance.bronze.ingest import ingest
from finance.contracts.check import assert_product
from finance.generate import APPLICANT_COLUMNS, LC_COLUMNS, PRESENTATION_COLUMNS
from finance.generate.generator import generate_all
from finance.verify import summarize_gold

CDC_ENTITIES = list(BINDING.cdc_entities)
BATCH_ENTITIES = list(BINDING.batch_entities)
ENTITIES = CDC_ENTITIES + BATCH_ENTITIES
SILVER_TABLES = list(BINDING.silver_tables)
GOLD_TABLES = list(BINDING.gold_tables)
GOLD_ENTITIES = tuple(name.removeprefix("gold_") for name in GOLD_TABLES)
STREAMING_RT_TABLES = list(BINDING.rt_tables)
ENTITY_CONTRACTS = dict(BINDING.entity_contracts)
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
    """Finance is CDC-only today; reject CDC-owned or unknown batch entities."""
    return list(select_batch_entities(BINDING, entities))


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
    batch.run_layer(
        "silver",
        full_refresh=full_refresh,
        lake_root=lake_root,
        project=BINDING.dbt_project,
    )


def run_gold(
    lake_root: str | Path | None = None,
    full_refresh: bool = False,
    store: TableStore | None = None,
) -> dict[str, DataFrame]:
    """Run the dbt finance gold models and assert YAML product contracts."""
    batch.run_layer(
        "gold",
        full_refresh=full_refresh,
        lake_root=lake_root,
        project=BINDING.dbt_project,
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
        store.read("gold_lc_exposure"),
        store.read("gold_portfolio_summary"),
        store.read("gold_document_discrepancies_and_causes"),
    )


def register_silver(store: TableStore) -> None:
    for table in SILVER_TABLES:
        store.register(table)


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


if __name__ == "__main__":
    raise SystemExit("moved: run `python -m finance`")
