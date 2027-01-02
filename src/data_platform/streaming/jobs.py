"""Streaming job shells: start a domain's queries and run them as a monitored service.

The CLI entrypoint supplies Spark, the store, the sink and every location.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from data_platform.io import storage
from data_platform.io.layout import AddressLayout
from data_platform.io.object_store import ObjectStore
from data_platform.io.table_store import TableStore
from data_platform.streaming.health import Heartbeat
from data_platform.streaming.ingest import stream_bronze
from data_platform.streaming.rt import RtProduct, stream_rt
from data_platform.streaming.rt_sink import RtSink


@dataclass(frozen=True)
class SourceContract:
    """A domain's CDC source contract: its name, loaded content and enforcing gate."""

    name: str
    content: Mapping
    gate: Callable


def bronze_checkpoint(root: str | Path, entity: str) -> str | Path:
    return storage.join_path(root, f"{entity}-bronze")


def rt_checkpoint(root: str | Path, product: RtProduct) -> str | Path:
    return storage.join_path(root, f"{product.entity}-rt")


def start_ingest(
    spark: SparkSession,
    store: TableStore,
    *,
    domain: str,
    entities: Iterable[str],
    contract: SourceContract,
    checkpoint_root: str | Path,
    bootstrap: str,
    trigger: str,
    available_now: bool,
    starting_offsets: str,
) -> list:
    """Start one Kafka CDC → bronze query per entity."""
    return [
        stream_bronze(
            spark,
            store=store,
            domain=domain,
            entity=entity,
            contract=contract.content,
            contract_name=contract.name,
            gate=contract.gate,
            checkpoint_dir=bronze_checkpoint(checkpoint_root, entity),
            bootstrap=bootstrap,
            trigger=trigger,
            available_now=available_now,
            starting_offsets=starting_offsets,
        )
        for entity in entities
    ]


def start_transform(
    spark: SparkSession,
    sink: RtSink,
    *,
    products: Iterable[RtProduct],
    layout: AddressLayout,
    checkpoint_root: str | Path,
    object_store: ObjectStore | None,
    source_catalog: str | None,
    available_now: bool,
    starting_version: int | None,
    trigger_minutes: int | None,
) -> list:
    """Start one Delta CDF → `*_rt` query per product."""
    return [
        stream_rt(
            spark,
            product,
            sink=sink,
            checkpoint_dir=rt_checkpoint(checkpoint_root, product),
            available_now=available_now,
            starting_version=starting_version,
            trigger_minutes=trigger_minutes,
            source_catalog=source_catalog,
            layout=layout,
            object_store=object_store,
        )
        for product in products
    ]


def _await_queries(spark: SparkSession, queries: list) -> None:
    spark.streams.awaitAnyTermination()
    failed = [q.name for q in queries if q.isActive is False and q.exception() is not None]
    if failed:
        raise RuntimeError(f"streaming queries failed: {failed}")
    stopped = [q.name for q in queries if not q.isActive]
    if stopped:
        raise RuntimeError(f"streaming queries stopped unexpectedly: {stopped}")


def run_service(
    spark: SparkSession,
    heartbeat: Heartbeat,
    start: Callable[[], list],
    *,
    checkpoint_root: str | Path,
    available_now: bool,
    timeout: float,
    report: Callable[[], dict] = dict,
) -> dict:
    """Start queries, keep the heartbeat truthful until they end, and return the report."""
    try:
        queries = start()
        names = [query.name for query in queries]
        heartbeat.update(queries=names, checkpoint_root=str(checkpoint_root))
        if available_now:
            for query in queries:
                query.awaitTermination(timeout)
        else:
            _await_queries(spark, queries)
        heartbeat.stop(status="stopped")
        return {"queries": names, "checkpoint_root": str(checkpoint_root), **report()}
    except Exception as exc:
        heartbeat.stop(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
