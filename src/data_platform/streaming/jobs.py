"""Streaming job shells: start a domain's queries and run them as a monitored service.

The CLI entrypoint supplies Spark, the store, the sink and every location.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from data_platform.io import storage
from data_platform.io.layout import AddressLayout
from data_platform.io.object_store import ObjectStore
from data_platform.io.table_store import TableStore
from data_platform.streaming.health import Heartbeat
from data_platform.streaming.ingest import KAFKA_COLUMNS, split_cdc_batch, stream_bronze
from data_platform.streaming.rt import RtProduct, stream_rt
from data_platform.streaming.rt_sink import RtSink


logger = logging.getLogger(__name__)


class ConfigurationError(Exception):
    """A mistake in contracts, gates or settings that needs a person to fix it."""


@contextmanager
def configuration(what: str = "") -> Iterator[None]:
    """Report any failure inside the block as a configuration mistake."""
    try:
        yield
    except Exception as exc:
        prefix = f"{what}: " if what else ""
        raise ConfigurationError(f"{prefix}{type(exc).__name__}: {exc}") from exc


@dataclass(frozen=True)
class SourceContract:
    """A domain's CDC source contract: its name, loaded content and enforcing gate."""

    name: str
    content: Mapping
    gate: Callable


def check_gates(
    spark: SparkSession, contract: SourceContract, entities: Iterable[str], *, domain: str
) -> None:
    """Split an empty batch per entity, so a mistake shows before any stream starts."""
    empty = spark.createDataFrame([], KAFKA_COLUMNS)  # a Spark failure here is not a mistake
    for entity in entities:
        with configuration(f"contract gate for {entity}"):
            split_cdc_batch(
                empty,
                contract=contract.content,
                domain=domain,
                entity=entity,
                contract_name=contract.name,
                gate=contract.gate,
            )


def _recording_gate(gate: Callable, entity: str, mistakes: list[ConfigurationError]) -> Callable:
    """Keep the error a gate raises: Spark reports a failed micro-batch only as text."""

    def recorded(rows, contract_name):
        try:
            with configuration(f"contract gate for {entity}"):
                return gate(rows, contract_name)
        except ConfigurationError as exc:
            mistakes.append(exc)
            raise

    return recorded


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
    mistakes: list[ConfigurationError],
    checkpoint_root: str | Path,
    bootstrap: str,
    trigger: str,
    available_now: bool,
    starting_offsets: str,
) -> list:
    """Start one Kafka CDC → bronze query per entity; gate failures are added to `mistakes`."""
    return [
        stream_bronze(
            spark,
            store=store,
            domain=domain,
            entity=entity,
            contract=contract.content,
            contract_name=contract.name,
            gate=_recording_gate(contract.gate, entity, mistakes),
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
    mistakes: Sequence[ConfigurationError],
    report: Callable[[], dict] = dict,
) -> dict:
    """Start queries, report them as running until they end, and return the report.

    If a query fails after something was added to `mistakes`, raise that mistake.
    """
    queries = start()
    names = [query.name for query in queries]
    heartbeat.update(status="running", queries=names, checkpoint_root=str(checkpoint_root))
    try:
        if available_now:
            for query in queries:
                query.awaitTermination(timeout)
        else:
            _await_queries(spark, queries)
    except Exception as exc:
        heartbeat.update(status="stopping", queries=[])
        if mistakes:
            raise mistakes[0] from exc
        raise
    return {"queries": names, "checkpoint_root": str(checkpoint_root), **report()}


def supervise(
    heartbeat: Heartbeat,
    run: Callable[[], dict],
    *,
    available_now: bool,
    wait: Callable[[], None],
) -> dict:
    """Run a service and record how it ends.

    A configuration mistake cannot fix itself, so a continuous service reports
    `blocked` and waits for an operator: exiting would make Compose restart it in
    a loop. Every other failure is raised, so the process exits and is restarted.
    """
    try:
        result = run()
    except ConfigurationError as exc:
        if available_now:
            heartbeat.stop(status="failed", error=str(exc))
            raise
        logger.error("blocked by a configuration mistake, waiting for a restart", exc_info=True)
        heartbeat.update(status="blocked", error=str(exc), queries=[])
        wait()
        return {"status": "blocked", "error": str(exc)}
    except Exception as exc:
        heartbeat.stop(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    heartbeat.stop(status="stopped")
    return result
