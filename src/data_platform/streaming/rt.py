"""Near-real-time products: Delta CDF micro-batch → SQL in foreachBatch → natural-key MERGE.

Streaming owns only `*_rt` tables (single-writer rule): standard silver/gold stay
batch dbt. RT gold products are native Iceberg tables written through the UC
Iceberg REST catalog (see `data_platform.streaming.iceberg`); RT test fixtures
use temp Delta sinks with identical natural-key MERGE semantics.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from data_platform.io import storage
from data_platform.io.layout import AddressLayout
from data_platform.io.object_store import ObjectStore
from data_platform.streaming.rt_sink import RtSink

DEFAULT_TRIGGER_MINUTES = 30
MIN_TRIGGER_MINUTES = 1
MAX_TRIGGER_MINUTES = 50
RT_SUFFIX = "_rt"
STREAMING_LAYERS = ("silver", "gold")
CHANGES_VIEW = "rt_changes"
logger = logging.getLogger(__name__)


def validate_trigger_minutes(minutes: int) -> int:
    if not isinstance(minutes, int) or isinstance(minutes, bool):
        raise ValueError(f"trigger minutes must be an integer, got {minutes!r}")
    if minutes < MIN_TRIGGER_MINUTES or minutes > MAX_TRIGGER_MINUTES:
        raise ValueError(
            f"trigger minutes {minutes} outside [{MIN_TRIGGER_MINUTES}, {MAX_TRIGGER_MINUTES}]"
        )
    return minutes


@dataclass(frozen=True)
class RtProduct:
    """A streaming-owned near-real-time product fed by one Delta CDF upstream."""

    name: str
    domain: str
    layer: str
    entity: str
    upstream: str
    keys: tuple[str, ...]
    sql: str
    retract_sql: str = ""
    snapshots: tuple[str, ...] = ()
    trigger_minutes: int = DEFAULT_TRIGGER_MINUTES
    sink_format: str = "iceberg"
    schema: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if self.layer not in STREAMING_LAYERS:
            raise ValueError(f"streaming product layer must be silver|gold, got {self.layer}")
        if not self.entity.endswith(RT_SUFFIX):
            raise ValueError(f"streaming product must end with {RT_SUFFIX}: {self.entity}")
        if self.name != f"{self.layer}_{self.entity}":
            raise ValueError(
                f"product name {self.name} must equal {self.layer}_{self.entity}"
            )
        if not self.keys:
            raise ValueError(f"product {self.name} needs natural keys")
        validate_trigger_minutes(self.trigger_minutes)

    @property
    def trigger_spec(self) -> str:
        return f"{self.trigger_minutes} minutes"

    def with_trigger(self, minutes: int) -> "RtProduct":
        return replace(self, trigger_minutes=validate_trigger_minutes(minutes))

    def schema_columns(self, df: DataFrame | None = None) -> tuple[tuple[str, str], ...]:
        if self.schema:
            return self.schema
        if df is not None:
            return tuple((field.name, field.dataType.simpleString()) for field in df.schema.fields)
        return ()


def assert_streaming_owned(table: str) -> str:
    """Single-writer guard: streaming may only write `*_rt` tables."""
    if not table.endswith(RT_SUFFIX):
        raise ValueError(
            f"streaming cannot write {table!r}: only {STREAMING_LAYERS} *_rt tables are streaming-owned"
        )
    return table


def _key_condition(keys: Sequence[str], left: str = "t", right: str = "s") -> str:
    return " AND ".join(f"{left}.{key} = {right}.{key}" for key in keys)


def _validate_key_columns(product: RtProduct, frame: DataFrame | None, role: str) -> None:
    if frame is None:
        return
    missing = [key for key in product.keys if key not in frame.columns]
    if missing:
        raise ValueError(
            f"{role} frame for {product.name} missing natural key columns {missing}"
        )


def upsert_merge_sql(
    table: str, source: str, columns: Sequence[str], keys: Sequence[str]
) -> str:
    """Natural-key MERGE (update matched, insert unmatched) for a native Iceberg sink."""
    condition = _key_condition(keys)
    assignments = ", ".join(f"t.{column} = s.{column}" for column in columns)
    insert_columns = ", ".join(columns)
    insert_values = ", ".join(f"s.{column}" for column in columns)
    return (
        f"MERGE INTO {table} t USING {source} s ON {condition} "
        f"WHEN MATCHED THEN UPDATE SET {assignments} "
        f"WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})"
    )


def retract_delete_sql(table: str, source: str, keys: Sequence[str]) -> str:
    """Natural-key MERGE delete for rows leaving a filtered RT product."""
    condition = _key_condition(keys)
    return f"MERGE INTO {table} t USING {source} s ON {condition} WHEN MATCHED THEN DELETE"


def apply_rt_micro_batch(
    spark: SparkSession,
    product: RtProduct,
    changes_df: DataFrame,
    snapshots: dict[str, DataFrame],
    sink: RtSink,
) -> DataFrame:
    """foreachBatch body: register CDF window + snapshots, run product SQL, MERGE sink.

    Products may also define `retract_sql`: SQL over the same registered views
    selecting the natural keys of changed rows that no longer qualify for the
    product filter. Those keys are deleted from the sink before the upsert
    MERGE, so a row leaving the filter is retracted rather than left stale.
    """
    assert_streaming_owned(product.name)
    changes_df.createOrReplaceTempView(CHANGES_VIEW)
    for logical, frame in snapshots.items():
        frame.createOrReplaceTempView(logical)
    try:
        result = spark.sql(product.sql)
        retract = spark.sql(product.retract_sql) if product.retract_sql else None
        sink.merge(product, result, retract=retract)
        return result
    finally:
        spark.catalog.dropTempView(CHANGES_VIEW)
        for logical in snapshots:
            spark.catalog.dropTempView(logical)


def cdf_window(
    spark: SparkSession,
    path: str | Path,
    *,
    starting_version: int,
    ending_version: int | None = None,
) -> DataFrame:
    """Read a fixed Delta CDF version window (used for fixtures and backfills)."""
    reader = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", starting_version)
    )
    if ending_version is not None:
        reader = reader.option("endingVersion", ending_version)
    return reader.load(str(path))


def _catalog_table(logical: str, catalog: str) -> str:
    layer, _, entity = logical.partition("_")
    if layer not in ("bronze", "silver", "gold") or not entity:
        raise ValueError(f"unknown streaming upstream logical table: {logical!r}")
    return f"{catalog}.{layer}.{entity}"


def _require_store(store: ObjectStore | None) -> ObjectStore:
    if store is None:
        raise ValueError("an object store is required for remote streaming checkpoints")
    return store


def _has_checkpoint(checkpoint_dir: str | Path, store: ObjectStore | None = None) -> bool:
    offsets = storage.join_path(checkpoint_dir, "offsets")
    if storage.is_remote_path(offsets):
        return _require_store(store).has_entries(str(offsets))
    local = Path(offsets)
    return local.exists() and any(local.iterdir())


def _offset_texts(
    checkpoint_dir: str | Path, store: ObjectStore | None = None
) -> dict[str, str]:
    offsets = storage.join_path(checkpoint_dir, "offsets")
    if storage.is_remote_path(offsets):
        return _require_store(store).list_texts(str(offsets), suffix=None)
    local = Path(offsets)
    if not local.exists():
        return {}
    return {path.name: path.read_text() for path in local.iterdir() if path.is_file()}


def _write_offset_text(
    checkpoint_dir: str | Path,
    name: str,
    text: str,
    store: ObjectStore | None = None,
) -> None:
    offsets = storage.join_path(checkpoint_dir, "offsets")
    if storage.is_remote_path(offsets):
        _require_store(store).put_text(
            str(storage.join_path(offsets, name)), text, content_type="text/plain"
        )
    else:
        Path(offsets, name).write_text(text)


def _latest_source_version(spark: SparkSession, source_catalog: str, upstream: str) -> int | None:
    table = _catalog_table(upstream, source_catalog)
    try:
        rows = spark.sql(f"DESCRIBE HISTORY {table}").select("version").limit(1).collect()
    except Exception:
        logger.warning("could not read the latest version of %s", table, exc_info=True)
        return None
    return int(rows[0]["version"]) if rows else None


def rewind_idle_offset(text: str, latest: int) -> str | None:
    """Return offset text rewound from `latest + 1` to `latest`, or None if unchanged.

    An offset further ahead than `latest + 1` means the source history went
    backwards (for example a recreated table), so it is rejected, not rewound.
    """
    lines = text.splitlines()
    if not lines:
        return None
    try:
        payload = json.loads(lines[-1])
    except json.JSONDecodeError:
        return None
    version = payload.get("reservoirVersion") if isinstance(payload, dict) else None
    if not isinstance(version, int) or version <= latest:
        return None
    if version > latest + 1:
        raise ValueError(
            f"checkpoint offset version {version} is ahead of latest source version {latest}; "
            "the source table may have been recreated"
        )
    payload["reservoirVersion"] = latest
    lines[-1] = json.dumps(payload, separators=(",", ":"))
    return "\n".join(lines) + "\n"


def _normalize_idle_checkpoint(
    spark: SparkSession,
    source_catalog: str,
    product: RtProduct,
    checkpoint_dir: str | Path,
    store: ObjectStore | None = None,
) -> None:
    """Rewind a checkpoint that points one past the latest catalog-managed commit.

    Delta 4.4's V2 streaming source validates CDF on the next reservoir version
    at stream start; when a catalog-managed source is idle, that version is
    `latest + 1` and UC rejects the out-of-range snapshot. Rewinding the
    checkpoint to the latest commit makes the first validation valid and
    replays that commit idempotently (MERGE) before resuming normally.
    """
    texts = _offset_texts(checkpoint_dir, store=store)
    numeric = {name: int(name) for name in texts if name.isdigit()}
    if not numeric:
        return
    latest = _latest_source_version(spark, source_catalog, product.upstream)
    if latest is None:
        return
    name = str(max(numeric, key=numeric.get))
    rewound = rewind_idle_offset(texts[name], latest)
    if rewound is not None:
        _write_offset_text(checkpoint_dir, name, rewound, store=store)


def stream_rt(
    spark: SparkSession,
    product: RtProduct,
    *,
    sink: RtSink,
    layout: AddressLayout,
    checkpoint_dir: str | Path,
    available_now: bool = False,
    starting_version: int | None = None,
    trigger_minutes: int | None = None,
    source_catalog: str | None = None,
    object_store: ObjectStore | None = None,
):
    """Run the Delta CDF → RT micro-batch streaming query for one product."""
    assert_streaming_owned(product.name)
    if trigger_minutes is not None:
        product = product.with_trigger(trigger_minutes)

    def table_path(logical: str) -> Path:
        return layout.table_path(logical)

    def read_source(reader):
        if source_catalog:
            return reader.table(_catalog_table(product.upstream, source_catalog))
        return reader.load(str(table_path(product.upstream)))

    reader = spark.readStream.format("delta").option("readChangeFeed", "true")
    if source_catalog:
        _normalize_idle_checkpoint(
            spark, source_catalog, product, checkpoint_dir, store=object_store
        )
    has_checkpoint = _has_checkpoint(checkpoint_dir, store=object_store)
    if starting_version is None and not has_checkpoint:
        starting_version = 0
    if starting_version is not None:
        reader = reader.option("startingVersion", str(starting_version))
    stream = read_source(reader)

    def batch(changes_df: DataFrame, batch_id: int) -> None:
        session = changes_df.sparkSession
        if source_catalog:
            snapshots = {
                logical: session.read.format("delta").table(
                    _catalog_table(logical, source_catalog)
                )
                for logical in product.snapshots
            }
        else:
            snapshots = {
                logical: session.read.format("delta").load(str(table_path(logical)))
                for logical in product.snapshots
            }
        apply_rt_micro_batch(session, product, changes_df, snapshots, sink)

    writer = (
        stream.writeStream.foreachBatch(batch)
        .option("checkpointLocation", str(checkpoint_dir))
        .queryName(f"{product.domain}.{product.name}")
    )
    if available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=product.trigger_spec).start()
