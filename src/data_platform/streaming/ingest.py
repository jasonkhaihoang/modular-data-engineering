"""Streaming bronze ingestion: Kafka Avro CDC → contract gate → bronze Delta (CDF) + quarantine.

The micro-batch core is a pure DataFrame split (decode → contract gate →
valid/quarantine frames); the shell appends the frames to bronze Delta with
`delta.enableChangeDataFeed=true` and writes each micro-batch with a Delta
transaction id (`txnAppId` + `txnVersion = batch_id`) so replaying the same
micro-batch/checkpoint is idempotent (no duplicate rows, no extra commit).
"""

from __future__ import annotations

import io
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from data_platform.cdc.schema import (
    avro_schema_from_odcs,
    debezium_envelope_schema,
    row_avro_schema,
)
from data_platform.cdc.topics import topic_name
from data_platform.io import paths, writers
from data_platform.io.layout import AddressLayout

BRONZE_TRIGGER = "5 minutes"
INGEST_TS = "_ingest_ts"
SOURCE_FILE = "_source_file"
CDC_OP = "_cdc_op"
CDC_TS_MS = "_cdc_ts_ms"

QUARANTINE_COLUMNS = [
    "topic",
    "partition",
    "offset",
    "key",
    "payload",
    "reason_code",
    "rejected_at",
    "source_table",
]

_SPARK_TYPES = {
    "string": StringType(),
    "integer": LongType(),
    "number": DoubleType(),
    "boolean": StringType(),
    "timestamp": StringType(),
    "date": StringType(),
}


def spark_schema_from_contract(contract: dict, table: str) -> StructType:
    """Spark schema for one ODCS source table (column order preserved)."""
    from data_platform.cdc.schema import odcs_table_columns

    fields = [
        StructField(
            column["name"], _SPARK_TYPES.get(str(column.get("type", "string")).lower(), StringType())
        )
        for column in odcs_table_columns(contract, table)
    ]
    return StructType(fields)


def _decode_udf(
    odcs_envelope_schema: dict,
    debezium_schema: dict,
    allowed_columns: set[str],
    required_columns: set[str],
):
    import fastavro

    odcs_parsed = fastavro.parse_schema(json.loads(json.dumps(odcs_envelope_schema)))
    debezium_parsed = fastavro.parse_schema(json.loads(json.dumps(debezium_schema)))

    def _read(parsed, data: bytes):
        return fastavro.schemaless_reader(io.BytesIO(data), parsed)

    def _normalize(record: dict):
        if not isinstance(record, dict):
            return None
        op = record.get("op")
        source = record.get("source") if isinstance(record.get("source"), dict) else {}
        ts_ms = record.get("ts_ms")
        if ts_ms is None:
            ts_ms = source.get("ts_ms")
        after = record.get("after")
        if after is None:
            after = record.get("before") if op == "d" else None
        if not isinstance(after, dict):
            return {"error": "poison" if op != "d" else "delete_without_before", "after": None, "op": op, "ts_ms": ts_ms}
        keys = set(after)
        missing = required_columns - keys
        unknown = keys - allowed_columns
        if missing or unknown:
            return {"error": "contract_breach", "after": None, "op": op, "ts_ms": ts_ms}
        try:
            encoded = json.dumps(after, default=str)
        except Exception:
            return {"error": "poison", "after": None, "op": op, "ts_ms": ts_ms}
        return {"error": None, "after": encoded, "op": op, "ts_ms": ts_ms}

    def decode(value):
        if value is None:
            return {"error": "poison", "after": None, "op": None, "ts_ms": None}
        try:
            payload = bytes(value)
        except Exception:
            return {"error": "poison", "after": None, "op": None, "ts_ms": None}
        if len(payload) < 5 or payload[0] != 0:
            return {"error": "poison", "after": None, "op": None, "ts_ms": None}
        # 1) Confluent wire format (magic + 4-byte schema id) used by the
        #    producer gate / Confluent-compatible clients.
        try:
            result = _normalize(_read(odcs_parsed, payload[5:]))
            if result is not None:
                return result
        except Exception:
            pass
        # 2) Apicurio legacy wire format (magic + 8-byte global id) used by the
        #    Debezium Apicurio Avro converter.
        if len(payload) >= 9:
            try:
                result = _normalize(_read(debezium_parsed, payload[9:]))
                if result is not None:
                    return result
            except Exception:
                pass
        return {"error": "poison", "after": None, "op": None, "ts_ms": None}

    return F.udf(
        decode,
        StructType(
            [
                StructField("error", StringType()),
                StructField("after", StringType()),
                StructField("op", StringType()),
                StructField("ts_ms", LongType()),
            ]
        ),
    )


def _with_wire_columns(batch_df: DataFrame) -> DataFrame:
    columns = set(batch_df.columns)
    missing = {"topic", "partition", "offset", "key", "value"} - columns
    if "value" in missing:
        raise ValueError("CDC batch frame needs a `value` column")
    out = batch_df
    if "key" in missing:
        out = out.withColumn("key", F.lit(None).cast("binary"))
    for name in ("topic", "partition", "offset"):
        if name in missing:
            out = out.withColumn(name, F.lit(None).cast("string"))
    return out.select(
        F.col("topic").cast("string").alias("topic"),
        F.col("partition").cast("long").alias("partition"),
        F.col("offset").cast("long").alias("offset"),
        F.col("key").cast("string").alias("key"),
        F.col("value"),
    )


def _quarantine_rows(
    frame: DataFrame, source_table: str, now: datetime, reason_column: str | None
) -> DataFrame:
    reason = (
        F.col(reason_column)
        if reason_column
        else F.lit("rejected")
    )
    return (
        frame.select(
            F.col("topic").cast("string").alias("topic"),
            F.col("partition").cast("long").alias("partition"),
            F.col("offset").cast("long").alias("offset"),
            F.col("key").cast("string").alias("key"),
            F.col("payload").cast("string").alias("payload"),
            reason.cast("string").alias("reason_code"),
        )
        .withColumn("rejected_at", F.lit(now))
        .withColumn("source_table", F.lit(source_table))
        .select(*QUARANTINE_COLUMNS)
    )


def split_cdc_batch(
    batch_df: DataFrame,
    *,
    contract: dict,
    domain: str,
    entity: str,
    contract_name: str,
    gate: Callable[[DataFrame, str], tuple[DataFrame, DataFrame]],
    now: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Decode a raw CDC micro-batch and split it into valid and quarantine frames.

    - malformed/missing-header/undecodable records → quarantine reason ``poison``
    - decoded rows missing/adding fields vs the ODCS schema → ``contract_breach``
    - row-level contract breaches → domain reason codes (``null_key``, …)
    """
    stamp = now or datetime.now(timezone.utc)
    raw = _with_wire_columns(batch_df)
    envelope_schema = avro_schema_from_odcs(contract, entity, namespace=domain)
    debezium_schema = debezium_envelope_schema(contract, entity, namespace=domain)
    row_schema = row_avro_schema(contract, entity, namespace=domain)
    allowed = {f["name"] for f in row_schema["fields"]}
    required = {f["name"] for f in row_schema["fields"] if "default" not in f}
    decode = _decode_udf(envelope_schema, debezium_schema, allowed, required)

    with_payload = raw.withColumn("_payload_bytes", F.col("value"))
    decoded = with_payload.withColumn("_d", decode(F.col("_payload_bytes"))).select(
        "topic",
        "partition",
        "offset",
        "key",
        F.col("_payload_bytes").cast("string").alias("payload"),
        F.col("_d.error").alias("_error"),
        F.col("_d.after").alias("_after"),
        F.col("_d.op").alias("_cdc_op"),
        F.col("_d.ts_ms").alias("_cdc_ts_ms"),
    )

    source_table = topic_name(domain, entity)
    poison = decoded.filter(F.col("_error").isNotNull())
    poison_q = _quarantine_rows(poison, source_table, stamp, reason_column="_error")

    ok = decoded.filter(F.col("_error").isNull())
    schema = spark_schema_from_contract(contract, entity)
    rows = ok.withColumn("_row", F.from_json(F.col("_after"), schema)).select(
        "topic",
        "partition",
        "offset",
        "key",
        "payload",
        F.col("_row.*"),
        "_cdc_op",
        "_cdc_ts_ms",
    )
    row_columns = [f.name for f in schema.fields]
    try:
        valid, rejected = gate(rows, contract_name)
    except Exception as exc:  # ContractBreach: schema drift is a stream-level reject
        breach = rows.select(
            "topic",
            "partition",
            "offset",
            "key",
            "payload",
            F.lit(f"contract_breach:{type(exc).__name__}").alias("reason_code"),
        )
        quarantine = poison_q.unionByName(_quarantine_rows(breach, source_table, stamp, "reason_code"))
        empty = rows.limit(0).select(
            *row_columns,
            F.lit(None).cast("string").alias(CDC_OP),
            F.lit(None).cast("long").alias(CDC_TS_MS),
        )
        empty = empty.withColumn(INGEST_TS, F.lit(stamp)).withColumn(
            SOURCE_FILE, F.lit(source_table)
        )
        return empty, quarantine

    valid = valid.withColumn(INGEST_TS, F.lit(stamp)).withColumn(
        SOURCE_FILE, F.lit(source_table)
    )
    valid = valid.select(*row_columns, INGEST_TS, SOURCE_FILE, CDC_OP, CDC_TS_MS)
    if "reason_code" not in rejected.columns:
        rejected = rejected.withColumn("reason_code", F.lit("contract_breach"))
    quarantine = poison_q.unionByName(_quarantine_rows(rejected, source_table, stamp, "reason_code"))
    return valid, quarantine


def bronze_path(domain: str, entity: str, lake_root: str | Path | None = None) -> Path:
    root = Path(lake_root) if lake_root is not None else paths.lake_root_from_env()
    return AddressLayout(domain, root).layer_path("bronze", entity)


def bronze_quarantine_path(domain: str, entity: str, lake_root: str | Path | None = None) -> Path:
    return bronze_path(domain, f"{entity}_quarantine", lake_root=lake_root)


def write_bronze_batch(
    valid: DataFrame,
    quarantine: DataFrame,
    *,
    domain: str,
    entity: str,
    batch_id: int,
    app_id: str | None = None,
    lake_root: str | Path | None = None,
) -> None:
    """Append a micro-batch to bronze Delta (CDF) + quarantine, idempotent by batch_id."""
    app = app_id or f"{domain}.{entity}.bronze"
    bronze_txn = {
        "txnAppId": f"{app}.bronze",
        "txnVersion": str(int(batch_id)),
    }
    quarantine_txn = {
        "txnAppId": f"{app}.quarantine",
        "txnVersion": str(int(batch_id)),
    }
    if not valid.isEmpty():
        writers.write_delta(
            valid,
            bronze_path(domain, entity, lake_root=lake_root),
            mode="append",
            change_data_feed=True,
            options=bronze_txn,
        )
    if not quarantine.isEmpty():
        writers.write_delta(
            quarantine,
            bronze_quarantine_path(domain, entity, lake_root=lake_root),
            mode="append",
            change_data_feed=True,
            options=quarantine_txn,
        )


def run_bronze_micro_batch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    contract: dict,
    domain: str,
    entity: str,
    contract_name: str,
    gate: Callable[[DataFrame, str], tuple[DataFrame, DataFrame]],
    now: datetime | None = None,
    lake_root: str | Path | None = None,
    app_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Shell for `foreachBatch`: split one CDC batch and append to bronze/quarantine."""
    valid, quarantine = split_cdc_batch(
        batch_df,
        contract=contract,
        domain=domain,
        entity=entity,
        contract_name=contract_name,
        gate=gate,
        now=now,
    )
    valid = valid.cache()
    quarantine = quarantine.cache()
    write_bronze_batch(
        valid,
        quarantine,
        domain=domain,
        entity=entity,
        batch_id=batch_id,
        app_id=app_id,
        lake_root=lake_root,
    )
    return valid, quarantine


def stream_bronze(
    spark: SparkSession,
    *,
    domain: str,
    entity: str,
    contract: dict,
    contract_name: str,
    gate: Callable[[DataFrame, str], tuple[DataFrame, DataFrame]],
    checkpoint_dir: str | Path,
    lake_root: str | Path | None = None,
    bootstrap: str = "localhost:9092",
    topic: str | None = None,
    trigger: str = BRONZE_TRIGGER,
    available_now: bool = False,
    starting_offsets: str = "earliest",
):
    """Spark Structured Streaming Kafka → bronze micro-batch job (5-minute trigger)."""
    source_topic = topic or topic_name(domain, entity)
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", source_topic)
        .option("startingOffsets", starting_offsets)
        .load()
    )
    writer = stream.writeStream.foreachBatch(
        lambda batch_df, batch_id: run_bronze_micro_batch(
            batch_df,
            batch_id,
            contract=contract,
            domain=domain,
            entity=entity,
            contract_name=contract_name,
            gate=gate,
            lake_root=lake_root,
            app_id=f"{domain}.{entity}.bronze-stream",
        )
    ).option("checkpointLocation", str(checkpoint_dir)).queryName(f"{domain}.{entity}.bronze")
    if available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=trigger).start()
