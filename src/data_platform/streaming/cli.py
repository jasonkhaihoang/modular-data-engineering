"""Streaming job CLI: CDC Kafka → bronze, and Delta CDF → native Iceberg RT products.

Examples::

    # One micro-batch of Kafka Avro CDC into bronze + quarantine (availableNow)
    PYTHONPATH=src python -m data_platform.streaming.cli bronze \
        --domain <domain> --entity <entity> --available-now \
        --bootstrap localhost:9092 --lake-root data/lake

    # One Delta CDF delta window into a native Iceberg RT gold table via UC Iceberg REST
    PYTHONPATH=src python -m data_platform.streaming.cli rt \
        --domain <domain> --product <rt-product> --available-now \
        --rest-uri http://localhost:8082/api/2.1/unity-catalog/iceberg \
        --warehouse <domain>_dev
"""

from __future__ import annotations

import argparse
import json
import os
from importlib import import_module
from pathlib import Path

from data_platform.domain_binding import available_domains, load_binding
from data_platform.io import paths, storage
from data_platform.io.delta_store import DeltaStore, delta_exists
from data_platform.io.layout import AddressLayout
from data_platform.io.object_store import ObjectStore, S3ObjectStore
from data_platform.io.spark import KAFKA_SPARK_PACKAGE, get_spark
from data_platform.streaming import health
from data_platform.streaming.iceberg import ICEBERG_SPARK_PACKAGE, catalog_conf
from data_platform.streaming.iceberg_rt_sink import IcebergRtSink
from data_platform.streaming.ingest import BRONZE_TRIGGER, stream_bronze
from data_platform.streaming.rt import stream_rt


def _bindings(domain: str):
    """Resolve a domain's CDC/streaming bindings dynamically (platform imports no domain)."""
    binding = load_binding(domain)
    check = import_module(f"{binding.domain}.contracts.check")
    return (
        binding.source_contract,
        dict(binding.topics),
        check.enforce_source,
        check.load_contract,
        dict(binding.rt_products),
    )


def _resolve_product(products: dict, name: str):
    if name in products:
        return products[name]
    for product in products.values():
        if product.entity == name or product.entity == f"{name}_rt" or product.entity == name.removesuffix("_rt"):
            return product
    raise ValueError(f"unknown RT product {name!r}; choose from {sorted(products)}")


def _lake_root(args) -> str | Path:
    lake_root = getattr(args, "lake_root", None)
    return paths.normalize_root(lake_root) if lake_root else paths.lake_root_from_env()


def _object_store_for(directory: str | Path) -> ObjectStore | None:
    return S3ObjectStore.from_env() if storage.is_remote_path(directory) else None


def _checkpoint_root(args, domain: str, root: str | Path) -> str | Path:
    configured = getattr(args, "checkpoint_root", None) or getattr(args, "checkpoint", None)
    if configured:
        return paths.normalize_root(configured)
    return _default_checkpoint_root(domain, root)


def run_bronze_job(args) -> dict:
    contract_name, topics, gate, load_contract, _products = _bindings(args.domain)
    if args.entity not in topics:
        raise ValueError(f"unknown CDC entity {args.entity!r}; choose from {sorted(topics)}")
    root = _lake_root(args)
    layout = AddressLayout(args.domain, root)
    checkpoint = storage.join_path(
        _checkpoint_root(args, args.domain, root), f"{args.entity}-bronze"
    )
    spark = get_spark(
        f"mde-streaming-bronze-{args.domain}-{args.entity}",
        extra_packages=[KAFKA_SPARK_PACKAGE],
        extra_conf={"spark.sql.session.timeZone": "UTC"},
    )
    try:
        store = DeltaStore(spark, layout)
        query = stream_bronze(
            spark,
            store=store,
            domain=args.domain,
            entity=args.entity,
            contract=load_contract(contract_name),
            contract_name=contract_name,
            gate=gate,
            checkpoint_dir=checkpoint,
            bootstrap=args.bootstrap,
            trigger=args.trigger,
            available_now=args.available_now,
            starting_offsets=args.starting_offsets,
        )
        query.awaitTermination(args.timeout)
        bronze = layout.layer_path("bronze", args.entity)
        quarantine = layout.layer_path("bronze", f"{args.entity}_quarantine")
        result = {
            "domain": args.domain,
            "entity": args.entity,
            "topic": topics[args.entity].name,
            "checkpoint": str(checkpoint),
            "bronze_rows": spark.read.format("delta").load(str(bronze)).count()
            if delta_exists(spark, bronze)
            else 0,
            "quarantine_rows": spark.read.format("delta").load(str(quarantine)).count()
            if delta_exists(spark, quarantine)
            else 0,
        }
        return result
    finally:
        spark.stop()


def run_rt_job(args) -> dict:
    _source_contract, _topics, _gate, _load, products = _bindings(args.domain)
    product = _resolve_product(products, args.product)
    warehouse = args.warehouse or load_binding(args.domain).catalog_name(
        os.environ.get("ENV", "dev")
    )
    root = _lake_root(args)
    layout = AddressLayout(args.domain, root)
    checkpoint_root = _checkpoint_root(args, args.domain, root)
    object_store = _object_store_for(checkpoint_root)
    conf = catalog_conf(
        alias=args.catalog,
        rest_uri_value=args.rest_uri,
        warehouse=warehouse,
        catalog_url=args.catalog_url,
    )
    # Same UTC session timezone as dbt / the Thrift Server so RT month grains
    # match the batch gold products.
    conf["spark.sql.session.timeZone"] = "UTC"
    spark = get_spark(
        f"mde-streaming-rt-{args.domain}-{product.entity}",
        catalog_url=args.catalog_url,
        catalog=warehouse,
        extra_packages=[ICEBERG_SPARK_PACKAGE],
        extra_conf=conf,
    )
    try:
        sink = IcebergRtSink(catalog=args.catalog, namespace="gold")
        checkpoint = storage.join_path(checkpoint_root, f"{product.entity}-rt")
        query = stream_rt(
            spark,
            product,
            sink=sink,
            checkpoint_dir=checkpoint,
            available_now=args.available_now,
            starting_version=args.starting_version,
            trigger_minutes=args.trigger_minutes,
            source_catalog=args.source_catalog or (warehouse if args.catalog_url else None),
            layout=layout,
            object_store=object_store,
        )
        query.awaitTermination(args.timeout)
        table = sink.table_name(product)
        return {
            "domain": args.domain,
            "product": product.name,
            "table": table,
            "catalog_type": "iceberg-rest",
            "rest_uri": conf[f"spark.sql.catalog.{args.catalog}.uri"],
            "warehouse": warehouse,
            "trigger": product.trigger_spec,
            "checkpoint": str(checkpoint),
            "rows": spark.table(table).count(),
        }
    finally:
        spark.stop()


def _service_job_name(domain: str, mode: str) -> str:
    return f"{domain}_stream_{mode}"


def _default_checkpoint_root(domain: str, lake_root: str | Path) -> str | Path:
    return storage.join_path(lake_root, domain, "_streaming", "checkpoints")


def _await_service_queries(spark, queries) -> None:
    spark.streams.awaitAnyTermination()
    failed = [q.name for q in queries if q.isActive is False and q.exception() is not None]
    if failed:
        raise RuntimeError(f"streaming queries failed: {failed}")
    stopped = [q.name for q in queries if not q.isActive]
    if stopped:
        raise RuntimeError(f"streaming queries stopped unexpectedly: {stopped}")


def run_ingest_service(args) -> dict:
    """Long-running `<domain>_stream_ingest` service: all domain CDC entities → bronze."""
    contract_name, topics, gate, load_contract, _products = _bindings(args.domain)
    job = _service_job_name(args.domain, "ingest")
    spark = get_spark(
        f"mde-{job}",
        extra_packages=[KAFKA_SPARK_PACKAGE],
        extra_conf={
            "spark.sql.session.timeZone": "UTC",
            "spark.sql.streaming.stopGracefullyOnShutdown": "true",
        },
    )
    heartbeat = health.Heartbeat(
        job,
        domain=args.domain,
        mode="ingest",
        interval=args.heartbeat_interval,
        store=_object_store_for(health.health_dir()),
    ).start()
    root = _lake_root(args)
    checkpoint_root = _checkpoint_root(args, args.domain, root)
    queries = []
    try:
        store = DeltaStore(spark, AddressLayout(args.domain, root))
        for entity in sorted(topics):
            checkpoint = storage.join_path(checkpoint_root, f"{entity}-bronze")
            queries.append(
                stream_bronze(
                    spark,
                    store=store,
                    domain=args.domain,
                    entity=entity,
                    contract=load_contract(contract_name),
                    contract_name=contract_name,
                    gate=gate,
                    checkpoint_dir=checkpoint,
                    bootstrap=args.bootstrap,
                    trigger=args.trigger,
                    available_now=args.available_now,
                    starting_offsets=args.starting_offsets,
                )
            )
        names = [query.name for query in queries]
        heartbeat.update(queries=names, checkpoint_root=str(checkpoint_root))
        if args.available_now:
            for query in queries:
                query.awaitTermination(args.timeout)
        else:
            _await_service_queries(spark, queries)
        heartbeat.stop(status="stopped")
        return {
            "job": job,
            "domain": args.domain,
            "mode": "ingest",
            "queries": names,
            "checkpoint_root": str(checkpoint_root),
        }
    except Exception as exc:
        heartbeat.stop(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        spark.stop()


def run_transform_service(args) -> dict:
    """Long-running `<domain>_stream_transform` service: all domain CDF → *_rt products."""
    _source_contract, _topics, _gate, _load, products = _bindings(args.domain)
    job = _service_job_name(args.domain, "transform")
    warehouse = args.warehouse or load_binding(args.domain).catalog_name(
        os.environ.get("ENV", "dev")
    )
    conf = catalog_conf(
        alias=args.catalog,
        rest_uri_value=args.rest_uri,
        warehouse=warehouse,
        catalog_url=args.catalog_url,
    )
    conf["spark.sql.session.timeZone"] = "UTC"
    conf["spark.sql.streaming.stopGracefullyOnShutdown"] = "true"
    spark = get_spark(
        f"mde-{job}",
        catalog_url=args.catalog_url,
        catalog=warehouse,
        extra_packages=[ICEBERG_SPARK_PACKAGE],
        extra_conf=conf,
    )
    heartbeat = health.Heartbeat(
        job,
        domain=args.domain,
        mode="transform",
        interval=args.heartbeat_interval,
        store=_object_store_for(health.health_dir()),
    ).start()
    root = _lake_root(args)
    checkpoint_root = _checkpoint_root(args, args.domain, root)
    object_store = _object_store_for(checkpoint_root)
    layout = AddressLayout(args.domain, root)
    sink = IcebergRtSink(catalog=args.catalog, namespace="gold")
    queries = []
    try:
        for name in sorted(products):
            product = products[name]
            checkpoint = storage.join_path(checkpoint_root, f"{product.entity}-rt")
            queries.append(
                stream_rt(
                    spark,
                    product,
                    sink=sink,
                    checkpoint_dir=checkpoint,
                    available_now=args.available_now,
                    starting_version=args.starting_version,
                    trigger_minutes=args.trigger_minutes,
                    source_catalog=args.source_catalog or warehouse,
                    layout=layout,
                    object_store=object_store,
                )
            )
        names = [query.name for query in queries]
        heartbeat.update(queries=names, checkpoint_root=str(checkpoint_root))
        if args.available_now:
            for query in queries:
                query.awaitTermination(args.timeout)
        else:
            _await_service_queries(spark, queries)
        heartbeat.stop(status="stopped")
        tables = {
            name: sink.table_name(products[name]) for name in sorted(products)
        }
        return {
            "job": job,
            "domain": args.domain,
            "mode": "transform",
            "queries": names,
            "checkpoint_root": str(checkpoint_root),
            "products": sorted(products),
            "tables": tables,
            "rows": {name: spark.table(table).count() for name, table in tables.items()},
        }
    except Exception as exc:
        heartbeat.stop(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="data_platform.streaming.cli")
    sub = parser.add_subparsers(dest="command", required=True)

    bronze = sub.add_parser("bronze", help="Kafka Avro CDC → bronze Delta (CDF) + quarantine")
    bronze.add_argument("--domain", choices=available_domains(), required=True)
    bronze.add_argument("--entity", required=True)
    bronze.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    bronze.add_argument("--checkpoint", default=None)
    bronze.add_argument("--lake-root", default=None)
    bronze.add_argument("--trigger", default=BRONZE_TRIGGER)
    bronze.add_argument("--available-now", action="store_true")
    bronze.add_argument("--starting-offsets", default="earliest")
    bronze.add_argument("--timeout", type=float, default=600.0)
    bronze.set_defaults(func=run_bronze_job)

    rt = sub.add_parser("rt", help="Delta CDF → native Iceberg *_rt product via UC Iceberg REST")
    rt.add_argument("--domain", choices=available_domains(), required=True)
    rt.add_argument("--product", required=True)
    rt.add_argument("--lake-root", default=None)
    rt.add_argument("--checkpoint", default=None)
    rt.add_argument("--catalog", default="uc_iceberg")
    rt.add_argument(
        "--rest-uri",
        default=os.environ.get(
            "UC_ICEBERG_REST_URI",
            "http://localhost:8082/api/2.1/unity-catalog/iceberg",
        ),
    )
    rt.add_argument("--catalog-url", default=os.environ.get("UNITY_CATALOG_URL"))
    rt.add_argument("--warehouse", default=None)
    rt.add_argument("--source-catalog", default=os.environ.get("UC_CATALOG"))
    rt.add_argument("--trigger-minutes", type=int, default=None)
    rt.add_argument("--starting-version", type=int, default=None)
    rt.add_argument("--available-now", action="store_true")
    rt.add_argument("--timeout", type=float, default=600.0)
    rt.set_defaults(func=run_rt_job)

    ingest = sub.add_parser(
        "ingest", help="continuous/one-shot <domain>_stream_ingest service (all CDC entities)"
    )
    ingest.add_argument("--domain", choices=available_domains(), required=True)
    ingest.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    ingest.add_argument("--checkpoint-root", default=None)
    ingest.add_argument("--lake-root", default=None)
    ingest.add_argument("--trigger", default=BRONZE_TRIGGER)
    ingest.add_argument("--available-now", action="store_true")
    ingest.add_argument("--starting-offsets", default="earliest")
    ingest.add_argument("--timeout", type=float, default=600.0)
    ingest.add_argument("--heartbeat-interval", type=float, default=15.0)
    ingest.set_defaults(func=run_ingest_service)

    transform = sub.add_parser(
        "transform", help="continuous/one-shot <domain>_stream_transform service (all RT products)"
    )
    transform.add_argument("--domain", choices=available_domains(), required=True)
    transform.add_argument("--lake-root", default=None)
    transform.add_argument("--checkpoint-root", default=None)
    transform.add_argument("--catalog", default="uc_iceberg")
    transform.add_argument(
        "--rest-uri",
        default=os.environ.get(
            "UC_ICEBERG_REST_URI",
            "http://localhost:8082/api/2.1/unity-catalog/iceberg",
        ),
    )
    transform.add_argument("--catalog-url", default=os.environ.get("UNITY_CATALOG_URL"))
    transform.add_argument("--warehouse", default=None)
    transform.add_argument("--source-catalog", default=None)
    transform.add_argument("--trigger-minutes", type=int, default=None)
    transform.add_argument("--starting-version", type=int, default=None)
    transform.add_argument("--available-now", action="store_true")
    transform.add_argument("--timeout", type=float, default=600.0)
    transform.add_argument("--heartbeat-interval", type=float, default=15.0)
    transform.set_defaults(func=run_transform_service)
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    result = args.func(args)
    print("STREAM_RESULT=" + json.dumps(result))


if __name__ == "__main__":
    main()
