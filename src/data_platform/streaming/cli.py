"""Streaming entrypoint: wire Spark, stores and sinks for the jobs in `streaming.jobs`.

CDC Kafka → bronze, and Delta CDF → native Iceberg RT products.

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
import signal
import sys
from collections.abc import Callable
from importlib import import_module
from pathlib import Path

from data_platform.auth import UC_TOKEN
from data_platform.domain_binding import available_domains, load_binding
from data_platform.io import paths, storage
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.object_store import ObjectStore, S3ObjectStore
from data_platform.io.spark import KAFKA_SPARK_PACKAGE, get_spark
from data_platform.io.table_store import TableStore
from data_platform.streaming import health, jobs
from data_platform.streaming.iceberg import (
    DEFAULT_REST_URI,
    ICEBERG_SPARK_PACKAGE,
    catalog_conf,
    rest_uri,
)
from data_platform.streaming.iceberg_rt_sink import IcebergRtSink
from data_platform.streaming.ingest import BRONZE_TRIGGER
from data_platform.streaming.jobs import SourceContract
from data_platform.streaming.rt import validate_trigger_minutes

UTC_CONF = {"spark.sql.session.timeZone": "UTC"}
GRACEFUL_STOP_CONF = {"spark.sql.streaming.stopGracefullyOnShutdown": "true"}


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


def _default_checkpoint_root(domain: str, lake_root: str | Path) -> str | Path:
    return storage.join_path(lake_root, domain, "_streaming", "checkpoints")


def _source_contract(domain: str) -> SourceContract:
    name, _topics, gate, load_contract, _products = _bindings(domain)
    return SourceContract(name=name, content=load_contract(name), gate=gate)


def _ingest_options(args) -> dict:
    return {
        "domain": args.domain,
        "contract": _source_contract(args.domain),
        "bootstrap": args.bootstrap,
        "trigger": args.trigger,
        "available_now": args.available_now,
        "starting_offsets": args.starting_offsets,
    }


def _transform_options(args) -> dict:
    return {
        "available_now": args.available_now,
        "starting_version": args.starting_version,
        "trigger_minutes": args.trigger_minutes,
    }


def _warehouse(args) -> str:
    env = os.environ.get("ENV", "dev")
    return args.warehouse or load_binding(args.domain).catalog_name(env)


def _iceberg_spark(args, app_name: str, warehouse: str, extra_conf: dict[str, str]):
    conf = catalog_conf(
        alias=args.catalog,
        rest_uri_value=args.rest_uri,
        warehouse=warehouse,
        token=os.environ.get(UC_TOKEN, ""),
        catalog_url=args.catalog_url,
    )
    return get_spark(
        app_name,
        catalog_url=args.catalog_url,
        catalog=warehouse,
        extra_packages=[ICEBERG_SPARK_PACKAGE],
        # Same UTC session timezone as dbt / the Thrift Server so RT month grains
        # match the batch gold products.
        extra_conf={**conf, **UTC_CONF, **extra_conf},
    )


def _heartbeat(args, job: str, mode: str) -> health.Heartbeat:
    return health.Heartbeat(
        job,
        domain=args.domain,
        mode=mode,
        interval=args.heartbeat_interval,
        store=_object_store_for(health.health_dir()),
    ).start()


def _rows(store: TableStore, table: str) -> int:
    return store.read(table).count() if store.exists(table) else 0


def run_bronze_job(args) -> dict:
    topics = _bindings(args.domain)[1]
    if args.entity not in topics:
        raise ValueError(f"unknown CDC entity {args.entity!r}; choose from {sorted(topics)}")
    root = _lake_root(args)
    checkpoint_root = _checkpoint_root(args, args.domain, root)
    spark = get_spark(
        f"mde-streaming-bronze-{args.domain}-{args.entity}",
        extra_packages=[KAFKA_SPARK_PACKAGE],
        extra_conf=UTC_CONF,
    )
    try:
        store = DeltaStore(spark, AddressLayout(args.domain, root))
        [query] = jobs.start_ingest(
            spark,
            store,
            entities=[args.entity],
            mistakes=[],
            checkpoint_root=checkpoint_root,
            **_ingest_options(args),
        )
        query.awaitTermination(args.timeout)
        return {
            "domain": args.domain,
            "entity": args.entity,
            "topic": topics[args.entity].name,
            "checkpoint": str(jobs.bronze_checkpoint(checkpoint_root, args.entity)),
            "bronze_rows": _rows(store, f"bronze_{args.entity}"),
            "quarantine_rows": _rows(store, f"bronze_{args.entity}_quarantine"),
        }
    finally:
        spark.stop()


def run_rt_job(args) -> dict:
    product = _resolve_product(_bindings(args.domain)[4], args.product)
    warehouse = _warehouse(args)
    root = _lake_root(args)
    checkpoint_root = _checkpoint_root(args, args.domain, root)
    object_store = _object_store_for(checkpoint_root)
    spark = _iceberg_spark(args, f"mde-streaming-rt-{args.domain}-{product.entity}", warehouse, {})
    try:
        sink = IcebergRtSink(catalog=args.catalog, namespace="gold")
        [query] = jobs.start_transform(
            spark,
            sink,
            products=[product],
            layout=AddressLayout(args.domain, root),
            checkpoint_root=checkpoint_root,
            object_store=object_store,
            source_catalog=args.source_catalog or (warehouse if args.catalog_url else None),
            **_transform_options(args),
        )
        query.awaitTermination(args.timeout)
        table = sink.table_name(product)
        return {
            "domain": args.domain,
            "product": product.name,
            "table": table,
            "catalog_type": "iceberg-rest",
            "rest_uri": rest_uri(args.catalog_url, args.rest_uri),
            "warehouse": warehouse,
            "trigger": product.trigger_spec,
            "checkpoint": str(jobs.rt_checkpoint(checkpoint_root, product)),
            "rows": spark.table(table).count(),
        }
    finally:
        spark.stop()


def _service_job_name(domain: str, mode: str) -> str:
    return f"{domain}_stream_{mode}"


def wait_until_stopped() -> None:
    """Wait for SIGTERM (`docker stop`), which a container's main process ignores by default."""
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    while True:
        signal.pause()


def _run_service(args, mode: str, run: Callable[[health.Heartbeat], dict]) -> dict:
    job = _service_job_name(args.domain, mode)
    heartbeat = _heartbeat(args, job, mode)
    result = jobs.supervise(
        heartbeat,
        lambda: run(heartbeat),
        available_now=args.available_now,
        wait=wait_until_stopped,
    )
    return {"job": job, "domain": args.domain, "mode": mode, **result}


def run_ingest_service(args) -> dict:
    """Long-running `<domain>_stream_ingest` service: all domain CDC entities → bronze."""
    return _run_service(args, "ingest", lambda heartbeat: _ingest(args, heartbeat))


def _ingest(args, heartbeat: health.Heartbeat) -> dict:
    with jobs.configuration():
        options = _ingest_options(args)
        entities = sorted(_bindings(args.domain)[1])
    mistakes: list[jobs.ConfigurationError] = []
    spark = get_spark(
        f"mde-{heartbeat.job}",
        extra_packages=[KAFKA_SPARK_PACKAGE],
        extra_conf={**UTC_CONF, **GRACEFUL_STOP_CONF},
    )
    try:
        jobs.check_gates(spark, options["contract"], entities, domain=args.domain)
        root = _lake_root(args)
        checkpoint_root = _checkpoint_root(args, args.domain, root)
        store = DeltaStore(spark, AddressLayout(args.domain, root))
        return jobs.run_service(
            spark,
            heartbeat,
            lambda: jobs.start_ingest(
                spark,
                store,
                entities=entities,
                mistakes=mistakes,
                checkpoint_root=checkpoint_root,
                **options,
            ),
            checkpoint_root=checkpoint_root,
            available_now=args.available_now,
            timeout=args.timeout,
            mistakes=mistakes,
        )
    finally:
        spark.stop()


def run_transform_service(args) -> dict:
    """Long-running `<domain>_stream_transform` service: all domain CDF → *_rt products."""
    return _run_service(args, "transform", lambda heartbeat: _transform(args, heartbeat))


def _transform(args, heartbeat: health.Heartbeat) -> dict:
    with jobs.configuration():
        products = _bindings(args.domain)[4]
        warehouse = _warehouse(args)
        if args.trigger_minutes is not None:
            validate_trigger_minutes(args.trigger_minutes)
    spark = _iceberg_spark(args, f"mde-{heartbeat.job}", warehouse, GRACEFUL_STOP_CONF)
    try:
        root = _lake_root(args)
        checkpoint_root = _checkpoint_root(args, args.domain, root)
        object_store = _object_store_for(checkpoint_root)
        sink = IcebergRtSink(catalog=args.catalog, namespace="gold")
        tables = {name: sink.table_name(products[name]) for name in sorted(products)}
        return jobs.run_service(
            spark,
            heartbeat,
            lambda: jobs.start_transform(
                spark,
                sink,
                products=[products[name] for name in sorted(products)],
                layout=AddressLayout(args.domain, root),
                checkpoint_root=checkpoint_root,
                object_store=object_store,
                source_catalog=args.source_catalog or warehouse,
                **_transform_options(args),
            ),
            checkpoint_root=checkpoint_root,
            available_now=args.available_now,
            timeout=args.timeout,
            mistakes=(),
            report=lambda: {
                "products": sorted(products),
                "tables": tables,
                "rows": {name: spark.table(table).count() for name, table in tables.items()},
            },
        )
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
        default=os.environ.get("UC_ICEBERG_REST_URI", DEFAULT_REST_URI),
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
        default=os.environ.get("UC_ICEBERG_REST_URI", DEFAULT_REST_URI),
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
