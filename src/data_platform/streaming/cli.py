"""Streaming job CLI: CDC Kafka → bronze, and Delta CDF → native Iceberg RT products.

Examples::

    # One micro-batch of Kafka Avro CDC into bronze + quarantine (availableNow)
    PYTHONPATH=src python -m data_platform.streaming.cli bronze \
        --domain shipping --entity container_events --available-now \
        --bootstrap localhost:9092 --lake-root data/lake

    # One Delta CDF delta window into a native Iceberg RT gold table via UC Iceberg REST
    PYTHONPATH=src python -m data_platform.streaming.cli rt \
        --domain shipping --product gold_port_performance_rt --available-now \
        --rest-uri http://localhost:8082/api/2.1/unity-catalog/iceberg \
        --warehouse shipping_dev
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from data_platform.io import paths
from data_platform.io.spark import KAFKA_SPARK_PACKAGE, get_spark
from data_platform.io.store import DeltaStore
from data_platform.streaming.iceberg import ICEBERG_SPARK_PACKAGE, catalog_conf
from data_platform.streaming.ingest import BRONZE_TRIGGER, stream_bronze
from data_platform.streaming.rt import IcebergRtSink, stream_rt


def _bindings(domain: str):
    if domain == "shipping":
        from shipping.cdc import SOURCE_CONTRACT, TOPICS
        from shipping.contracts.check import enforce_source, load_contract
        from shipping.streaming import PRODUCTS
    elif domain == "finance":
        from finance.cdc import SOURCE_CONTRACT, TOPICS
        from finance.contracts.check import enforce_source, load_contract
        from finance.streaming import PRODUCTS
    else:
        raise ValueError(f"unknown domain: {domain}")
    return SOURCE_CONTRACT, TOPICS, enforce_source, load_contract, PRODUCTS


def _resolve_product(products: dict, name: str):
    if name in products:
        return products[name]
    for product in products.values():
        if product.entity == name or product.entity == f"{name}_rt" or product.entity == name.removesuffix("_rt"):
            return product
    raise ValueError(f"unknown RT product {name!r}; choose from {sorted(products)}")


def _apply_lake_root(lake_root: str | None) -> None:
    if lake_root:
        paths.LAKE_ROOT = Path(lake_root)
        os.environ["LAKE_ROOT"] = str(lake_root)


def run_bronze_job(args) -> dict:
    contract_name, topics, gate, load_contract, _products = _bindings(args.domain)
    if args.entity not in topics:
        raise ValueError(f"unknown CDC entity {args.entity!r}; choose from {sorted(topics)}")
    checkpoint = args.checkpoint or (
        Path(paths.LAKE_ROOT) / args.domain / "_streaming" / "checkpoints" / f"{args.entity}-bronze"
    )
    spark = get_spark(
        f"mde-streaming-bronze-{args.domain}-{args.entity}",
        extra_packages=[KAFKA_SPARK_PACKAGE],
        extra_conf={"spark.sql.session.timeZone": "UTC"},
    )
    try:
        query = stream_bronze(
            spark,
            domain=args.domain,
            entity=args.entity,
            contract=load_contract(contract_name),
            contract_name=contract_name,
            gate=gate,
            checkpoint_dir=checkpoint,
            lake_root=args.lake_root,
            bootstrap=args.bootstrap,
            trigger=args.trigger,
            available_now=args.available_now,
            starting_offsets=args.starting_offsets,
        )
        query.awaitTermination(args.timeout)
        bronze = Path(paths.LAKE_ROOT) / args.domain / "bronze" / args.entity
        quarantine = Path(paths.LAKE_ROOT) / args.domain / "bronze" / f"{args.entity}_quarantine"
        result = {
            "domain": args.domain,
            "entity": args.entity,
            "topic": topics[args.entity].name,
            "checkpoint": str(checkpoint),
            "bronze_rows": spark.read.format("delta").load(str(bronze)).count()
            if (bronze / "_delta_log").exists()
            else 0,
            "quarantine_rows": spark.read.format("delta").load(str(quarantine)).count()
            if (quarantine / "_delta_log").exists()
            else 0,
        }
        return result
    finally:
        spark.stop()


def run_rt_job(args) -> dict:
    _source_contract, _topics, _gate, _load, products = _bindings(args.domain)
    product = _resolve_product(products, args.product)
    warehouse = args.warehouse or f"{args.domain}_{os.environ.get('ENV', 'dev')}"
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
        extra_packages=[ICEBERG_SPARK_PACKAGE],
        extra_conf=conf,
    )
    try:
        store = DeltaStore(spark, domain=args.domain)
        sink = IcebergRtSink(catalog=args.catalog, namespace="gold")
        checkpoint = args.checkpoint or (
            Path(paths.LAKE_ROOT)
            / args.domain
            / "_streaming"
            / "checkpoints"
            / f"{product.entity}-rt"
        )
        query = stream_rt(
            spark,
            product,
            store=store,
            sink=sink,
            checkpoint_dir=checkpoint,
            available_now=args.available_now,
            starting_version=args.starting_version,
            trigger_minutes=args.trigger_minutes,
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="data_platform.streaming.cli")
    sub = parser.add_subparsers(dest="command", required=True)

    bronze = sub.add_parser("bronze", help="Kafka Avro CDC → bronze Delta (CDF) + quarantine")
    bronze.add_argument("--domain", choices=["shipping", "finance"], required=True)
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
    rt.add_argument("--domain", choices=["shipping", "finance"], required=True)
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
    rt.add_argument("--trigger-minutes", type=int, default=None)
    rt.add_argument("--starting-version", type=int, default=None)
    rt.add_argument("--available-now", action="store_true")
    rt.add_argument("--timeout", type=float, default=600.0)
    rt.set_defaults(func=run_rt_job)
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    _apply_lake_root(getattr(args, "lake_root", None))
    result = args.func(args)
    print("STREAM_RESULT=" + json.dumps(result))


if __name__ == "__main__":
    main()
