"""Batch CLI entrypoint shared by domains: wire Spark and the lake, run the steps, map to an exit code.

Each domain's `__main__.py` supplies its binding and steps; the steps themselves
receive what they need and construct no adapters.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import SparkSession

from data_platform import batch
from data_platform.domain_binding import DomainBinding
from data_platform.io import paths, uc
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.spark import get_spark
from data_platform.io.table_store import TableStore
from data_platform.pipeline import run_batch_pipeline
from data_platform.verify import VerifySummary, failure_message


@dataclass(frozen=True)
class BatchSteps:
    """One domain's batch steps; `demo` replaces `ingest` on the seeded demo path."""

    ingest: Callable[[SparkSession, TableStore], object]
    demo: Callable[[SparkSession, TableStore, int, str], object]
    run_silver: Callable[[], None]
    register_silver: Callable[[TableStore], None]
    run_gold: Callable[[TableStore], object]
    run_verify: Callable[[TableStore], VerifySummary]


def run_pipeline(
    binding: DomainBinding, steps: BatchSteps, args: argparse.Namespace
) -> VerifySummary:
    """Run one domain's batch pipeline on the configured lake."""
    catalog = binding.catalog_name(args.env)
    if args.catalog_url:
        uc.ensure_catalog(args.catalog_url, catalog)
    kind = "demo" if args.demo else "pipeline"
    spark = get_spark(
        f"{binding.domain}-mart-{kind}", catalog_url=args.catalog_url, catalog=catalog
    )
    try:
        store = DeltaStore(
            spark,
            AddressLayout(binding.domain, paths.lake_root_from_env()),
            env=args.env,
            catalog_url=args.catalog_url,
        )

        def ingest(target: TableStore) -> None:
            if args.demo:
                steps.demo(spark, target, args.seed, args.scale)
            else:
                steps.ingest(spark, target)

        return run_batch_pipeline(
            store,
            ingest=ingest,
            run_silver=steps.run_silver,
            register_silver=steps.register_silver,
            run_gold=steps.run_gold,
            run_verify=steps.run_verify,
        )
    finally:
        spark.stop()
        batch.stop_thrift_server()


def main(
    argv: list[str] | None,
    binding: DomainBinding,
    steps: BatchSteps,
    runner: Callable[[DomainBinding, BatchSteps, argparse.Namespace], VerifySummary] = run_pipeline,
) -> int:
    parser = argparse.ArgumentParser(prog=f"{binding.domain}-mart")
    parser.add_argument("--demo", action="store_true", help="local/test seeded demo path")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--scale", choices=["tiny", "small"], default="tiny")
    parser.add_argument("--catalog-url", default=os.environ.get("UNITY_CATALOG_URL"))
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    message = failure_message(runner(binding, steps, parser.parse_args(argv)))
    if message:
        print(message, file=sys.stderr)
        return 1
    return 0
