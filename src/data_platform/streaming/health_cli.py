"""Entrypoint for streaming health status checks and listing."""

from __future__ import annotations

import argparse
import json
import sys

from data_platform.io import storage
from data_platform.io.object_store import ObjectStore, S3ObjectStore
from data_platform.streaming import health


def _store_for(directory: str | object) -> ObjectStore | None:
    return S3ObjectStore.from_env() if storage.is_remote_path(directory) else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="data_platform.streaming.health_cli")
    parser.add_argument("--job", default=None)
    parser.add_argument("--max-age", type=float, default=120.0)
    parser.add_argument("--list", action="store_true")
    args = parser.parse_args(argv)
    store = _store_for(health.health_dir())
    if args.list:
        for job, payload in sorted(health.list_statuses(store=store).items()):
            print(f"{job}: {json.dumps(payload, sort_keys=True)}")
        return 0
    if not args.job:
        parser.error("--job or --list is required")
    payload = health.read_status(args.job, store=store)
    if payload is None:
        print(f"no health status for {args.job}", file=sys.stderr)
        return 1
    if not health.status_is_fresh(payload, args.max_age):
        print(f"stale or unhealthy health status for {args.job}: {payload}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
