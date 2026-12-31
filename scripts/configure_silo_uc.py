#!/usr/bin/env python3
"""Bootstrap the dev/prod Silo S3 credential and external location in Unity Catalog."""

from __future__ import annotations

import argparse
import os
import sys

from data_platform.io import uc
from data_platform.io.storage import S3Config


def _s3_uri(value: str) -> str:
    if value.startswith("s3a://"):
        return "s3://" + value.removeprefix("s3a://")
    return value.rstrip("/")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="configure-silo-uc")
    parser.add_argument(
        "--catalog-url",
        default=os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082"),
    )
    parser.add_argument("--lake-root", default=os.environ.get("LAKE_ROOT", "s3a://lake"))
    parser.add_argument("--credential-name", default="silo_lake")
    parser.add_argument("--location-name", default="silo_lake")
    parser.add_argument("--token", default=os.environ.get("UC_TOKEN"))
    args = parser.parse_args(argv)
    try:
        config = S3Config.load()
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if config is None:
        print("S3_ENDPOINT_URL is not set; skipping Silo UC bootstrap", file=sys.stderr)
        return 0
    lake_url = _s3_uri(args.lake_root)
    uc.ensure_credential(
        args.catalog_url,
        args.credential_name,
        config.uc_credential_payload(),
        token=args.token,
    )
    uc.ensure_external_location(
        args.catalog_url,
        args.location_name,
        lake_url,
        args.credential_name,
        endpoint=config.endpoint_for_uc,
        path_style_access=config.path_style_access,
        token=args.token,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
