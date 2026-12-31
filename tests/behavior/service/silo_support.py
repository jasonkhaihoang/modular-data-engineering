"""Shared helpers for Silo-backed service tests."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from data_platform.io.object_store import S3ObjectStore

REPO = Path(__file__).resolve().parents[3]


def require_silo() -> None:
    if not os.environ.get("S3_ENDPOINT_URL") or not os.environ.get("S3_ACCESS_KEY_ID"):
        pytest.skip("service-backed Silo tests require the S3/Silo environment")
    if not str(os.environ.get("LAKE_ROOT", "s3a://lake")).startswith("s3"):
        pytest.skip("service-backed Silo tests require LAKE_ROOT=s3a://...")


def cli_env(lake_root: str) -> dict[str, str]:
    env = dict(os.environ)
    env["LAKE_ROOT"] = lake_root
    env.pop("STREAMING_HEALTH_DIR", None)
    pythonpath = env.get("PYTHONPATH", "")
    src = str(REPO / "src")
    env["PYTHONPATH"] = src if not pythonpath else f"{src}{os.pathsep}{pythonpath}"
    return env


def object_store() -> S3ObjectStore:
    return S3ObjectStore.from_env()
