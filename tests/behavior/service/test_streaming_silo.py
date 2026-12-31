"""AC-23, AC-34, TC-95: service-backed RT transform on Silo with checkpoint, health and Trino read.

Runs `data_platform.streaming.cli transform` against the real Silo lake, Unity
Catalog Iceberg REST and Trino for both domain RT products. Skips cleanly when
services or seeded silver are unavailable. Non-service streaming tests keep
temporary local Delta roots.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
import uuid

import pytest

from data_platform.io import trino, uc
from data_platform.streaming import health

from silo_support import REPO, cli_env, object_store, require_silo

pytestmark = pytest.mark.service

UNITY_CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
REST_URI = f"{UNITY_CATALOG_URL}/api/2.1/unity-catalog/iceberg"


def _up(url: str, path: str) -> bool:
    try:
        with urllib.request.urlopen(url.rstrip("/") + path, timeout=3):
            return True
    except Exception:
        return False


def _seeded_silver(catalog: str, entity: str) -> bool:
    try:
        uc.get_table(UNITY_CATALOG_URL, f"{catalog}.silver.{entity}")
    except Exception:
        return False
    return True


def _run_transform(domain: str, warehouse: str, lake_root: str) -> dict:
    command = [
        sys.executable,
        "-m",
        "data_platform.streaming.cli",
        "transform",
        "--domain",
        domain,
        "--warehouse",
        warehouse,
        "--catalog-url",
        UNITY_CATALOG_URL,
        "--rest-uri",
        REST_URI,
        "--available-now",
        "--timeout",
        "300",
    ]
    result = subprocess.run(
        command,
        cwd=REPO,
        env=cli_env(lake_root),
        capture_output=True,
        text=True,
        timeout=420,
    )
    assert result.returncode == 0, result.stdout + "\n" + result.stderr
    lines = [line for line in result.stdout.splitlines() if line.startswith("STREAM_RESULT=")]
    assert lines, result.stdout + "\n" + result.stderr
    return json.loads(lines[-1].removeprefix("STREAM_RESULT="))


def _trino_count(table: str, *, timeout: float = 60.0) -> int:
    deadline = time.time() + timeout
    last: Exception | None = None
    while time.time() < deadline:
        try:
            rows = trino.query(f"SELECT count(*) FROM {table}", TRINO_URL)
            return int(rows[0][0])
        except Exception as exc:
            last = exc
            time.sleep(1.0)
    raise AssertionError(f"{table} not readable through Trino: {last}")


def _require_services() -> None:
    require_silo()
    if not _up(UNITY_CATALOG_URL, "/api/2.1/unity-catalog/catalogs"):
        pytest.skip("Unity Catalog not reachable at " + UNITY_CATALOG_URL)
    if not _up(TRINO_URL, "/v1/info"):
        pytest.skip("Trino not reachable at " + TRINO_URL)


def _run_rt_case(
    *,
    domain: str,
    warehouse: str,
    silver_entity: str,
    product: str,
    product_entity: str,
    job: str,
    restart: bool,
) -> None:
    _require_services()
    if not _seeded_silver(warehouse, silver_entity):
        pytest.skip(
            f"seeded {warehouse}.silver.{silver_entity} missing — run `make demo-{domain}` first"
        )
    probe = f"s3a://lake/_service_stream_silo/{uuid.uuid4().hex}"
    checkpoint = f"{probe}/{domain}/_streaming/checkpoints/{product_entity}-rt"
    health_root = f"{probe}/_ops/streaming"
    health_uri = f"{health_root}/{job}.json"
    store = object_store()
    assert not store.has_entries(checkpoint)

    first = _run_transform(domain, warehouse, probe)
    assert first["checkpoint_root"] == f"{probe}/{domain}/_streaming/checkpoints"
    assert first["products"] == [product]
    assert first["tables"][product] == f"uc_iceberg.gold.{product_entity}"
    assert store.has_entries(checkpoint)
    assert store.exists(health_uri)
    status = health.read_status(job, root=health_root, store=store)
    assert status is not None
    assert status["job"] == job
    assert status["domain"] == domain
    assert status["mode"] == "transform"
    assert status["heartbeat_at"]
    assert status["status"] == "stopped"

    trino_rows = _trino_count(f"{warehouse}.gold.{product_entity}")
    assert trino_rows > 0
    assert first["rows"][product] == trino_rows

    if restart:
        second = _run_transform(domain, warehouse, probe)
        assert second["checkpoint_root"] == first["checkpoint_root"]
        assert second["rows"][product] == trino_rows
        assert _trino_count(f"{warehouse}.gold.{product_entity}") == trino_rows


@pytest.mark.tc("TC-95")
def test_streaming_rt_on_silo_checkpoint_health_and_trino():
    _run_rt_case(
        domain="shipping",
        warehouse="shipping_dev",
        silver_entity="container_events",
        product="gold_port_performance_rt",
        product_entity="port_performance_rt",
        job="shipping_stream_transform",
        restart=True,
    )


@pytest.mark.tc("TC-95")
def test_streaming_finance_rt_on_silo_health_and_trino():
    _run_rt_case(
        domain="finance",
        warehouse="finance_dev",
        silver_entity="presentations",
        product="gold_document_late_presentation_ops_rt",
        product_entity="document_late_presentation_ops_rt",
        job="finance_stream_transform",
        restart=False,
    )
