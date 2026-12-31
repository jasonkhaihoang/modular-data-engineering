"""AC-10/AC-11/AC-34, TC-96: service-backed Airflow runtime uses Silo lake and UC path.

Exercises the running Compose Airflow scheduler container: resolves the
configured Silo lake root and STS config, writes/reads a Silo object, reaches
Unity Catalog, and imports the shipping batch-transform DAG with the configured
catalog URL. Skips cleanly when Airflow is not running.
"""

from __future__ import annotations

import os
import subprocess
import urllib.request
import uuid

import pytest

from silo_support import REPO, object_store, require_silo

pytestmark = pytest.mark.service

COMPOSE = ["docker", "compose"]

PROBE_SCRIPT = r"""
import importlib.util
import json
import os
import urllib.request

from data_platform.io.object_store import S3ObjectStore
from data_platform.io.paths import lake_root_from_env
from data_platform.io.storage import S3Config

root = str(lake_root_from_env())
assert root.startswith(("s3a://", "s3://")), root
config = S3Config.load()
assert config is not None and config.sts_role_arn.startswith("arn:"), config
uri = os.environ["AIRFLOW_SILO_PROBE_URI"]
store = S3ObjectStore(config)
store.put_text(uri, "airflow-silo-probe")
assert store.get_text(uri) == "airflow-silo-probe"
catalog_url = os.environ.get("UNITY_CATALOG_URL", "")
assert catalog_url, "UNITY_CATALOG_URL is required"
with urllib.request.urlopen(
    catalog_url.rstrip("/") + "/api/2.1/unity-catalog/catalogs", timeout=10
) as response:
    assert response.status == 200
spec = importlib.util.spec_from_file_location(
    "shipping_batch_transform", "/opt/airflow/dags/shipping_batch_transform.py"
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
assert module.CATALOG_URL == catalog_url, (module.CATALOG_URL, catalog_url)
assert module.CATALOG == "shipping_dev", module.CATALOG
print(
    "AIRFLOW_SILO_OK="
    + json.dumps({"lake_root": root, "catalog_url": catalog_url})
)
"""


def _uc_up() -> bool:
    url = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
    try:
        with urllib.request.urlopen(
            url.rstrip("/") + "/api/2.1/unity-catalog/catalogs", timeout=3
        ):
            return True
    except Exception:
        return False


def _silo_up() -> bool:
    try:
        object_store().has_entries("s3://lake/")
        return True
    except Exception:
        return False


def _require_airflow() -> None:
    require_silo()
    if not _uc_up():
        pytest.skip("Unity Catalog not reachable")
    if not _silo_up():
        pytest.skip("Silo not reachable")
    try:
        result = subprocess.run(
            [*COMPOSE, "ps", "-q", "airflow-scheduler"],
            cwd=REPO,
            capture_output=True,
            text=True,
        )
    except FileNotFoundError:
        pytest.skip("docker compose unavailable")
    if result.returncode != 0 or not result.stdout.strip():
        pytest.skip("airflow-scheduler container is not running")
    container = result.stdout.strip().splitlines()[0]
    status = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Status}}", container],
        capture_output=True,
        text=True,
    )
    if status.stdout.strip() != "running":
        pytest.skip("airflow-scheduler container is not running")


@pytest.mark.tc("TC-96")
def test_airflow_runtime_uses_silo_and_uc():
    _require_airflow()
    probe_uri = f"s3a://lake/_service_airflow_silo/{uuid.uuid4().hex}/probe.txt"
    result = subprocess.run(
        [
            *COMPOSE,
            "exec",
            "-T",
            "-e",
            f"AIRFLOW_SILO_PROBE_URI={probe_uri}",
            "airflow-scheduler",
            "python",
            "-c",
            PROBE_SCRIPT,
        ],
        cwd=REPO,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + "\n" + result.stderr
    assert "AIRFLOW_SILO_OK=" in result.stdout
    assert object_store().get_text(probe_uri) == "airflow-silo-probe"
