"""AC-10/AC-11/AC-34, TC-96/TC-98: service-backed Airflow runtime and ingest DAG.

Exercises the running Compose Airflow scheduler container: resolves the
configured Silo lake root and STS config, writes/reads a Silo object, reaches
Unity Catalog, and imports the shipping batch-transform DAG with the configured
catalog URL. Also runs the real `shipping_batch_ingest` task on a throwaway lake
prefix and catalog. Skips cleanly when Airflow is not running.
"""

from __future__ import annotations

import json
import os
import subprocess
import urllib.error
import urllib.request
import uuid

import pytest

from data_platform.io import uc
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

LAND_REFERENCE_SCRIPT = r"""
import os

from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").getOrCreate()
rows = [
    ("SGSIN", 2024, 1, 95.0, "2024-01-01T00:00:00"),
    ("NLRTM", 2024, 2, 90.0, "2024-01-02T00:00:00"),
    ("SGSIN", 2025, 3, 88.0, "not-a-timestamp"),
]
spark.createDataFrame(rows, "locode string, year int, rank int, score double, updated_at string") \
    .write.parquet(os.environ["REFERENCE_ROOT"] + "/cppi")
"""

READ_BRONZE_SCRIPT = r"""
import json

from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.paths import lake_root_from_env
from data_platform.io.spark import get_spark

store = DeltaStore(get_spark("airflow-ingest-probe"), AddressLayout("shipping", lake_root_from_env()))
result = {
    "bronze": sorted(r["locode"] for r in store.read("bronze_cppi").collect()),
    "quarantine": sorted(r["reason_code"] for r in store.read("bronze_cppi_quarantine").collect()),
}
print("AIRFLOW_INGEST=" + json.dumps(result))
"""

UC_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")


def _airflow_exec(
    *command: str, env: dict[str, str], timeout: int
) -> subprocess.CompletedProcess[str]:
    flags = [flag for key, value in env.items() for flag in ("-e", f"{key}={value}")]
    return subprocess.run(
        [*COMPOSE, "exec", "-T", *flags, "airflow-scheduler", *command],
        cwd=REPO,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _uc_up() -> bool:
    try:
        with urllib.request.urlopen(
            UC_URL.rstrip("/") + "/api/2.1/unity-catalog/catalogs", timeout=3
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
    result = _airflow_exec(
        "python", "-c", PROBE_SCRIPT, env={"AIRFLOW_SILO_PROBE_URI": probe_uri}, timeout=120
    )
    assert result.returncode == 0, result.stdout + "\n" + result.stderr
    assert "AIRFLOW_SILO_OK=" in result.stdout
    assert object_store().get_text(probe_uri) == "airflow-silo-probe"


@pytest.mark.tc("TC-98")
def test_ingest_dag_lands_reference_in_bronze():
    """TC-98: the Airflow task ingests landed Parquet, quarantines bad rows, registers in UC."""
    _require_airflow()
    probe = uuid.uuid4().hex[:12]
    # A unique ENV gives the run its own `shipping_<env>` catalog.
    env = {
        "ENV": f"probe{probe}",
        "LAKE_ROOT": f"s3a://lake/_service_airflow_ingest/{probe}",
        "REFERENCE_ROOT": f"/tmp/airflow-ingest-{probe}",
    }
    catalog = uc.catalog_name("shipping", env["ENV"])

    def run(*command: str) -> str:
        result = _airflow_exec(*command, env=env, timeout=420)
        output = result.stdout + "\n" + result.stderr
        assert result.returncode == 0, output[-6000:]
        return result.stdout

    try:
        run("python", "-c", LAND_REFERENCE_SCRIPT)
        run("airflow", "tasks", "test", "shipping_batch_ingest", "batch_ingest", "2026-01-01")

        stdout = run("python", "-c", READ_BRONZE_SCRIPT)
        line = next(x for x in stdout.splitlines() if x.startswith("AIRFLOW_INGEST="))
        assert json.loads(line.removeprefix("AIRFLOW_INGEST=")) == {
            "bronze": ["NLRTM", "SGSIN"],
            "quarantine": ["bad_watermark"],
        }
        assert uc.ensure_table_exists(UC_URL, f"{catalog}.bronze.cppi")
    finally:
        _airflow_exec("rm", "-rf", env["REFERENCE_ROOT"], env={}, timeout=30)
        request = urllib.request.Request(
            f"{UC_URL.rstrip('/')}/api/2.1/unity-catalog/catalogs/{catalog}?force=true",
            method="DELETE",
        )
        try:
            urllib.request.urlopen(request, timeout=30).close()
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
