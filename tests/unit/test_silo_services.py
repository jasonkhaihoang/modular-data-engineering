"""TC-94/TC-96: Airflow and streaming services use the configured Silo env contract."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from data_platform.dbt_plan import thrift_endpoint
from data_platform.io import paths, storage
from data_platform.io.thrift_process import ThriftServerProcess

REPO = Path(__file__).resolve().parents[2]
SILO_ENV = {
    "ENV": "${ENV:-dev}",
    "LAKE_ROOT": "${LAKE_ROOT:-s3a://lake}",
    "S3_ENDPOINT_URL": "${S3_ENDPOINT_URL:-http://silo.localhost:9000}",
    "S3_UC_ENDPOINT_URL": "${S3_UC_ENDPOINT_URL:-http://silo.localhost:9000}",
    "S3_STS_ENDPOINT": "${S3_STS_ENDPOINT:-http://silo.localhost:9000}",
    "S3_STS_ROLE_ARN": "${S3_STS_ROLE_ARN:-arn:aws:iam:::role/uc-tables}",
}


def _compose() -> dict:
    return yaml.safe_load((REPO / "docker-compose.yml").read_text())


@pytest.mark.tc("TC-94")
def test_streaming_services_use_silo_root_and_checkpoints():
    compose = _compose()
    for name in (
        "shipping_stream_ingest",
        "finance_stream_ingest",
        "shipping_stream_transform",
        "finance_stream_transform",
    ):
        service = compose["services"][name]
        env = service["environment"]
        for key, value in SILO_ENV.items():
            assert env[key] == value, (name, key)
        assert env["S3_ACCESS_KEY_ID"] == "${S3_ACCESS_KEY_ID:-siloadmin}"
        assert env["S3_SECRET_ACCESS_KEY"] == "${S3_SECRET_ACCESS_KEY:-siloadmin}"
        assert "silo.localhost:host-gateway" in service["extra_hosts"]
        assert not any("./data" in volume for volume in service["volumes"])
        command = service["command"]
        assert "--lake-root" not in command
        assert "--checkpoint-root" not in command
        healthcheck = " ".join(service["healthcheck"]["test"])
        assert "data_platform.streaming.health_cli" in healthcheck
        assert f"--job {name}" in healthcheck
    assert "${PWD}/data/lake" not in (REPO / "docker-compose.yml").read_text()


@pytest.mark.tc("TC-94")
def test_remote_lake_root_and_checkpoint_paths(monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", "s3a://lake/")
    assert paths.lake_root_from_env() == "s3a://lake"
    assert paths.normalize_root("s3a://bucket/root/") == "s3a://bucket/root"
    assert storage.join_path(
        "s3a://lake", "shipping", "_streaming", "checkpoints", "port_performance_rt-rt"
    ) == "s3a://lake/shipping/_streaming/checkpoints/port_performance_rt-rt"
    assert storage.join_path(
        "data/lake", "finance", "_streaming", "checkpoints"
    ) == Path("data/lake/finance/_streaming/checkpoints")


@pytest.mark.tc("TC-96")
def test_airflow_dags_use_silo_lake_and_uc_path():
    for name in (
        "shipping_batch_ingest.py",
        "shipping_batch_transform.py",
        "finance_batch_transform.py",
    ):
        source = (REPO / "dags" / name).read_text()
        assert "paths.lake_root_from_env()" in source
        assert 'os.environ.get("UNITY_CATALOG_URL")' in source
        assert "catalog_url=CATALOG_URL" in source
        assert "data/lake" not in source


@pytest.mark.tc("TC-96")
def test_airflow_compose_uses_silo_env_and_no_local_lake():
    compose = _compose()
    for name in ("airflow-scheduler", "airflow-webserver"):
        service = compose["services"][name]
        env = service["environment"]
        for key, value in SILO_ENV.items():
            assert env[key] == value, (name, key)
        assert "silo.localhost:host-gateway" in service["extra_hosts"]
        assert env["UNITY_CATALOG_URL"] == "${AIRFLOW_UNITY_CATALOG_URL:-http://unitycatalog:8080}"
        assert env["DBT_THRIFT_HOST_SHIPPING"] == "spark-thriftserver"
        assert env["DBT_THRIFT_HOST_FINANCE"] == "spark-thriftserver-finance"
        assert env["REFERENCE_ROOT"] == "${PWD}/data/reference"
        assert "./data:${PWD}/data" not in service["volumes"]
    for name, domain in (
        ("spark-thriftserver", "shipping"),
        ("spark-thriftserver-finance", "finance"),
    ):
        env = compose["services"][name]["environment"]
        assert env["UNITY_CATALOG_URL"] == "${THRIFT_UNITY_CATALOG_URL:-http://unitycatalog:8080}"
        assert env["UC_CATALOG"] == f"{domain}_${{ENV:-dev}}"
        assert env["LAKE_ROOT"] == SILO_ENV["LAKE_ROOT"]
    for name in ("shipping_stream_transform", "finance_stream_transform"):
        env = compose["services"][name]["environment"]
        assert env["UNITY_CATALOG_URL"] == "${STREAMING_UNITY_CATALOG_URL:-http://unitycatalog:8080}"
        assert env["UC_ICEBERG_REST_URI"] == (
            "${STREAMING_UC_ICEBERG_REST_URI:-http://unitycatalog:8080/api/2.1/unity-catalog/iceberg}"
        )
    compose_text = (REPO / "docker-compose.yml").read_text()
    assert "${PWD}/data/lake" not in compose_text
    assert "LAKE_ROOT: ${PWD}" not in compose_text
    assert "http://minio:9000" not in compose_text
    assert "--warehouse" not in compose_text


@pytest.mark.tc("TC-96")
def test_thrift_endpoint_is_selected_per_domain():
    env = {
        "DBT_THRIFT_HOST": "shared",
        "DBT_THRIFT_PORT": "10005",
        "DBT_THRIFT_HOST_FINANCE": "finance-thrift",
        "DBT_THRIFT_PORT_FINANCE": "10001",
    }
    assert thrift_endpoint("finance", env) == ("finance-thrift", 10001)
    assert thrift_endpoint("shipping", env) == ("shared", 10005)
    assert thrift_endpoint("shipping", {}) == ("localhost", 10000)


@pytest.mark.tc("TC-96")
def test_dbt_refuses_thrift_server_bound_to_another_catalog(monkeypatch):
    server = ThriftServerProcess()
    monkeypatch.setattr(server, "is_up", lambda: True)
    monkeypatch.setattr(server, "current_catalog", lambda: "shipping_dev")
    server.ensure(("localhost", 10000), "shipping_dev", {})
    with pytest.raises(RuntimeError, match="finance_dev"):
        server.ensure(("localhost", 10000), "finance_dev", {})
