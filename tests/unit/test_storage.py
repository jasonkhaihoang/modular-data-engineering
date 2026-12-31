"""AC-34/AC-35: URI-aware lake layout, Silo dev config, and STS env contract."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_platform.io import paths
from data_platform.io.layout import AddressLayout
from data_platform.io.storage import S3Config

REPO = Path(__file__).resolve().parents[2]
SILO_IMAGE = (
    "docker.io/pgsty/silo:RELEASE.2026-12-26T00-00-00Z"
    "@sha256:4689ceceda2aa0fd266c3c25036442a5c3af47abff78598a29c6df567c0942b8"
)


@pytest.mark.tc("TC-87")
def test_layout_supports_local_and_s3_roots(tmp_path, monkeypatch):
    remote = AddressLayout("shipping", "s3a://lake/")
    assert remote.is_remote
    assert remote.table_path("gold_port_performance") == (
        "s3a://lake/shipping/gold/port_performance"
    )
    assert remote.layer_path("silver", "container_events") == (
        "s3a://lake/shipping/silver/container_events"
    )

    local = AddressLayout("shipping", tmp_path)
    assert not local.is_remote
    assert local.table_path("gold_port_performance") == (
        tmp_path / "shipping" / "gold" / "port_performance"
    )

    monkeypatch.setenv("LAKE_ROOT", "s3a://lake/")
    assert paths.lake_root_from_env() == "s3a://lake"
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    assert paths.lake_root_from_env() == tmp_path / "lake"


@pytest.mark.tc("TC-88")
def test_s3_storage_config_from_env():
    assert S3Config.load({}) is None

    config = S3Config.load(
        {
            "S3_ENDPOINT_URL": "http://localhost:9000",
            "S3_UC_ENDPOINT_URL": "http://silo.localhost:9000",
            "S3_ACCESS_KEY_ID": "local-key",
            "S3_SECRET_ACCESS_KEY": "local-secret",
            "S3_REGION": "us-east-1",
            "S3_PATH_STYLE_ACCESS": "true",
            "S3_STS_ENDPOINT": "http://silo.localhost:9000",
            "S3_STS_ROLE_ARN": "arn:aws:iam:::role/uc-tables",
        }
    )
    assert config is not None
    assert config.endpoint == "http://localhost:9000"
    assert config.endpoint_for_uc == "http://silo.localhost:9000"
    assert config.sts_endpoint == "http://silo.localhost:9000"
    assert config.sts_role_arn == "arn:aws:iam:::role/uc-tables"
    conf = config.spark_conf()
    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://localhost:9000"
    assert conf["spark.hadoop.fs.s3a.access.key"] == "local-key"
    assert conf["spark.hadoop.fs.s3a.secret.key"] == "local-secret"
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.hadoop.fs.s3a.impl"] == "org.apache.hadoop.fs.s3a.S3AFileSystem"

    with pytest.raises(ValueError, match="S3_ACCESS_KEY_ID"):
        S3Config.load({"S3_ENDPOINT_URL": "http://localhost:9000"})
    with pytest.raises(ValueError, match="S3_STS_ROLE_ARN"):
        S3Config.load(
            {
                "S3_ENDPOINT_URL": "http://localhost:9000",
                "S3_ACCESS_KEY_ID": "local-key",
                "S3_SECRET_ACCESS_KEY": "local-secret",
            }
        )
    with pytest.raises(ValueError, match="path"):
        S3Config.load(
            {
                "S3_ENDPOINT_URL": "http://localhost:9000/path",
                "S3_ACCESS_KEY_ID": "local-key",
                "S3_SECRET_ACCESS_KEY": "local-secret",
                "S3_STS_ENDPOINT": "http://localhost:9000",
                "S3_STS_ROLE_ARN": "arn:aws:iam:::role/uc-tables",
            }
        )


@pytest.mark.tc("TC-88", "TC-92")
def test_dev_compose_uses_silo_storage():
    compose = (REPO / "docker-compose.yml").read_text()
    governance = (REPO / "docker-compose.governance.yml").read_text()
    assert SILO_IMAGE in compose
    assert "MINIO_ROOT_USER: ${S3_ACCESS_KEY_ID:-siloadmin}" in compose
    assert "MINIO_ROOT_PASSWORD: ${S3_SECRET_ACCESS_KEY:-siloadmin}" in compose
    assert "s3 mb s3://lake" in compose
    assert "UC_STORAGE_ROOT_TABLES: ${UC_STORAGE_ROOT_TABLES:-s3://lake}" in compose
    assert "S3_ENDPOINT_URL: ${S3_ENDPOINT_URL:-http://silo.localhost:9000}" in compose
    assert "S3_UC_ENDPOINT_URL: ${S3_UC_ENDPOINT_URL:-http://silo.localhost:9000}" in compose
    assert "S3_STS_ENDPOINT: ${S3_STS_ENDPOINT:-http://silo.localhost:9000}" in compose
    assert "S3_STS_ROLE_ARN: ${S3_STS_ROLE_ARN:-arn:aws:iam:::role/uc-tables}" in compose
    assert "silo.localhost:host-gateway" in compose
    assert "http://minio:9000" not in compose
    assert "${PWD}/data/lake" not in compose
    assert "UC_SERVER_S3_COMPATIBLE_STORAGE_STATIC_KEY_VENDING" not in compose
    assert "UC_SERVER_S3_COMPATIBLE_STORAGE_STATIC_KEY_VENDING" not in governance
    assert "rustfs" not in compose.lower()
    assert "rustfs" not in governance.lower()

    makefile = (REPO / "Makefile").read_text()
    assert "DEV_LAKE_ROOT ?= s3a://lake" in makefile
    assert "SILO_ENDPOINT ?= http://silo.localhost:9000" in makefile
    assert "S3_UC_ENDPOINT_URL ?= $(SILO_ENDPOINT)" in makefile
    assert "S3_STS_ENDPOINT ?= $(SILO_ENDPOINT)" in makefile
    assert "SILO_HOST_IP" not in makefile
    assert "silo-uc-setup" in makefile
    assert (REPO / "scripts" / "configure_silo_uc.py").exists()
    assert (REPO / "scripts" / "trino-entrypoint.sh").exists()
    assert (REPO / "scripts" / "render-trino-catalogs.sh").exists()


@pytest.mark.tc("TC-88")
def test_dev_serving_catalogs_use_s3_vending_without_static_keys():
    for path in (
        REPO / "trino" / "catalog" / "shipping_dev.properties",
        REPO / "trino" / "catalog" / "finance_dev.properties",
    ):
        props: dict[str, str] = {}
        for line in path.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            props[key.strip()] = value.strip()
        assert props.get("iceberg.security") == "read_only", path.name
        assert props.get("iceberg.rest-catalog.vended-credentials-enabled") == "true", path.name
        assert props.get("fs.s3.enabled") == "true", path.name
        assert props.get("s3.endpoint") == "${TRINO_S3_ENDPOINT}", path.name
        assert "fs.local.enabled" not in props, path.name
        assert not any("access-key" in key or "secret-key" in key for key in props)
    assert not (REPO / "trino" / "catalog-s3").exists()


@pytest.mark.tc("TC-92")
def test_trino_catalog_templates_render_endpoint_from_environment(tmp_path):
    import subprocess

    out = tmp_path / "catalog"
    out.mkdir()
    (out / "memory.properties").write_text("connector.name=memory\n")
    env = {
        "TRINO_S3_ENDPOINT": "https://silo.prod.example:9443",
        "TRINO_CATALOG_TEMPLATE_DIR": str(REPO / "trino" / "catalog"),
        "TRINO_CATALOG_DIR": str(out),
    }
    subprocess.run(
        ["bash", str(REPO / "scripts" / "render-trino-catalogs.sh")],
        env=env,
        check=True,
        capture_output=True,
    )
    for catalog in ("shipping_dev", "finance_dev"):
        props = {}
        for line in (out / f"{catalog}.properties").read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            props[key.strip()] = value.strip()
        assert props["s3.endpoint"] == "https://silo.prod.example:9443"
        assert "${TRINO_S3_ENDPOINT}" not in (out / f"{catalog}.properties").read_text()
    assert out.joinpath("uniform_gate.properties").exists()
    # Catalogs built into the Trino image must not be served.
    assert not out.joinpath("memory.properties").exists()

    fallback = tmp_path / "fallback"
    subprocess.run(
        ["bash", str(REPO / "scripts" / "render-trino-catalogs.sh")],
        env={
            "S3_UC_ENDPOINT_URL": "https://silo.qa.example:9443",
            "TRINO_CATALOG_TEMPLATE_DIR": str(REPO / "trino" / "catalog"),
            "TRINO_CATALOG_DIR": str(fallback),
        },
        check=True,
        capture_output=True,
    )
    assert "s3.endpoint=https://silo.qa.example:9443" in (
        fallback / "shipping_dev.properties"
    ).read_text()


@pytest.mark.tc("TC-89", "TC-93")
def test_sts_credential_payload_and_validation():
    config = S3Config.load(
        {
            "S3_ENDPOINT_URL": "http://localhost:9000",
            "S3_ACCESS_KEY_ID": "local-key",
            "S3_SECRET_ACCESS_KEY": "local-secret",
            "S3_STS_ENDPOINT": "http://silo.localhost:9000",
            "S3_STS_ROLE_ARN": "arn:aws:iam:::role/uc-tables",
        }
    )
    assert config is not None
    assert config.uc_credential_payload() == {
        "access_key_id": "local-key",
        "secret_access_key": "local-secret",
        "sts_endpoint": "http://silo.localhost:9000",
        "role_arn": "arn:aws:iam:::role/uc-tables",
    }
    assert config.uc_external_location_payload("s3://lake", "silo_lake") == {
        "name": "silo_lake",
        "url": "s3://lake",
        "credential_name": "silo_lake",
        "endpoint": "http://localhost:9000",
        "path_style_access": True,
    }

    with pytest.raises(ValueError, match="required"):
        S3Config.load(
            {
                "S3_ENDPOINT_URL": "http://localhost:9000",
                "S3_ACCESS_KEY_ID": "local-key",
                "S3_SECRET_ACCESS_KEY": "local-secret",
                "S3_STS_ENDPOINT": "http://silo.localhost:9000",
            }
        )
    with pytest.raises(ValueError, match="required"):
        S3Config.load(
            {
                "S3_ENDPOINT_URL": "http://localhost:9000",
                "S3_ACCESS_KEY_ID": "local-key",
                "S3_SECRET_ACCESS_KEY": "local-secret",
                "S3_STS_ROLE_ARN": "arn:aws:iam:::role/uc-tables",
            }
        )
    with pytest.raises(ValueError, match="arn:"):
        S3Config.load(
            {
                "S3_ENDPOINT_URL": "http://localhost:9000",
                "S3_ACCESS_KEY_ID": "local-key",
                "S3_SECRET_ACCESS_KEY": "local-secret",
                "S3_STS_ENDPOINT": "http://silo.localhost:9000",
                "S3_STS_ROLE_ARN": "not-an-arn",
            }
        )
    with pytest.raises(ValueError, match="S3_STS_ENDPOINT"):
        S3Config.load(
            {
                "S3_ENDPOINT_URL": "http://localhost:9000",
                "S3_ACCESS_KEY_ID": "local-key",
                "S3_SECRET_ACCESS_KEY": "local-secret",
                "S3_STS_ENDPOINT": "http://silo.localhost:9000/path",
                "S3_STS_ROLE_ARN": "arn:aws:iam:::role/uc-tables",
            }
        )


@pytest.mark.tc("TC-89", "TC-93")
def test_configure_silo_uc_rejects_missing_sts_env():
    import os
    import subprocess
    import sys

    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPO / "src"),
        "S3_ENDPOINT_URL": "http://silo.localhost:9000",
        "S3_ACCESS_KEY_ID": "local-key",
        "S3_SECRET_ACCESS_KEY": "local-secret",
    }
    result = subprocess.run(
        [sys.executable, str(REPO / "scripts" / "configure_silo_uc.py")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 2
    assert "S3_STS_ENDPOINT" in result.stderr and "S3_STS_ROLE_ARN" in result.stderr


@pytest.mark.tc("TC-89")
def test_sts_env_contract_is_secret_free():
    env_lines = (REPO / ".env.example").read_text().splitlines()
    names = (
        "S3_ENDPOINT_URL",
        "S3_UC_ENDPOINT_URL",
        "TRINO_S3_ENDPOINT",
        "S3_ACCESS_KEY_ID",
        "S3_SECRET_ACCESS_KEY",
        "S3_REGION",
        "S3_PATH_STYLE_ACCESS",
        "S3_STS_ENDPOINT",
        "S3_STS_ROLE_ARN",
    )
    for name in names:
        matches = [line for line in env_lines if line.startswith(name + "=")]
        assert matches == [name + "="], name
    script = (REPO / "scripts" / "configure_silo_uc.py").read_text()
    assert "siloadmin" not in script
    assert "S3_STS_ROLE_ARN" not in script
