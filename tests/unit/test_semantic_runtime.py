"""AC-28, AC-30: offline wiring checks for the shared Cube runtime (no services).

Service-backed Cube query behavior lives in
`tests/behavior/service/test_cube_semantic.py`; these checks only validate the
platform configuration and generated-artifact layout: pinned Cube image, ports
for SQL (Postgres wire) + REST/GraphQL, read-only generated-model mount, one
read-only Trino connection over both domain catalogs, and no caching or
pre-aggregation settings.
"""

from __future__ import annotations

import yaml
from pathlib import Path

import pytest

from data_platform.semantic import generate_domain
from data_platform.semantic.cube import (
    DEFAULT_CUBE_URL,
    CubeConfig,
    CubeSQLConfig,
    cube_config_from_env,
)

REPO = Path(__file__).resolve().parents[2]
COMPOSE = REPO / "docker-compose.yml"
SEMANTIC = REPO / "semantic"


def _compose() -> dict:
    return yaml.safe_load(COMPOSE.read_text())


def _cube_service() -> dict:
    return _compose()["services"]["cube"]


def test_cube_service_is_pinned_to_1_7_or_newer():
    image = _cube_service()["image"]
    assert image.startswith("cubejs/cube:v")
    major, minor = image.split("cubejs/cube:v", 1)[1].split(".")[:2]
    assert (int(major), int(minor)) >= (1, 7), image


def test_cube_service_exposes_rest_graphql_and_sql_ports():
    service = _cube_service()
    ports = {str(port) for port in service["ports"]}
    assert any(port.startswith("4000:") for port in ports), ports
    assert any(port.startswith("15432:") for port in ports), ports


def test_cube_service_mounts_generated_models_read_only():
    volumes = _cube_service()["volumes"]
    assert "./build/cube/model:/cube/conf/model:ro" in volumes
    assert "./conf/cube.js:/cube/conf/cube.js:ro" in volumes
    # Generated Cube files are build artifacts, never committed.
    gitignore = (REPO / ".gitignore").read_text()
    assert "build/" in gitignore


def test_cube_service_forces_no_cache_query_rewrite():
    config = (REPO / "conf" / "cube.js").read_text()
    assert "queryRewrite" in config
    assert "cache: 'no-cache'" in config or 'cache: "no-cache"' in config
    assert "backgroundRenew: false" in config


def test_cube_service_uses_one_read_only_trino_connection():
    env = _cube_service()["environment"]
    assert str(env["CUBEJS_DB_TYPE"]).lower() == "trino"
    assert env["CUBEJS_DB_HOST"] == "trino"
    assert str(env["CUBEJS_DB_PORT"]) == "8080"
    # One Trino connection, default catalog/schema; generated sql_table names
    # carry the fully qualified <domain>_<env>.gold.<table> for both domains.
    assert env["CUBEJS_DB_PRESTO_CATALOG"] == "shipping_dev"
    assert env["CUBEJS_DB_NAME"] == "gold"
    assert "finance_dev" not in str(env["CUBEJS_DB_NAME"])


def test_cube_service_disables_caching_pre_aggregations_and_refresh():
    env = _cube_service()["environment"]
    assert str(env["CUBEJS_EXTERNAL_DEFAULT"]).lower() == "false"
    assert str(env["CUBEJS_REFRESH_WORKER"]).lower() == "false"
    assert str(env["CUBEJS_SCHEDULED_REFRESH_DEFAULT"]).lower() == "false"
    assert str(env["CUBEJS_CACHE_AND_QUEUE_DRIVER"]).lower() == "memory"
    for key in env:
        assert not key.startswith("CUBEJS_PRE_AGGREGATIONS_"), key
    assert str(env["CUBEJS_PG_SQL_PORT"]) == "15432"


def test_cube_config_from_env_reads_platform_defaults(monkeypatch):
    monkeypatch.delenv("CUBE_API_URL", raising=False)
    monkeypatch.delenv("CUBE_SQL_HOST", raising=False)
    monkeypatch.delenv("CUBE_SQL_PORT", raising=False)
    monkeypatch.delenv("CUBE_SQL_USER", raising=False)
    monkeypatch.delenv("CUBE_SQL_PASSWORD", raising=False)
    config = cube_config_from_env()
    assert config == CubeConfig(
        url=DEFAULT_CUBE_URL,
        sql=CubeSQLConfig(host="localhost", port=15432, user="cube", password="cube"),
    )


def test_cube_config_from_env_overrides(monkeypatch):
    monkeypatch.setenv("CUBE_API_URL", "http://cube.internal:4000/")
    monkeypatch.setenv("CUBE_SQL_HOST", "cube.internal")
    monkeypatch.setenv("CUBE_SQL_PORT", "15433")
    monkeypatch.setenv("CUBE_SQL_USER", "reader")
    monkeypatch.setenv("CUBE_SQL_PASSWORD", "secret")
    config = cube_config_from_env()
    assert config.url == "http://cube.internal:4000"
    assert config.sql == CubeSQLConfig(
        host="cube.internal", port=15433, user="reader", password="secret"
    )


@pytest.mark.tc("TC-68")
def test_generation_combines_both_domains_in_one_shared_model_dir(tmp_path):
    """TC-68, AC-27/AC-28: one Cube model dir holds both domains' prefixed models."""
    output = tmp_path / "cube"
    shipping = generate_domain(
        "shipping", "dev", semantic_root=SEMANTIC, output_dir=output
    )
    finance = generate_domain("finance", "dev", semantic_root=SEMANTIC, output_dir=output)
    manifest = yaml.safe_load((output / ".semantic-manifest.json").read_text())
    assert manifest == {
        "domains": {
            "shipping": list(shipping.files),
            "finance": list(finance.files),
        }
    }
    files = sorted(path.name for path in output.rglob("*.yml"))
    expected = sorted(
        [Path(name).name for name in shipping.files]
        + [Path(name).name for name in finance.files]
    )
    assert files == expected
    assert all(name.startswith(("shipping_", "finance_")) for name in files if name != "contract.yaml")
