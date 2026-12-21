"""AC-26, TC-65: serving auth edge and Trino read-only enforcement.

UC's authorization gate is exercised against a real auth-enabled UC container
(no token / invalid token must be rejected), and Trino's read-only catalog
must reject DDL/DML. No credential is embedded in Trino config.
"""

from __future__ import annotations

import os
import socket
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from data_platform.io import trino

TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
UC_IMAGE = os.environ.get("UNITY_CATALOG_IMAGE", "unitycatalog/unitycatalog:v0.8.0")
CATALOG_DIR = Path(__file__).resolve().parents[2] / "trino" / "catalog"


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _get(url: str, token: str | None = None) -> tuple[int, str]:
    request = urllib.request.Request(url)
    if token is not None:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=3) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def _docker_available() -> bool:
    try:
        return subprocess.run(
            ["docker", "info"], capture_output=True, timeout=10
        ).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def _trino_up() -> bool:
    try:
        urllib.request.urlopen(TRINO_URL + "/v1/info", timeout=2)
        return True
    except Exception:
        return False


def _props(name: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in (CATALOG_DIR / f"{name}.properties").read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def test_unauthenticated_denied():
    """TC-65, AC-26: UC denies requests with no bearer token or an invalid token."""
    if not _docker_available():
        pytest.skip("Docker not available for auth-enabled UC harness")

    port = _free_port()
    container = subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "-p",
            f"{port}:8080",
            "-e",
            "UC_SERVER_ENV=dev",
            "-e",
            "UC_SERVER_AUTHORIZATION=enable",
            "-e",
            "UC_SERVER_ALLOWED_ISSUERS=http://localhost:9999/issuer",
            "-e",
            "UC_SERVER_ALLOWED_JWKS_URIS=http://localhost:9999/jwks",
            "-e",
            "UC_SERVER_AUDIENCES=api://uc",
            UC_IMAGE,
        ],
        capture_output=True,
        text=True,
    )
    if container.returncode != 0:
        pytest.skip(f"could not start auth-enabled UC container: {container.stderr.strip()}")

    cid = container.stdout.strip()
    url = f"http://localhost:{port}/api/2.1/unity-catalog/catalogs"
    try:
        deadline = time.time() + 45
        server_up = False
        while time.time() < deadline:
            try:
                _get(url)
                server_up = True
                break
            except OSError:
                time.sleep(0.5)
        assert server_up, "auth-enabled UC did not become reachable"

        no_token_code, no_token_body = _get(url)
        assert no_token_code == 401
        assert "UNAUTHENTICATED" in no_token_body

        bad_token_code, bad_token_body = _get(url, token="not-a-valid-token")
        assert bad_token_code == 401
        assert "UNAUTHENTICATED" in bad_token_body
    finally:
        subprocess.run(["docker", "rm", "-f", cid], capture_output=True)


def test_read_only_enforced():
    """TC-65, AC-26: Trino catalog is read-only and rejects CREATE/INSERT."""
    for catalog in ("shipping_dev", "finance_dev"):
        props = _props(catalog)
        assert props["iceberg.security"] == "read_only"
        assert props["iceberg.catalog.type"] == "rest"
        assert not any("access-key" in key or "secret-key" in key for key in props)

    if not _trino_up():
        pytest.skip("Trino not reachable at " + TRINO_URL)

    with pytest.raises(RuntimeError, match="Cannot create table"):
        trino.query(
            "CREATE TABLE shipping_dev.gold._read_only_probe (id bigint)",
            TRINO_URL,
        )
    with pytest.raises(RuntimeError, match="Cannot insert into table"):
        trino.query(
            "INSERT INTO shipping_dev.gold.port_performance "
            "SELECT * FROM shipping_dev.gold.port_performance LIMIT 0",
            TRINO_URL,
        )
