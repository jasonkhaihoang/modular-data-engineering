"""TC-86: service-backed M5 governance gate — OIDC U2M through Cube/Trino/UC and Silo vending.

Runs only with the governance Compose overlay (``docker-compose.governance.yml``):
local OIDC fixture, auth-enabled Unity Catalog, JWT-authenticated Trino, U2M Cube,
and Silo (MinIO-compatible) UC storage credentials. Skipped unless ``GOVERNANCE_SERVICE=1``.
"""

from __future__ import annotations

import http.client
import json
import os
import shlex
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

import pytest

from data_platform.io import trino, uc
from data_platform.semantic.cube import CubeClient, CubeQueryError, CubeSQLConfig

pytestmark = pytest.mark.service

OIDC_URL = os.environ.get("OIDC_URL", "http://localhost:8090")
UNITY_CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:18088")
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://localhost:3000")
CUBE_URL = os.environ.get("CUBE_API_URL", "http://localhost:4000")
COMPOSE = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "docker-compose.governance.yml",
]
S3_STS_ENDPOINT = os.environ.get("S3_STS_ENDPOINT", "http://minio:9000")
S3_STS_ROLE_ARN = os.environ.get("S3_STS_ROLE_ARN", "arn:aws:iam:::role/uc-tables")
S3_ACCESS_KEY_ID = os.environ.get("S3_ACCESS_KEY_ID", "siloadmin")
S3_SECRET_ACCESS_KEY = os.environ.get("S3_SECRET_ACCESS_KEY", "siloadmin")


def _service_enabled() -> bool:
    return os.environ.get("GOVERNANCE_SERVICE") == "1"


def _require_service() -> None:
    if not _service_enabled():
        pytest.skip("governance service-backed gate requires GOVERNANCE_SERVICE=1 and compose overlay")


def _token(role: str) -> str:
    form = urllib.parse.urlencode(
        {
            "grant_type": "password",
            "client_id": "gate-client",
            "username": f"{role}@example.com",
            "password": "gate",
            "role": role,
        }
    ).encode()
    request = urllib.request.Request(
        OIDC_URL + "/gate/oauth2/v2.0/token",
        data=form,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())["access_token"]


def _http_status(url: str, token: str | None = None) -> tuple[int, dict | str]:
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            raw = response.read().decode()
            try:
                return response.status, json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                return response.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def _compose_exec(service: str, command: str) -> str:
    result = subprocess.run(
        [*COMPOSE, "exec", "-T", "-u", "0:0", service, "sh", "-c", command],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def _admin_token() -> str:
    return _compose_exec(
        "unitycatalog", "cd /home/unitycatalog && ./bin/uc-admin-token"
    ).splitlines()[-1].strip()


def _uc_cli(admin: str, *args: str) -> None:
    command = (
        "cd /home/unitycatalog && ./bin/uc --auth_token "
        + shlex.quote(admin)
        + " "
        + " ".join(shlex.quote(arg) for arg in args)
    )
    _compose_exec("unitycatalog", command)


def _uc_exchange(oidc_token: str) -> str:
    form = urllib.parse.urlencode(
        {
            "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
            "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "subject_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "subject_token": oidc_token,
        }
    ).encode()
    request = urllib.request.Request(
        UNITY_CATALOG_URL + "/api/1.0/unity-control/auth/tokens",
        data=form,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read())["access_token"]


def _discover_catalogs(token: str | None) -> int:
    status, _ = _http_status(UNITY_CATALOG_URL + "/api/2.1/unity-catalog/catalogs", token)
    return status


@pytest.fixture(scope="module")
def admin() -> str:
    _require_service()
    try:
        token = _admin_token()
    except Exception as exc:  # pragma: no cover - diagnostic when stack is down
        pytest.fail(f"governance Unity Catalog admin token unavailable: {exc}")
    assert token
    return token


@pytest.fixture(scope="module")
def silo_sts(admin: str) -> dict:
    requests = [
        (
            "POST",
            "/api/2.1/unity-catalog/credentials",
            {
                "name": "silo_gate_sts",
                "purpose": "STORAGE",
                "s3_compatible_access_key": {
                    "access_key_id": S3_ACCESS_KEY_ID,
                    "secret_access_key": S3_SECRET_ACCESS_KEY,
                    "sts_endpoint": S3_STS_ENDPOINT,
                    "role_arn": S3_STS_ROLE_ARN,
                },
            },
        ),
        (
            "POST",
            "/api/2.1/unity-catalog/external-locations",
            {
                "name": "silo_gate_lake",
                "url": "s3://lake",
                "credential_name": "silo_gate_sts",
                "endpoint": S3_STS_ENDPOINT,
                "path_style_access": True,
            },
        ),
    ]
    for method, path, body in requests:
        request = urllib.request.Request(
            UNITY_CATALOG_URL + path,
            data=json.dumps(body).encode(),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {admin}",
            },
            method=method,
        )
        try:
            urllib.request.urlopen(request, timeout=15).read()
        except urllib.error.HTTPError as exc:
            text = exc.read().decode()
            if exc.code == 409 or "ALREADY_EXISTS" in text:
                continue
            raise
    return {"endpoint": S3_STS_ENDPOINT, "role_arn": S3_STS_ROLE_ARN}


@pytest.fixture(scope="module")
def seeded_uc(admin: str, silo_sts) -> None:
    for catalog in ("shipping_dev", "finance_dev"):
        uc.ensure_catalog(UNITY_CATALOG_URL, catalog, token=admin)
        for schema in ("bronze", "silver", "gold"):
            uc.ensure_schema(UNITY_CATALOG_URL, schema, catalog, token=admin)
    columns = [uc.column_def("id", "StringType", 0)]
    for catalog, schema, table in (
        ("shipping_dev", "gold", "auth_probe"),
        ("shipping_dev", "silver", "auth_probe"),
        ("shipping_dev", "silver", "auth_probe_quarantine"),
        ("shipping_dev", "bronze", "auth_probe"),
        ("finance_dev", "gold", "auth_probe"),
    ):
        uc.register_external(
            UNITY_CATALOG_URL,
            schema,
            table,
            columns,
            f"s3://lake/gate/{catalog}/{schema}/{table}",
            catalog=catalog,
            token=admin,
        )
    for email, name in (
        ("analyst_shipping@example.com", "Analyst Shipping"),
        ("analyst_finance@example.com", "Analyst Finance"),
    ):
        try:
            _uc_cli(admin, "user", "create", "--name", name, "--email", email)
        except subprocess.CalledProcessError:
            pass
    for args in (
        ("catalog", "shipping_dev"),
        ("schema", "shipping_dev.gold"),
        ("schema", "shipping_dev.silver"),
    ):
        _uc_cli(
            admin,
            "permission",
            "create",
            "--securable_type",
            args[0],
            "--name",
            args[1],
            "--privilege",
            "USE CATALOG" if args[0] == "catalog" else "USE SCHEMA",
            "--principal",
            "analyst_shipping@example.com",
        )
    for table in (
        "shipping_dev.gold.auth_probe",
        "shipping_dev.silver.auth_probe",
    ):
        _uc_cli(
            admin,
            "permission",
            "create",
            "--securable_type",
            "table",
            "--name",
            table,
            "--privilege",
            "SELECT",
            "--principal",
            "analyst_shipping@example.com",
        )


@pytest.mark.tc("TC-86")
def test_u2m_oidc_user_token_uc_authorization_and_denial(admin, seeded_uc):
    """AC-33: OIDC user token authorizes own-domain clean tables and denies others/absent."""
    assert _discover_catalogs(None) in {401, 403}
    shipping = _uc_exchange(_token("analyst_shipping"))
    finance = _uc_exchange(_token("analyst_finance"))

    status, body = _http_status(
        UNITY_CATALOG_URL + "/api/2.1/unity-catalog/catalogs", shipping
    )
    assert status == 200
    names = {item["name"] for item in body.get("catalogs", [])}
    assert "shipping_dev" in names
    assert "finance_dev" not in names

    for path, token, expected in (
        ("shipping_dev.gold.auth_probe", shipping, 200),
        ("shipping_dev.silver.auth_probe", shipping, 200),
        ("shipping_dev.silver.auth_probe_quarantine", shipping, 403),
        ("shipping_dev.bronze.auth_probe", shipping, 403),
        ("finance_dev.gold.auth_probe", shipping, 403),
        ("finance_dev.gold.auth_probe", finance, 403),
    ):
        url = UNITY_CATALOG_URL + "/api/2.1/unity-catalog/tables/" + path
        status, _ = _http_status(url, token)
        assert status == expected, (path, status, expected)


@pytest.mark.tc("TC-86")
def test_trino_jwt_authenticator_accepts_user_token_and_rejects_missing(admin, seeded_uc):
    """AC-33: Trino JWT authenticator proves the user principal; absent token is rejected."""
    token = _token("analyst_shipping")
    rows = trino.query(
        "SELECT current_user", TRINO_URL, token=token
    )
    assert rows and rows[0][0] == "analyst_shipping@example.com"
    request = urllib.request.Request(
        TRINO_URL + "/v1/statement",
        data=b"SELECT current_user",
        method="POST",
    )
    with pytest.raises(urllib.error.HTTPError) as exc:
        urllib.request.urlopen(request, timeout=15)
    assert exc.value.code in {401, 403}


@pytest.mark.tc("TC-86")
def test_cube_u2m_sql_context_forwards_user_jwt_to_trino(admin, seeded_uc):
    """AC-33: Cube SQL checkSqlAuth carries distinct user tokens into Trino."""
    for role in ("analyst_shipping", "analyst_finance"):
        email = f"{role}@example.com"
        token = _token(role)
        client = CubeClient(
            CUBE_URL,
            sql=CubeSQLConfig(host="localhost", port=15432, user=email, password=token),
        )
        rows = client.sql(
            "SELECT current_user, MEASURE(count) AS count FROM governance_probe LIMIT 1"
        )
        assert rows and rows[0]["current_user"] == email
    bad = CubeClient(
        CUBE_URL,
        sql=CubeSQLConfig(
            host="localhost", port=15432, user="analyst_shipping@example.com", password=""
        ),
    )
    with pytest.raises(CubeQueryError):
        bad.sql("SELECT current_user, MEASURE(count) FROM governance_probe LIMIT 1")


def _redirect_location(url: str) -> str:
    parsed = urllib.parse.urlparse(url)
    connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=15)
    connection.request("GET", parsed.path + ("?" + parsed.query if parsed.query else ""))
    response = connection.getresponse()
    location = response.getheader("Location") or ""
    connection.close()
    return response.status, location


@pytest.mark.tc("TC-86")
def test_superset_and_grafana_oidc_login_redirect_to_local_idp(admin):
    """AC-33: BI surfaces start OIDC login against the configured IdP."""
    status, location = _redirect_location(SUPERSET_URL + "/login/entra")
    assert status in {301, 302}
    assert "/gate/oauth2/v2.0/authorize" in location
    status, location = _redirect_location(GRAFANA_URL + "/login/generic_oauth")
    assert status in {301, 302}
    assert "/gate/oauth2/v2.0/authorize" in location


@pytest.mark.tc("TC-86", "TC-91")
def test_silo_sts_uc_credential_vending(admin, silo_sts):
    """AC-26/AC-35: UC vends STS-backed Silo session credentials for the governance gate."""
    status, _ = _http_status(
        UNITY_CATALOG_URL + "/api/2.1/unity-catalog/credentials", admin
    )
    assert status == 200

    request = urllib.request.Request(
        UNITY_CATALOG_URL + "/api/2.1/unity-catalog/temporary-path-credentials",
        data=json.dumps({"url": "s3://lake/gate/auth_probe", "operation": "PATH_READ"}).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {admin}",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        vended = json.loads(response.read())
    credentials = vended["aws_temp_credentials"]
    assert credentials["access_key_id"] != S3_ACCESS_KEY_ID
    assert credentials["secret_access_key"] != S3_SECRET_ACCESS_KEY
    assert credentials["session_token"]
    assert vended.get("expiration_time", 0) > int(time.time() * 1000)
    assert vended.get("external_location_settings", {}).get("s3_compatible", {}).get(
        "endpoint"
    ) == silo_sts["endpoint"]
    trino_s3_config = (
        __import__("pathlib").Path(__file__).resolve().parents[3]
        / "trino"
        / "catalog-s3"
        / "minio_shipping_dev.properties"
    ).read_text()
    assert "iceberg.rest-catalog.vended-credentials-enabled=true" in trino_s3_config
    assert "fs.s3.enabled=true" in trino_s3_config
    assert "s3.endpoint=http://minio:9000" in trino_s3_config
    assert "access-key" not in trino_s3_config and "secret-key" not in trino_s3_config
