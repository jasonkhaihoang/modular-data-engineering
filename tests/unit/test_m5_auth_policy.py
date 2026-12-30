"""TC-86: M5 U2M serving role matrix and env-only secret hygiene."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_platform.auth import (
    PLATFORM_ADMIN_ROLE,
    QUARANTINE_READER_ROLE,
    EntraOidcConfig,
    analyst_role,
    roles_from_claims,
    serving_access_allowed,
)
from data_platform.semantic.cube import CubeClient

REPO = Path(__file__).resolve().parents[2]

TENANT = "11111111-2222-3333-4444-555555555555"
ANALYST_SHIPPING_ROLE = analyst_role("shipping")
ANALYST_FINANCE_ROLE = analyst_role("finance")


@pytest.mark.tc("TC-86")
def test_role_matrix_domain_and_restriction_boundaries():
    assert serving_access_allowed(ANALYST_SHIPPING_ROLE, "shipping_dev", "gold", "port_performance")
    assert serving_access_allowed(ANALYST_SHIPPING_ROLE, "shipping_dev", "silver", "container_events")
    assert not serving_access_allowed(ANALYST_SHIPPING_ROLE, "finance_dev", "gold", "lc_exposure")
    assert not serving_access_allowed(ANALYST_SHIPPING_ROLE, "shipping_dev", "bronze", "vessels")
    assert not serving_access_allowed(
        ANALYST_SHIPPING_ROLE, "shipping_dev", "silver", "vessels_quarantine"
    )
    assert serving_access_allowed(ANALYST_FINANCE_ROLE, "finance_dev", "silver", "presentations")
    assert not serving_access_allowed(ANALYST_FINANCE_ROLE, "shipping_dev", "silver", "vessels")

    assert serving_access_allowed(PLATFORM_ADMIN_ROLE, "shipping_dev", "bronze", "vessels")
    assert serving_access_allowed(QUARANTINE_READER_ROLE, "shipping_dev", "silver", "vessels_quarantine")
    assert not serving_access_allowed(QUARANTINE_READER_ROLE, "shipping_dev", "gold", "port_performance")


@pytest.mark.tc("TC-86")
def test_unknown_or_absent_role_denied():
    assert not serving_access_allowed(None, "shipping_dev", "gold", "port_performance")
    assert not serving_access_allowed("unknown", "shipping_dev", "gold", "port_performance")
    assert roles_from_claims({"roles": [ANALYST_SHIPPING_ROLE, "unknown"]}) == frozenset(
        {ANALYST_SHIPPING_ROLE}
    )
    assert roles_from_claims({"groups": ANALYST_FINANCE_ROLE}) == frozenset({ANALYST_FINANCE_ROLE})
    assert roles_from_claims({}) == frozenset()


@pytest.mark.tc("TC-86")
def test_u2m_config_is_secret_free():
    config = EntraOidcConfig.from_env(
        {
            "ENTRA_TENANT_ID": TENANT,
            "ENTRA_U2M_CLIENT_ID": "u2m-client",
            "ENTRA_U2M_CLIENT_SECRET": "u2m-secret",
            "ENTRA_UC_AUDIENCE": "api://uc",
        }
    )
    server_env = config.uc_server_env()
    assert not any("SECRET" in key for key in server_env)
    assert "u2m-secret" not in server_env.values()
    assert config.uc_cli_env() == {"UC_SERVER_CLIENT_SECRET": "u2m-secret"}
    cube = (REPO / "conf" / "cube.js").read_text()
    assert "CUBE_U2M_ENABLED" in cube
    assert "checkSqlAuth" in cube
    assert "extendContext" in cube
    opa = (REPO / "conf" / "opa" / "uc-authz.rego").read_text()
    assert "default allow = false" in opa
    assert "analyst_shipping" in opa and "is_quarantine" in opa
    client = CubeClient(token="user-token")
    assert client._headers()["Authorization"] == "Bearer user-token"
