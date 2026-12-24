"""AC-26, TC-65: Entra ID OIDC fixture (U2M + M2M): env-driven config, no secrets in files."""

import pytest

from data_platform.auth import (
    AuthConfigError,
    EntraOidcConfig,
    fetch_client_credentials_token,
)

TENANT = "11111111-2222-3333-4444-555555555555"


@pytest.mark.tc("TC-65")
def test_entra_endpoints():
    config = EntraOidcConfig.from_env({"ENTRA_TENANT_ID": TENANT})
    assert config.authority == f"https://login.microsoftonline.com/{TENANT}"
    assert config.issuer == f"https://login.microsoftonline.com/{TENANT}/v2.0"
    assert config.authorize_url.endswith("/oauth2/v2.0/authorize")
    assert config.token_url.endswith("/oauth2/v2.0/token")
    assert config.jwks_uri.endswith("/discovery/v2.0/keys")


@pytest.mark.tc("TC-65")
def test_entra_load_returns_none_without_tenant():
    assert EntraOidcConfig.load({}) is None
    with pytest.raises(AuthConfigError, match="ENTRA_TENANT_ID"):
        EntraOidcConfig.from_env({})


@pytest.mark.tc("TC-65")
def test_entra_custom_authority_host():
    config = EntraOidcConfig.from_env(
        {
            "ENTRA_TENANT_ID": TENANT,
            "ENTRA_AUTHORITY_HOST": "https://login.microsoftonline.us",
        }
    )
    assert config.authority.startswith("https://login.microsoftonline.us/")


@pytest.mark.tc("TC-65")
def test_uc_server_env_has_oidc_without_secrets():
    env = {
        "ENTRA_TENANT_ID": TENANT,
        "ENTRA_U2M_CLIENT_ID": "u2m-client",
        "ENTRA_U2M_CLIENT_SECRET": "u2m-secret",
        "ENTRA_UC_AUDIENCE": "api://uc",
        "ENTRA_M2M_CLIENT_SECRET": "m2m-secret",
    }
    config = EntraOidcConfig.from_env(env)
    server_env = config.uc_server_env()
    assert server_env["UC_SERVER_AUTHORIZATION"] == "enable"
    assert server_env["UC_SERVER_AUTHORIZATION_URL"].endswith("/oauth2/v2.0/authorize")
    assert server_env["UC_SERVER_ALLOWED_ISSUERS"].endswith("/v2.0")
    assert server_env["UC_SERVER_AUDIENCES"] == "api://uc"
    assert server_env["UC_SERVER_CLIENT_ID"] == "u2m-client"
    assert not any("SECRET" in key for key in server_env)
    assert "u2m-secret" not in server_env.values()
    assert config.uc_cli_env() == {"UC_SERVER_CLIENT_SECRET": "u2m-secret"}


@pytest.mark.tc("TC-65")
def test_spark_catalog_conf_u2m_static_token(monkeypatch):
    monkeypatch.setenv("UC_TOKEN", "user-token")
    config = EntraOidcConfig.from_env({"ENTRA_TENANT_ID": TENANT})
    assert config.spark_catalog_conf("shipping_dev", "http://uc:8080") == {
        "spark.sql.catalog.shipping_dev.token": "user-token"
    }


@pytest.mark.tc("TC-65")
def test_spark_catalog_conf_m2m_oauth_exchange():
    config = EntraOidcConfig.from_env(
        {
            "ENTRA_TENANT_ID": TENANT,
            "ENTRA_M2M_CLIENT_ID": "m2m-client",
            "ENTRA_M2M_CLIENT_SECRET": "m2m-secret",
            "ENTRA_UC_API_SCOPE": "api://uc/.default",
        }
    )
    conf = config.spark_catalog_conf("shipping_dev", "http://uc:8080", token="")
    assert conf["spark.sql.catalog.shipping_dev.auth.type"] == "oauth"
    assert conf["spark.sql.catalog.shipping_dev.auth.oauth.uri"].endswith(
        "/oauth2/v2.0/token"
    )
    assert conf["spark.sql.catalog.shipping_dev.auth.oauth.clientId"] == "m2m-client"
    assert conf["spark.sql.catalog.shipping_dev.auth.oauth.clientSecret"] == "m2m-secret"
    assert conf["spark.sql.catalog.shipping_dev.auth.oauth.scope"] == "api://uc/.default"
    assert conf["spark.sql.catalog.shipping_dev.auth.exchangeForUcToken"] == "true"
    assert conf["spark.sql.catalog.shipping_dev.auth.catalogUri"] == "http://uc:8080"


@pytest.mark.tc("TC-65")
def test_spark_catalog_conf_local_auth_disabled_default(monkeypatch):
    monkeypatch.delenv("UC_TOKEN", raising=False)
    config = EntraOidcConfig.from_env({"ENTRA_TENANT_ID": TENANT})
    assert config.spark_catalog_conf("shipping_dev", "http://uc:8080") == {
        "spark.sql.catalog.shipping_dev.token": ""
    }


@pytest.mark.tc("TC-65")
def test_trino_oidc_properties_placeholders():
    props = EntraOidcConfig.from_env(
        {
            "ENTRA_TENANT_ID": TENANT,
            "ENTRA_U2M_CLIENT_ID": "u2m-client",
            "ENTRA_UC_AUDIENCE": "api://uc",
        }
    ).trino_oidc_properties()
    assert props["http-server.authentication.type"] == "OAUTH2"
    assert props["http-server.authentication.oauth2.issuer"].endswith("/v2.0")
    assert props["http-server.authentication.oauth2.client-id"] == "u2m-client"
    assert props["http-server.authentication.oauth2.audience"] == "api://uc"


@pytest.mark.tc("TC-65")
def test_fetch_m2m_token_requires_credentials():
    config = EntraOidcConfig.from_env({"ENTRA_TENANT_ID": TENANT})
    with pytest.raises(AuthConfigError, match="ENTRA_M2M_CLIENT_ID"):
        fetch_client_credentials_token(config)
