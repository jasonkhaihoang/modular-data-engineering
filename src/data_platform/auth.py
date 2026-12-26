"""Entra ID OIDC fixture: env-driven auth configuration for UC, Spark and Trino.

No secret is stored in the repo. Every tenant, client and secret value comes
from the environment; see docs/adr/0009-entra-id-oidc-fixture.md for the env
var contract (U2M + M2M) and what a real tenant fixture still needs.
"""

from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Mapping

DEFAULT_AUTHORITY_HOST = "https://login.microsoftonline.com"

TENANT_ID = "ENTRA_TENANT_ID"
AUTHORITY_HOST = "ENTRA_AUTHORITY_HOST"
U2M_CLIENT_ID = "ENTRA_U2M_CLIENT_ID"
U2M_CLIENT_SECRET = "ENTRA_U2M_CLIENT_SECRET"
M2M_CLIENT_ID = "ENTRA_M2M_CLIENT_ID"
M2M_CLIENT_SECRET = "ENTRA_M2M_CLIENT_SECRET"
UC_AUDIENCE = "ENTRA_UC_AUDIENCE"
UC_API_SCOPE = "ENTRA_UC_API_SCOPE"
UC_TOKEN = "UC_TOKEN"

PLATFORM_ADMIN_ROLE = "platform_admin"
QUARANTINE_READER_ROLE = "quarantine_reader"
ANALYST_SHIPPING_ROLE = "analyst_shipping"
ANALYST_FINANCE_ROLE = "analyst_finance"

SERVING_ACCESS_MATRIX: dict[str, dict[str, object]] = {
    ANALYST_SHIPPING_ROLE: {
        "catalog_prefix": "shipping_",
        "schemas": frozenset({"gold", "silver"}),
        "quarantine": False,
    },
    ANALYST_FINANCE_ROLE: {
        "catalog_prefix": "finance_",
        "schemas": frozenset({"gold", "silver"}),
        "quarantine": False,
    },
    PLATFORM_ADMIN_ROLE: {
        "catalog_prefix": "",
        "schemas": frozenset({"bronze", "silver", "gold"}),
        "quarantine": True,
    },
    QUARANTINE_READER_ROLE: {
        "catalog_prefix": "",
        "schemas": frozenset({"silver"}),
        "quarantine": True,
        "quarantine_only": True,
    },
}


def serving_access_allowed(role: str | None, catalog: str, schema: str, table: str = "") -> bool:
    """M5 role/resource matrix: analysts read gold/clean silver only in their domain."""
    if not role or role not in SERVING_ACCESS_MATRIX:
        return False
    policy = SERVING_ACCESS_MATRIX[role]
    prefix = str(policy["catalog_prefix"])
    if prefix and not catalog.startswith(prefix):
        return False
    if schema not in policy["schemas"]:
        return False
    is_quarantine = "quarantine" in (table or "").lower()
    if is_quarantine and not policy["quarantine"]:
        return False
    if policy.get("quarantine_only") and not is_quarantine:
        return False
    return True


def roles_from_claims(claims: Mapping[str, object]) -> frozenset[str]:
    """Extract known platform roles from validated Entra claims; never invent admin."""
    raw = claims.get("roles") or claims.get("groups") or ()
    if isinstance(raw, str):
        raw = (raw,)
    return frozenset(str(item) for item in raw if str(item) in SERVING_ACCESS_MATRIX)


class AuthConfigError(RuntimeError):
    """A required Entra ID / UC auth environment variable is missing."""


@dataclass(frozen=True)
class EntraOidcConfig:
    tenant_id: str
    authority_host: str = DEFAULT_AUTHORITY_HOST
    u2m_client_id: str | None = None
    u2m_client_secret: str | None = None
    m2m_client_id: str | None = None
    m2m_client_secret: str | None = None
    uc_audience: str | None = None
    uc_api_scope: str | None = None

    @classmethod
    def load(cls, env: Mapping[str, str] | None = None) -> "EntraOidcConfig | None":
        """Build the config from the environment; None when ENTRA_TENANT_ID is unset."""
        env = os.environ if env is None else env
        if not env.get(TENANT_ID, "").strip():
            return None
        return cls.from_env(env)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "EntraOidcConfig":
        env = os.environ if env is None else env
        tenant_id = env.get(TENANT_ID, "").strip()
        if not tenant_id:
            raise AuthConfigError(
                f"{TENANT_ID} is required (see docs/adr/0009-entra-id-oidc-fixture.md)"
            )
        return cls(
            tenant_id=tenant_id,
            authority_host=env.get(AUTHORITY_HOST, "").strip() or DEFAULT_AUTHORITY_HOST,
            u2m_client_id=env.get(U2M_CLIENT_ID) or None,
            u2m_client_secret=env.get(U2M_CLIENT_SECRET) or None,
            m2m_client_id=env.get(M2M_CLIENT_ID) or None,
            m2m_client_secret=env.get(M2M_CLIENT_SECRET) or None,
            uc_audience=env.get(UC_AUDIENCE) or None,
            uc_api_scope=env.get(UC_API_SCOPE) or None,
        )

    @property
    def authority(self) -> str:
        return f"{self.authority_host.rstrip('/')}/{self.tenant_id}"

    @property
    def issuer(self) -> str:
        return f"{self.authority}/v2.0"

    @property
    def authorize_url(self) -> str:
        return f"{self.authority}/oauth2/v2.0/authorize"

    @property
    def token_url(self) -> str:
        return f"{self.authority}/oauth2/v2.0/token"

    @property
    def jwks_uri(self) -> str:
        return f"{self.authority}/discovery/v2.0/keys"

    def uc_server_env(self) -> dict[str, str]:
        """UC 0.8 server settings as UC_* env vars (no secrets)."""
        props = {
            "UC_SERVER_AUTHORIZATION": "enable",
            "UC_SERVER_AUTHORIZATION_URL": self.authorize_url,
            "UC_SERVER_TOKEN_URL": self.token_url,
            "UC_SERVER_ALLOWED_ISSUERS": self.issuer,
        }
        if self.u2m_client_id:
            props["UC_SERVER_CLIENT_ID"] = self.u2m_client_id
        if self.uc_audience:
            props["UC_SERVER_AUDIENCES"] = self.uc_audience
        return props

    def uc_cli_env(self) -> dict[str, str]:
        """U2M `bin/uc auth login` env: the confidential client secret stays in env."""
        return {"UC_SERVER_CLIENT_SECRET": self.u2m_client_secret} if self.u2m_client_secret else {}

    def spark_catalog_conf(
        self, catalog: str, catalog_url: str, token: str | None = None
    ) -> dict[str, str]:
        """Spark catalog auth properties: U2M bearer token, else M2M OAuth exchange."""
        prefix = f"spark.sql.catalog.{catalog}"
        static_token = token if token is not None else os.environ.get(UC_TOKEN, "")
        if static_token:
            return {f"{prefix}.token": static_token}
        if self.m2m_client_id and self.m2m_client_secret:
            conf = {
                f"{prefix}.auth.type": "oauth",
                f"{prefix}.auth.oauth.uri": self.token_url,
                f"{prefix}.auth.oauth.clientId": self.m2m_client_id,
                f"{prefix}.auth.oauth.clientSecret": self.m2m_client_secret,
                f"{prefix}.auth.exchangeForUcToken": "true",
                f"{prefix}.auth.catalogUri": catalog_url,
            }
            if self.uc_api_scope:
                conf[f"{prefix}.auth.oauth.scope"] = self.uc_api_scope
            return conf
        return {f"{prefix}.token": ""}

    def trino_oidc_properties(self) -> dict[str, str]:
        """Trino server OIDC placeholders for Entra ID (serving work, AC-26)."""
        props = {
            "http-server.authentication.type": "OAUTH2",
            "http-server.authentication.oauth2.issuer": self.issuer,
            "http-server.authentication.oauth2.scopes": "openid",
        }
        if self.u2m_client_id:
            props["http-server.authentication.oauth2.client-id"] = self.u2m_client_id
        if self.u2m_client_secret:
            props["http-server.authentication.oauth2.client-secret"] = self.u2m_client_secret
        if self.uc_audience:
            props["http-server.authentication.oauth2.audience"] = self.uc_audience
        return props


def fetch_client_credentials_token(
    config: EntraOidcConfig, *, timeout: int = 30
) -> str:
    """M2M: acquire a service-principal access token from Entra ID.

    Needs a real tenant (ENTRA_M2M_CLIENT_ID + ENTRA_M2M_CLIENT_SECRET + scope).
    """
    if not (config.m2m_client_id and config.m2m_client_secret):
        raise AuthConfigError(
            f"{M2M_CLIENT_ID} and {M2M_CLIENT_SECRET} are required for the M2M token"
        )
    form = {
        "grant_type": "client_credentials",
        "client_id": config.m2m_client_id,
        "client_secret": config.m2m_client_secret,
    }
    if config.uc_api_scope:
        form["scope"] = config.uc_api_scope
    request = urllib.request.Request(
        config.token_url,
        data=urllib.parse.urlencode(form).encode(),
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read())["access_token"]
