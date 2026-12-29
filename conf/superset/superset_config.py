"""Versioned Superset configuration for the local M4 visual-gate prototype (#44).

Prototype-only local configuration: metadata lives in a disposable SQLite file
inside the prototype container, the prototype admin credentials are local
placeholders from Compose env (no real credentials), and Entra ID token
propagation stays M5 (ADR 0009). No secret is committed; override
SUPERSET_SECRET_KEY in your shell/.env if you like.
"""

import os

SECRET_KEY = os.environ.get(
    "SUPERSET_SECRET_KEY", "local_superset_prototype_secret"
)
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "SUPERSET_DATABASE_URI",
    "sqlite:////app/superset_home/superset.db",
)

APP_NAME = "Vesper BI prototype"
# Local REST provisioning logs in with the prototype admin; there is no
# cross-site browser session or external auth boundary in this prototype.
WTF_CSRF_ENABLED = False
ENABLE_PROXY_FIX = True
ROW_LIMIT = 5000
SQLLAB_TIMEOUT = 120
SUPERSET_WEBSERVER_TIMEOUT = 120
# No BI-side caching of Cube SQL results: Cube already enforces no-cache
# pushdown and our dashboards are thin live KPI views over Cube (FR-19).
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}

if os.environ.get("SUPERSET_OIDC_ISSUER"):
    from flask_appbuilder.security.manager import AUTH_OAUTH

    AUTH_TYPE = AUTH_OAUTH
    AUTH_USER_REGISTRATION = True
    AUTH_USER_REGISTRATION_ROLE = "Admin"
    OAUTH_PROVIDERS = [
        {
            "name": "entra",
            "token_key": "access_token",
            "icon": "fa-key",
            "remote_app": {
                "client_id": os.environ.get("SUPERSET_OIDC_CLIENT_ID", "gate-client"),
                "client_secret": os.environ.get("SUPERSET_OIDC_CLIENT_SECRET", "gate-secret"),
                "authorize_url": os.environ.get("SUPERSET_OIDC_AUTHORIZE_URL", ""),
                "access_token_url": os.environ.get("SUPERSET_OIDC_TOKEN_URL", ""),
                "api_base_url": os.environ.get("SUPERSET_OIDC_API_BASE_URL", ""),
                "client_kwargs": {"scope": "openid email profile"},
            },
        }
    ]
