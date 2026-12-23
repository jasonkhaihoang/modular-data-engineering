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
