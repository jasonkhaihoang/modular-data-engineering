from __future__ import annotations

import json
import urllib.error
import urllib.request

CATALOG = "unity"


def _req(base_url: str, method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base_url.rstrip("/") + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        if e.code == 409:
            return {}
        raise


def ensure_catalog(base_url: str, name: str = CATALOG) -> None:
    _req(base_url, "POST", "/api/2.1/unity-catalog/catalogs", {"name": name})


def ensure_schema(base_url: str, schema: str, catalog: str = CATALOG) -> None:
    _req(
        base_url,
        "POST",
        "/api/2.1/unity-catalog/schemas",
        {"name": schema, "catalog_name": catalog},
    )


def ensure_table_exists(base_url: str, full_name: str) -> bool:
    try:
        _req(base_url, "GET", f"/api/2.1/unity-catalog/tables/{full_name}")
        return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def list_tables(base_url: str, catalog: str = CATALOG, schema: str = "") -> list[str]:
    path = f"/api/2.1/unity-catalog/tables?catalog_name={catalog}"
    if schema:
        path += f"&schema_name={schema}"
    return [t["name"] for t in _req(base_url, "GET", path).get("tables", [])]


def uc_name(logical_table: str) -> str:
    layer, _, entity = logical_table.partition("_")
    return f"{CATALOG}.{layer}.{entity}"
