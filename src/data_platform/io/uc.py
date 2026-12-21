from __future__ import annotations

import json
import urllib.error
import urllib.request

DEFAULT_DOMAIN = "shipping"
DEFAULT_ENV = "dev"
CATALOG = "unity"


def catalog_name(domain: str = DEFAULT_DOMAIN, env: str = DEFAULT_ENV, catalog: str | None = None) -> str:
    return catalog or f"{domain}_{env}"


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
        body = e.read().decode()
        if e.code == 400 and "_ALREADY_EXISTS" in body:
            return {}
        raise urllib.error.HTTPError(
            e.url, e.code, f"{e.msg}: {body}" if body else e.msg, e.headers, None
        ) from None


def ensure_catalog(base_url: str, name: str = CATALOG) -> None:
    _req(base_url, "POST", "/api/2.1/unity-catalog/catalogs", {"name": name})


def ensure_schema(base_url: str, schema: str, catalog: str = CATALOG) -> None:
    _req(
        base_url,
        "POST",
        "/api/2.1/unity-catalog/schemas",
        {"name": schema, "catalog_name": catalog},
    )


_TYPE_NAMES = {
    "StringType": ("string", "STRING"),
    "LongType": ("long", "LONG"),
    "IntegerType": ("int", "INT"),
    "DoubleType": ("double", "DOUBLE"),
    "FloatType": ("float", "FLOAT"),
    "BooleanType": ("boolean", "BOOLEAN"),
    "TimestampType": ("timestamp", "TIMESTAMP"),
    "DateType": ("date", "DATE"),
}


def column_def(name: str, spark_type_name: str, position: int) -> dict:
    text, type_name = _TYPE_NAMES.get(spark_type_name, ("string", "STRING"))
    return {
        "name": name,
        "type_text": text,
        "type_name": type_name,
        "position": position,
        "type_json": json.dumps(
            {"name": name, "type": text, "nullable": True, "metadata": {}}
        ),
    }


def ensure_table_exists(base_url: str, full_name: str) -> bool:
    try:
        _req(base_url, "GET", f"/api/2.1/unity-catalog/tables/{full_name}")
        return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def get_table(base_url: str, full_name: str) -> dict:
    return _req(base_url, "GET", f"/api/2.1/unity-catalog/tables/{full_name}")


def register_external(
    base_url: str,
    schema: str,
    table: str,
    columns: list[dict],
    location: str,
    catalog: str = CATALOG,
) -> None:
    full_name = f"{catalog}.{schema}.{table}"
    if ensure_table_exists(base_url, full_name):
        return
    _req(
        base_url,
        "POST",
        "/api/2.1/unity-catalog/tables",
        {
            "name": table,
            "catalog_name": catalog,
            "schema_name": schema,
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": location,
            "columns": columns,
        },
    )


def list_tables(base_url: str, catalog: str = "shipping_dev", schema: str = "") -> list[str]:
    if schema:
        paths = [f"/api/2.1/unity-catalog/tables?catalog_name={catalog}&schema_name={schema}"]
    else:
        schemas = [
            s["name"]
            for s in _req(
                base_url, "GET", f"/api/2.1/unity-catalog/schemas?catalog_name={catalog}"
            ).get("schemas", [])
        ]
        paths = [
            f"/api/2.1/unity-catalog/tables?catalog_name={catalog}&schema_name={s}"
            for s in schemas
        ]
    names = []
    for path in paths:
        names += [
            f"{catalog}.{t['schema_name']}.{t['name']}"
            for t in _req(base_url, "GET", path).get("tables", [])
        ]
    return names


def uc_name(
    logical_table: str,
    domain: str = DEFAULT_DOMAIN,
    env: str = DEFAULT_ENV,
    catalog: str | None = None,
) -> str:
    layer, _, entity = logical_table.partition("_")
    return f"{catalog_name(domain, env, catalog)}.{layer}.{entity}"


def delete_table(base_url: str, full_name: str) -> None:
    request = urllib.request.Request(
        base_url.rstrip("/") + f"/api/2.1/unity-catalog/tables/{full_name}",
        method="DELETE",
    )
    try:
        urllib.request.urlopen(request, timeout=30).read()
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
