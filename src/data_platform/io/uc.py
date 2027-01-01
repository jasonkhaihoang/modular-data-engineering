from __future__ import annotations

import json
import urllib.error
import urllib.request

DEFAULT_ENV = "dev"
CATALOG = "unity"


def catalog_name(domain: str, env: str = DEFAULT_ENV, catalog: str | None = None) -> str:
    return catalog or f"{domain}_{env}"


def _req(
    base_url: str,
    method: str,
    path: str,
    body: dict | None = None,
    *,
    token: str | None = None,
) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        base_url.rstrip("/") + path,
        data=data,
        method=method,
        headers=headers,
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


def ensure_credential(
    base_url: str,
    name: str,
    payload: dict,
    *,
    token: str | None = None,
) -> None:
    _req(
        base_url,
        "POST",
        "/api/2.1/unity-catalog/credentials",
        {
            "name": name,
            "purpose": "STORAGE",
            "s3_compatible_access_key": payload,
        },
        token=token,
    )


def ensure_external_location(
    base_url: str,
    name: str,
    url: str,
    credential_name: str,
    *,
    endpoint: str | None = None,
    path_style_access: bool | None = None,
    token: str | None = None,
) -> None:
    body: dict = {"name": name, "url": url, "credential_name": credential_name}
    if endpoint:
        body["endpoint"] = endpoint
    if path_style_access is not None:
        body["path_style_access"] = path_style_access
    _req(base_url, "POST", "/api/2.1/unity-catalog/external-locations", body, token=token)


def ensure_catalog(
    base_url: str,
    name: str = CATALOG,
    storage_root: str | None = None,
    *,
    token: str | None = None,
) -> None:
    body: dict = {"name": name}
    if storage_root:
        body["storage_root"] = storage_root
    _req(base_url, "POST", "/api/2.1/unity-catalog/catalogs", body, token=token)


def ensure_schema(
    base_url: str, schema: str, catalog: str = CATALOG, *, token: str | None = None
) -> None:
    _req(
        base_url,
        "POST",
        "/api/2.1/unity-catalog/schemas",
        {"name": schema, "catalog_name": catalog},
        token=token,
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
    # type_json uses Delta's schema names, where the 32-bit type is "integer".
    delta_type = "integer" if text == "int" else text
    return {
        "name": name,
        "type_text": text,
        "type_name": type_name,
        "position": position,
        "type_json": json.dumps(
            {"name": name, "type": delta_type, "nullable": True, "metadata": {}}
        ),
    }


def ensure_table_exists(
    base_url: str, full_name: str, *, token: str | None = None
) -> bool:
    try:
        _req(base_url, "GET", f"/api/2.1/unity-catalog/tables/{full_name}", token=token)
        return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def get_table(base_url: str, full_name: str, *, token: str | None = None) -> dict:
    return _req(base_url, "GET", f"/api/2.1/unity-catalog/tables/{full_name}", token=token)


def register_external(
    base_url: str,
    schema: str,
    table: str,
    columns: list[dict],
    location: str,
    catalog: str = CATALOG,
    *,
    token: str | None = None,
) -> None:
    full_name = f"{catalog}.{schema}.{table}"
    if ensure_table_exists(base_url, full_name, token=token):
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
        token=token,
    )


def list_tables(
    base_url: str, catalog: str, schema: str = "", *, token: str | None = None
) -> list[str]:
    if schema:
        paths = [f"/api/2.1/unity-catalog/tables?catalog_name={catalog}&schema_name={schema}"]
    else:
        schemas = [
            s["name"]
            for s in _req(
                base_url,
                "GET",
                f"/api/2.1/unity-catalog/schemas?catalog_name={catalog}",
                token=token,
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
            for t in _req(base_url, "GET", path, token=token).get("tables", [])
        ]
    return names


def uc_name(
    logical_table: str,
    domain: str,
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


_TYPE_BY_SPARK = {
    "string": ("string", "STRING"),
    "long": ("long", "LONG"),
    "bigint": ("long", "LONG"),
    "integer": ("int", "INT"),
    "int": ("int", "INT"),
    "double": ("double", "DOUBLE"),
    "float": ("float", "FLOAT"),
    "boolean": ("boolean", "BOOLEAN"),
    "timestamp": ("timestamp", "TIMESTAMP"),
    "date": ("date", "DATE"),
}


def _column_from_delta_field(field: dict, position: int) -> dict:
    spark_type = str(field.get("type", "string"))
    text, type_name = _TYPE_BY_SPARK.get(spark_type, ("string", "STRING"))
    if spark_type.startswith("decimal"):
        text, type_name = spark_type, "DECIMAL"
    return {
        "name": field["name"],
        "type_text": text,
        "type_name": type_name,
        "position": position,
        "type_json": json.dumps(field),
        "nullable": field.get("nullable", True),
    }


def delta_log_metadata(table_path) -> tuple[dict, dict]:
    """Return (protocol, metaData) from the latest Delta log actions on disk."""
    from pathlib import Path

    log_dir = Path(table_path) / "_delta_log"
    protocol: dict = {}
    metadata: dict = {}
    for log_file in sorted(log_dir.glob("*.json")):
        for line in log_file.read_text().splitlines():
            if not line.strip():
                continue
            action = json.loads(line)
            if "protocol" in action:
                protocol = action["protocol"]
            if "metaData" in action:
                metadata = action["metaData"]
    if not metadata:
        raise FileNotFoundError(f"no Delta metadata under {log_dir}")
    return protocol, metadata


def latest_iceberg_metadata(table_path) -> tuple[str, dict]:
    from pathlib import Path

    files = sorted(
        (Path(table_path) / "metadata").glob("*.metadata.json"),
        key=lambda p: p.stat().st_mtime,
    )
    if not files:
        raise FileNotFoundError(f"no UniForm Iceberg metadata under {table_path}/metadata")
    latest = files[-1].resolve()
    return latest.as_uri(), json.loads(latest.read_text())


def latest_delta_version(table_path) -> int:
    """Latest Delta commit version from the log file names."""
    from pathlib import Path

    versions = [
        int(p.stem)
        for p in (Path(table_path) / "_delta_log").glob("*.json")
        if p.stem.isdigit()
    ]
    if not versions:
        raise FileNotFoundError(f"no Delta commits under {table_path}/_delta_log")
    return max(versions)


def uniform_freshness(table_path) -> dict[str, int]:
    """UniForm async conversion freshness: Delta version vs Iceberg sidecar version.

    UC 0.8 caps an external table's stored ``converted-delta-version`` at 0/1
    (ADR 0008), so freshness is measured from the Iceberg metadata sidecar's
    ``delta-version`` property against the latest Delta commit version. The
    sidecar can lag/coalesce rapid commits; native Iceberg ``*_rt`` tables have
    no such lag.
    """
    metadata_location, metadata = latest_iceberg_metadata(table_path)
    converted = int(metadata.get("properties", {}).get("delta-version", 0))
    latest = latest_delta_version(table_path)
    return {
        "delta_version": latest,
        "iceberg_delta_version": converted,
        "lag": max(0, latest - converted),
    }


def _delta_last_commit_ms(table_path) -> int:
    """Latest Delta commit timestamp in ms (falls back to metadata createdTime)."""
    import time
    from pathlib import Path

    latest = 0
    for log_file in sorted((Path(table_path) / "_delta_log").glob("*.json")):
        for line in log_file.read_text().splitlines():
            if not line.strip():
                continue
            action = json.loads(line)
            commit = action.get("commitInfo")
            if commit and commit.get("timestamp"):
                latest = max(latest, int(commit["timestamp"]))
    return latest or int(time.time() * 1000)


def publish_uniform_table(
    base_url: str,
    catalog: str,
    schema: str,
    table: str,
    table_path,
    now_ms: int | None = None,
) -> None:
    """Publish a path-based Delta UniForm table through UC's Delta API.

    UC 0.8 only persists `uniform` metadata on the Delta API create
    (`/delta/v1/catalogs/{catalog}/schemas/{schema}/tables`), and caps the
    external `converted-delta-version` at 0/1 with no update path for external
    tables, so re-publish refreshes the table pointing at the latest Iceberg
    metadata sidecar.
    """
    import time
    from pathlib import Path

    path = Path(table_path).resolve()
    protocol, metadata = delta_log_metadata(path)
    metadata_location, iceberg_metadata = latest_iceberg_metadata(path)
    schema_json = json.loads(metadata["schemaString"])
    converted = int(iceberg_metadata.get("properties", {}).get("delta-version", 0))
    delta_protocol: dict = {
        "min-reader-version": protocol.get("minReaderVersion", 1),
        "min-writer-version": protocol.get("minWriterVersion", 2),
    }
    if protocol.get("readerFeatures") is not None:
        delta_protocol["reader-features"] = protocol["readerFeatures"]
    if protocol.get("writerFeatures") is not None:
        delta_protocol["writer-features"] = protocol["writerFeatures"]
    ensure_catalog(base_url, catalog)
    ensure_schema(base_url, schema, catalog=catalog)
    delete_table(base_url, f"{catalog}.{schema}.{table}")
    body = {
        "name": table,
        "location": path.as_uri(),
        "table-type": "EXTERNAL",
        "columns": schema_json,
        "protocol": delta_protocol,
        "properties": metadata.get("configuration", {}),
        "last-commit-timestamp-ms": _delta_last_commit_ms(path),
        "uniform": {
            "iceberg": {
                "metadata-location": metadata_location,
                "converted-delta-version": 0 if converted == 0 else 1,
                "converted-delta-timestamp": now_ms or int(time.time() * 1000),
            }
        },
    }
    _req(base_url, "POST", f"/api/2.1/unity-catalog/delta/v1/catalogs/{catalog}/schemas/{schema}/tables", body)
