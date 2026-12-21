"""Native Iceberg RT sink through the Unity Catalog Iceberg REST catalog.

Near-real-time gold (`gold_*_rt`) tables are **native Iceberg** tables written
by Spark via UC's Iceberg REST endpoint — no Delta, no UniForm conversion lag.
Trino reads the same tables through the same UC Iceberg REST catalog.
"""

from __future__ import annotations

import os

ICEBERG_SPARK_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0"
DEFAULT_CATALOG = "uc_iceberg"
DEFAULT_REST_URI = os.environ.get(
    "UC_ICEBERG_REST_URI", "http://localhost:8082/api/2.1/unity-catalog/iceberg"
)


def rest_uri(catalog_url: str | None = None, rest_uri_value: str | None = None) -> str:
    if rest_uri_value:
        return rest_uri_value
    if catalog_url:
        return catalog_url.rstrip("/") + "/api/2.1/unity-catalog/iceberg"
    return os.environ.get("UC_ICEBERG_REST_URI", DEFAULT_REST_URI)


def catalog_conf(
    *,
    alias: str = DEFAULT_CATALOG,
    rest_uri_value: str | None = None,
    warehouse: str = "shipping_dev",
    token: str | None = None,
    catalog_url: str | None = None,
) -> dict[str, str]:
    """Spark catalog config for a native Iceberg REST catalog pointed at UC."""
    uri = rest_uri(catalog_url, rest_uri_value)
    prefix = f"spark.sql.catalog.{alias}"
    conf = {
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": uri,
        f"{prefix}.warehouse": warehouse,
    }
    # UC Iceberg REST accepts the bearer token (empty locally); Entra OIDC tokens
    # are supplied via UC_TOKEN when a real tenant is configured (ADR 0009).
    bearer = token if token is not None else os.environ.get("UC_TOKEN", "")
    if bearer:
        conf[f"{prefix}.token"] = bearer
    return conf


def spark_package() -> str:
    return ICEBERG_SPARK_PACKAGE


def full_name(alias: str, namespace: str, table: str) -> str:
    return f"{alias}.{namespace}.{table}"


def create_table_sql(
    alias: str,
    namespace: str,
    table: str,
    columns: list[tuple[str, str]] | tuple[tuple[str, str], ...],
    *,
    properties: dict[str, str] | None = None,
) -> str:
    """`CREATE TABLE IF NOT EXISTS ... USING iceberg` — no Delta/UniForm properties."""
    cols = ", ".join(f"{name} {spark_type}" for name, spark_type in columns)
    sql = (
        f"CREATE TABLE IF NOT EXISTS {full_name(alias, namespace, table)} ({cols}) "
        "USING iceberg"
    )
    if properties:
        pairs = ", ".join(f"'{k}' = '{v}'" for k, v in properties.items())
        sql += f" TBLPROPERTIES ({pairs})"
    return sql


def is_native_iceberg_sql(sql: str) -> bool:
    lowered = sql.lower()
    return "using iceberg" in lowered and not any(
        token in lowered
        for token in (
            "using delta",
            "delta.",
            "universalformat",
            "icebergcompat",
        )
    )
