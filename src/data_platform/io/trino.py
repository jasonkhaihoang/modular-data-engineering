from __future__ import annotations

import argparse
import json
import os
import time
import urllib.request

from data_platform.domain_binding import available_domains, load_binding
from data_platform.io import paths, uc
from data_platform.io.layout import AddressLayout

DEFAULT_URL = "http://localhost:8081"


def _url(url: str | None) -> str:
    return (url or os.environ.get("TRINO_URL", DEFAULT_URL)).rstrip("/")


def query(
    sql: str, url: str | None = None, *, token: str | None = None
) -> list[list[object]]:
    base = _url(url)
    if token:
        import base64

        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload))
        user = claims.get("email") or claims.get("preferred_username") or claims.get("sub")
        headers = {"X-Trino-User": user, "Authorization": f"Bearer {token}"}
    else:
        headers = {"X-Trino-User": "mde"}
    request = urllib.request.Request(
        f"{base}/v1/statement",
        data=sql.encode(),
        headers={**headers, "Content-Type": "text/plain"},
        method="POST",
    )
    payload = json.loads(urllib.request.urlopen(request, timeout=30).read())
    rows: list[list[object]] = []
    while True:
        if "error" in payload:
            raise RuntimeError(payload["error"]["message"])
        rows.extend(payload.get("data", []))
        next_uri = payload.get("nextUri")
        if not next_uri:
            return rows
        time.sleep(0.05)
        payload = json.loads(urllib.request.urlopen(next_uri, timeout=30).read())


def register_gold_tables(
    domain: str,
    tables: tuple[str, ...] | None = None,
    env: str | None = None,
    url: str | None = None,
    catalog: str | None = None,
    catalog_url: str | None = None,
) -> dict[str, int]:
    """Publish gold UniForm metadata to UC and verify Trino sees the tables.

    Trino reads ``<domain>_<env>.gold.*`` through UC's Iceberg REST catalog, so
    there is no Trino-side ``register_table`` step: publishing the external
    Delta UniForm table via UC's Delta API is the registration.
    """
    binding = load_binding(domain)
    tables = tuple(tables) if tables is not None else binding.gold_tables
    env = env or os.environ.get("ENV", "dev")
    catalog = catalog or binding.catalog_name(env)
    uc_url = catalog_url or os.environ.get("UNITY_CATALOG_URL")
    if uc_url:
        for table in tables:
            full_name = f"{catalog}.gold.{table}"
            try:
                info = uc.get_table(uc_url, full_name)
            except Exception:
                info = None
            properties = (info or {}).get("properties", {})
            is_catalog_managed = bool(info) and (
                info.get("table_type") == "MANAGED"
                or str(properties.get("delta.feature.catalogManaged", "")).lower() == "supported"
            )
            if not is_catalog_managed:
                uc.publish_uniform_table(
                    uc_url,
                    catalog=catalog,
                    schema="gold",
                    table=table,
                    table_path=AddressLayout(
                        domain, paths.lake_root_from_env()
                    ).table_path(f"gold_{table}"),
                )
    counts: dict[str, int] = {}
    for table in tables:
        try:
            rows = query(f"SELECT count(*) FROM {catalog}.gold.{table}", url)
        except RuntimeError as exc:
            raise RuntimeError(
                f"{catalog}.gold.{table} is not visible through Trino via UC Iceberg REST: {exc}"
            ) from None
        counts[table] = int(rows[0][0])
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--domain", choices=available_domains(), required=True)
    parser.add_argument("--tables", default=None)
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    parser.add_argument(
        "--catalog-url", default=os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
    )
    args = parser.parse_args()
    counts = register_gold_tables(
        domain=args.domain,
        tables=tuple(t for t in args.tables.split(",") if t) if args.tables else None,
        env=args.env,
        catalog_url=args.catalog_url,
    )
    print("trino gold counts:", counts)
