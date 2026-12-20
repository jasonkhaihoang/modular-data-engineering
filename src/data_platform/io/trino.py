from __future__ import annotations

import argparse
import json
import os
import time
import urllib.request

DEFAULT_URL = "http://localhost:8081"
DEFAULT_DOMAIN = "shipping"
DEFAULT_TABLES = ("port_performance", "voyage_economics", "container_journeys")


def _url(url: str | None) -> str:
    return (url or os.environ.get("TRINO_URL", DEFAULT_URL)).rstrip("/")


def query(sql: str, url: str | None = None) -> list[list[object]]:
    base = _url(url)
    request = urllib.request.Request(
        f"{base}/v1/statement",
        data=sql.encode(),
        headers={"X-Trino-User": "shipping-mart"},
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
    domain: str = DEFAULT_DOMAIN,
    tables: tuple[str, ...] = DEFAULT_TABLES,
    env: str | None = None,
    url: str | None = None,
    catalog: str | None = None,
) -> None:
    env = env or os.environ.get("ENV", "dev")
    catalog = catalog or f"{domain}_{env}"
    query(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold", url)
    root = f"file:///opt/uc-data/lake/{domain}/gold"
    for table in tables:
        try:
            query(
                f"CALL {catalog}.system.register_table("
                f"schema_name => 'gold', table_name => '{table}', "
                f"table_location => '{root}/{table}')",
                url,
            )
        except RuntimeError as exc:
            if "already exists" not in str(exc):
                raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--domain", default=os.environ.get("DOMAIN", DEFAULT_DOMAIN))
    parser.add_argument("--tables", default=",".join(DEFAULT_TABLES))
    parser.add_argument("--env", default=os.environ.get("ENV", "dev"))
    args = parser.parse_args()
    register_gold_tables(
        domain=args.domain,
        tables=tuple(t for t in args.tables.split(",") if t),
        env=args.env,
    )
