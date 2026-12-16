from __future__ import annotations

import json
import os
import time
import urllib.request

DEFAULT_URL = "http://localhost:8081"
GOLD_TABLES = ("port_performance", "voyage_economics", "container_journeys")
LOCATION_ROOT = "file:///opt/uc-data/lake/gold"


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


def register_gold_tables(url: str | None = None) -> None:
    query("CREATE SCHEMA IF NOT EXISTS unity.gold", url)
    for table in GOLD_TABLES:
        try:
            query(
                "CALL unity.system.register_table("
                f"schema_name => 'gold', table_name => '{table}', "
                f"table_location => '{LOCATION_ROOT}/{table}')",
                url,
            )
        except RuntimeError as exc:
            if "already exists" not in str(exc):
                raise


if __name__ == "__main__":
    register_gold_tables()
