"""AC-12, AC-26, TC-27, TC-64: service-backed no-HMS UniForm validation gate (opt-in).

The gate writes under `data/lake/_gate` (isolated from domain lake paths) and
creates `uniform_gate.gold.gate_probe` in Unity Catalog; each run drops and
recreates the probe table. Skips when Unity Catalog or Trino is down.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

import pytest

from data_platform.io import trino, uc

pytestmark = pytest.mark.service

CATALOG_URL = os.environ.get("UNITY_CATALOG_URL", "http://localhost:8082")
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8081")
ICEBERG_REST = f"{CATALOG_URL}/api/2.1/unity-catalog/iceberg"
GATE_CATALOG = "uniform_gate"
GATE_SCHEMA = "gold"
GATE_TABLE = "gate_probe"
REPO_ROOT = next(
    parent
    for parent in Path(__file__).resolve().parents
    if (parent / "pyproject.toml").exists()
)
GATE_STORAGE = REPO_ROOT / "data" / "lake" / "_gate"

GATE_SCRIPT = """
import json, os
from data_platform.io.spark import get_spark
s = get_spark('uniform-gate', catalog_url=os.environ['UNITY_CATALOG_URL'], catalog='uniform_gate')
try:
    s.sql("DROP TABLE IF EXISTS uniform_gate.gold.gate_probe")
    s.sql(
        "CREATE TABLE uniform_gate.gold.gate_probe (locode STRING, vessel_calls BIGINT) "
        "USING DELTA TBLPROPERTIES ("
        "'delta.enableIcebergCompatV3'='true', "
        "'delta.universalFormat.enabledFormats'='iceberg', "
        "'delta.enableChangeDataFeed'='true')"
    )
    s.sql("INSERT INTO uniform_gate.gold.gate_probe VALUES ('SGSIN', 1), ('NLRTM', 2)")
    s.sql(
        "MERGE INTO uniform_gate.gold.gate_probe t USING ("
        "SELECT 'SGSIN' AS locode, 5 AS vessel_calls UNION ALL SELECT 'CNSHA', 3"
        ") s ON t.locode = s.locode "
        "WHEN MATCHED THEN UPDATE SET t.vessel_calls = s.vessel_calls "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    rows = sorted([r['locode'], int(r['vessel_calls'])] for r in s.table('uniform_gate.gold.gate_probe').collect())
    cdf = s.sql(
        "SELECT locode, vessel_calls, _change_type FROM table_changes("
        "'uniform_gate.gold.gate_probe', 1, 2)"
    ).collect()
    print('GATE_RESULT=' + json.dumps({
        'rows': rows,
        'cdf': sorted([r['locode'], int(r['vessel_calls']), r['_change_type']] for r in cdf),
    }))
finally:
    s.stop()
"""


def _up(url: str, path: str) -> bool:
    try:
        with urllib.request.urlopen(url + path, timeout=3):
            return True
    except Exception:
        return False


@pytest.mark.tc("TC-27", "TC-64")
def test_catalog_managed_uniform_v3_gate():
    """TC-27, TC-64, AC-12, AC-26: catalog-managed UniForm V3 MERGE+CDF+UC REST+Trino."""
    if not _up(CATALOG_URL, "/api/2.1/unity-catalog/catalogs"):
        pytest.skip("Unity Catalog not reachable at " + CATALOG_URL)
    if not _up(TRINO_URL, "/v1/info"):
        pytest.skip("Trino not reachable at " + TRINO_URL)

    uc.ensure_catalog(CATALOG_URL, GATE_CATALOG, storage_root=GATE_STORAGE.resolve().as_uri())
    uc.ensure_schema(CATALOG_URL, GATE_SCHEMA, catalog=GATE_CATALOG)

    env = dict(os.environ, UNITY_CATALOG_URL=CATALOG_URL)
    proc = subprocess.run(
        [sys.executable, "-c", GATE_SCRIPT],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )
    assert proc.returncode == 0, proc.stderr[-3000:]
    lines = [line for line in proc.stdout.splitlines() if line.startswith("GATE_RESULT=")]
    assert lines, proc.stdout[-2000:]
    result = json.loads(lines[-1].split("=", 1)[1])
    assert result["rows"] == [["CNSHA", 3], ["NLRTM", 2], ["SGSIN", 5]]
    change_types = {row[2] for row in result["cdf"]}
    assert {"insert", "update_preimage", "update_postimage"} <= change_types
    assert ["CNSHA", 3, "insert"] in [list(r) for r in result["cdf"]]

    info = uc.get_table(CATALOG_URL, f"{GATE_CATALOG}.{GATE_SCHEMA}.{GATE_TABLE}")
    assert info["table_type"] == "MANAGED"
    assert info["data_source_format"] == "DELTA"
    assert info["properties"]["delta.enableIcebergCompatV3"] == "true"
    assert info["properties"]["delta.universalFormat.enabledFormats"] == "iceberg"
    assert info["properties"]["delta.feature.catalogManaged"] == "supported"

    with urllib.request.urlopen(
        f"{ICEBERG_REST}/v1/catalogs/{GATE_CATALOG}/namespaces/{GATE_SCHEMA}/tables",
        timeout=10,
    ) as response:
        listing = json.loads(response.read())
    names = {item["name"] for item in listing.get("identifiers", [])}
    assert GATE_TABLE in names

    with urllib.request.urlopen(
        f"{ICEBERG_REST}/v1/catalogs/{GATE_CATALOG}/namespaces/{GATE_SCHEMA}/tables/{GATE_TABLE}",
        timeout=10,
    ) as response:
        metadata = json.loads(response.read())
    meta_path = Path(metadata["metadata-location"])
    assert meta_path.exists(), meta_path
    assert metadata["metadata"]["format-version"] == 3

    count = trino.query(f"SELECT count(*) FROM {GATE_CATALOG}.{GATE_SCHEMA}.{GATE_TABLE}", TRINO_URL)
    assert int(count[0][0]) == 3
    rows = trino.query(
        f"SELECT locode, vessel_calls FROM {GATE_CATALOG}.{GATE_SCHEMA}.{GATE_TABLE} ORDER BY locode",
        TRINO_URL,
    )
    assert rows == [["CNSHA", 3], ["NLRTM", 2], ["SGSIN", 5]]
