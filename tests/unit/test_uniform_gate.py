"""AC-12, AC-26, TC-27, TC-64: no-HMS UniForm gate catalog config (pure, no services)."""
import pytest

from pathlib import Path

GATE_CATALOG = "uniform_gate"
CATALOG_DIR = Path(__file__).resolve().parents[2] / "trino" / "catalog"


def _props(name: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in (CATALOG_DIR / f"{name}.properties").read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


@pytest.mark.tc("TC-64")
def test_uniform_gate_trino_config_has_no_standing_keys():
    """TC-64, AC-26: the gate catalog is UC Iceberg REST, read-only, key-free."""
    props = _props(GATE_CATALOG)
    assert props["connector.name"] == "iceberg"
    assert props["iceberg.catalog.type"] == "rest"
    assert props["iceberg.rest-catalog.uri"].endswith("/api/2.1/unity-catalog/iceberg")
    assert props["iceberg.rest-catalog.warehouse"] == GATE_CATALOG
    assert props["iceberg.security"] == "read_only"
    assert props["fs.local.enabled"] == "true"
    for path in CATALOG_DIR.glob("*.properties"):
        for key in _props(path.stem):
            assert "access-key" not in key.lower(), f"{path.name}: {key}"
            assert "secret-key" not in key.lower(), f"{path.name}: {key}"
