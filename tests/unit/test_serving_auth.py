"""AC-26, TC-65: serving catalog config is read-only with no standing object-store keys."""
import pytest

from pathlib import Path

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


@pytest.mark.tc("TC-65")
def test_serving_catalogs_read_only_without_static_keys():
    """TC-65, AC-26: every serving catalog is read-only UC Iceberg REST with no standing keys."""
    for catalog in ("shipping_dev", "finance_dev"):
        props = _props(catalog)
        assert props["iceberg.security"] == "read_only"
        assert props["iceberg.catalog.type"] == "rest"
        assert not any("access-key" in key or "secret-key" in key for key in props)
    for path in sorted(CATALOG_DIR.glob("*.properties")):
        props = _props(path.stem)
        assert props.get("iceberg.security") == "read_only", path.name
        assert not any(
            "access-key" in key.lower() or "secret-key" in key.lower() for key in props
        ), path.name
