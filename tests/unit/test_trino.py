"""AC-13, AC-26, TC-64, TC-66: Trino catalog config and UniForm freshness metadata logic."""
import pytest

from pathlib import Path

from data_platform.io import uc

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
def test_trino_config_uses_uc_iceberg_rest():
    """TC-64, AC-26: Trino reads gold via the UC Iceberg REST catalog, read-only."""
    for catalog in ("shipping_dev", "finance_dev"):
        props = _props(catalog)
        assert props["connector.name"] == "iceberg"
        assert props["iceberg.catalog.type"] == "rest"
        assert props["iceberg.rest-catalog.uri"] == (
            "http://unitycatalog:8080/api/2.1/unity-catalog/iceberg"
        )
        assert props["iceberg.rest-catalog.warehouse"] == catalog
        assert props["iceberg.security"] == "read_only"
        assert props["iceberg.rest-catalog.vended-credentials-enabled"] == "true"
        assert props["fs.s3.enabled"] == "true"
        assert props["s3.endpoint"] == "${TRINO_S3_ENDPOINT}"
        assert props["s3.path-style-access"] == "true"
        assert "fs.local.enabled" not in props


@pytest.mark.tc("TC-64")
def test_trino_config_has_no_static_s3_keys():
    """TC-64, AC-26: no standing object-store credentials live in any Trino catalog."""
    forbidden = (
        "fs.s3a.access-key",
        "fs.s3a.secret-key",
        "fs.s3.access-key",
        "fs.s3.secret-key",
        "s3.access-key",
        "s3.secret-key",
        "s3.aws-access-key",
        "s3.aws-secret-key",
        "hive.s3.aws-access-key",
        "hive.s3.aws-secret-key",
        "aws.access-key",
        "aws.secret-key",
    )
    for path in sorted(CATALOG_DIR.glob("*.properties")):
        props = _props(path.stem)
        for key in props:
            assert key not in forbidden, f"{path.name} has standing key {key}"
        assert "secret" not in " ".join(props.values()).lower()


@pytest.mark.tc("TC-66")
def test_uniform_freshness_reports_sidecar_lag(tmp_path):
    """TC-66, AC-26: freshness compares the Iceberg sidecar delta-version with Delta commits."""
    table = tmp_path / "table"
    (table / "_delta_log").mkdir(parents=True)
    for version in (0, 1, 2):
        (table / "_delta_log" / f"{version:020d}.json").write_text("{}\n")
    (table / "metadata").mkdir()
    (table / "metadata" / "00000.metadata.json").write_text(
        '{"properties": {"delta-version": 1}}'
    )
    report = uc.uniform_freshness(table)
    assert report == {"delta_version": 2, "iceberg_delta_version": 1, "lag": 1}
