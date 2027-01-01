"""TC-82: bronze single-writer boundaries and dbt catalog-reset safety."""
from __future__ import annotations

import tempfile
from pathlib import Path

import pytest
import yaml

from data_platform.dbt_plan import is_disposable_lake
from finance.pipeline import validate_batch_sources as validate_finance_batch_sources
from shipping.cdc import CDC_ENTITIES as SHIPPING_CDC
from shipping.pipeline import BATCH_ENTITIES, run_batch_ingest

REPO = Path(__file__).resolve().parents[2]


@pytest.mark.tc("TC-82")
def test_shipping_batch_ingest_rejects_cdc_owned_entities():
    assert set(BATCH_ENTITIES).isdisjoint(SHIPPING_CDC)
    with pytest.raises(ValueError, match="CDC-owned bronze"):
        run_batch_ingest(
            object(), entities=["vessels"], read_fn=lambda entity: pytest.fail("source was read")
        )


@pytest.mark.tc("TC-82")
def test_finance_batch_preflight_rejects_cdc_owned_entities():
    assert validate_finance_batch_sources() == []
    with pytest.raises(ValueError, match="CDC-owned bronze"):
        validate_finance_batch_sources(["applicants"])


@pytest.mark.tc("TC-82")
def test_dbt_prepare_tables_excludes_bronze():
    for project in ("shipping", "finance"):
        document = yaml.safe_load((REPO / "dbt" / project / "dbt_project.yml").read_text())
        layers = {layer for layer, _ in document["vars"]["prepare_tables"]}
        assert "bronze" not in layers, project
    control = (REPO / "dbt" / "shared" / "macros" / "control.sql").read_text()
    assert "prepare_tables must not include bronze tables" in control
    assert "env_var('DBT_RESET_CATALOG', 'false')" in control


@pytest.mark.tc("TC-82")
def test_catalog_reset_only_for_temp_lakes():
    temp = Path(tempfile.gettempdir())
    assert is_disposable_lake(temp / "lake", temp, {}) is True
    assert is_disposable_lake(REPO / "data" / "lake", temp, {}) is False
    assert is_disposable_lake("s3a://lake", temp, {}) is False
    assert is_disposable_lake("s3a://lake", temp, {"DBT_ALLOW_CATALOG_RESET": "true"}) is True
