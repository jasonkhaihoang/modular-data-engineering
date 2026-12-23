"""TC-20, TC-52: logical table path validation and lake-root override (pure)."""

import pytest

from data_platform.io import paths, uc
from data_platform.io.store import delta_path


@pytest.mark.tc("TC-20")
def test_delta_path_validation_and_override(monkeypatch, tmp_path):
    monkeypatch.setattr(paths, "LAKE_ROOT", tmp_path / "prod")
    assert delta_path("gold_lc_exposure", domain="finance") == (
        tmp_path / "prod" / "finance" / "gold" / "lc_exposure"
    )
    assert delta_path("gold_lc_exposure", domain="finance", lake_root=tmp_path / "tmp") == (
        tmp_path / "tmp" / "finance" / "gold" / "lc_exposure"
    )
    for bad in ("", "gold", "unknown_entity", "raw"):
        with pytest.raises(ValueError, match="unknown logical table"):
            delta_path(bad)


@pytest.mark.tc("TC-52")
def test_catalog_names_per_domain_env():
    assert uc.catalog_name("shipping", "dev") == "shipping_dev"
    assert uc.catalog_name("finance", "prod") == "finance_prod"
    assert uc.catalog_name("shipping", "dev", catalog="custom") == "custom"
