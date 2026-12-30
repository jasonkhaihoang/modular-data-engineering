"""TC-20, TC-52: logical table path validation and lake-root override (pure)."""

import pytest

from data_platform.io import uc
from data_platform.io.layout import AddressLayout


@pytest.mark.tc("TC-20")
def test_delta_path_validation_and_override(tmp_path):
    assert AddressLayout("finance", tmp_path / "prod").table_path("gold_lc_exposure") == (
        tmp_path / "prod" / "finance" / "gold" / "lc_exposure"
    )
    assert AddressLayout("finance", tmp_path / "tmp").table_path("gold_lc_exposure") == (
        tmp_path / "tmp" / "finance" / "gold" / "lc_exposure"
    )
    layout = AddressLayout("finance", tmp_path / "prod")
    for bad in ("", "gold", "unknown_entity", "raw"):
        with pytest.raises(ValueError, match="unknown logical table"):
            layout.table_path(bad)


@pytest.mark.tc("TC-52")
def test_catalog_names_per_domain_env():
    assert uc.catalog_name("shipping", "dev") == "shipping_dev"
    assert uc.catalog_name("finance", "prod") == "finance_prod"
    assert uc.catalog_name("shipping", "dev", catalog="custom") == "custom"
