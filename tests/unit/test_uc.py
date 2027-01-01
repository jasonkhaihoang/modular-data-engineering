"""AC-12, TC-26: Unity Catalog naming/column metadata mapping and idempotent create handling."""

import io
import urllib.error

import pytest

from data_platform.io import uc


@pytest.mark.tc("TC-26")
def test_uc_column_defs_have_positions():
    col = uc.column_def("teu", "LongType", 3)
    assert col == {
        "name": "teu",
        "type_text": "long",
        "type_name": "LONG",
        "position": 3,
        "type_json": '{"name": "teu", "type": "long", "nullable": true, "metadata": {}}',
    }


@pytest.mark.tc("TC-26")
def test_uc_integer_column_uses_delta_name_in_type_json():
    """Unity Catalog rejects `int` in type_json; Delta's schema name is `integer`."""
    col = uc.column_def("year", "IntegerType", 0)
    assert (col["type_text"], col["type_name"]) == ("int", "INT")
    assert '"type": "integer"' in col["type_json"]


@pytest.mark.tc("TC-26")
def test_uc_name_mapping():
    assert uc.uc_name("bronze_vessels", domain="shipping") == "shipping_dev.bronze.vessels"
    assert (
        uc.uc_name("silver_container_events", domain="shipping")
        == "shipping_dev.silver.container_events"
    )
    assert (
        uc.uc_name("gold_port_performance", domain="shipping")
        == "shipping_dev.gold.port_performance"
    )
    assert uc.uc_name("gold_lc_exposure", domain="finance") == "finance_dev.gold.lc_exposure"
    assert (
        uc.uc_name("gold_document_discrepancies_and_causes", domain="finance")
        == "finance_dev.gold.document_discrepancies_and_causes"
    )


@pytest.mark.tc("TC-26")
def test_uc_ensure_is_idempotent_on_already_exists(monkeypatch):
    """UC 0.8 answers duplicate creates with 400 + *_ALREADY_EXISTS; treat them as no-ops."""

    def already_exists(*args, **kwargs):
        raise urllib.error.HTTPError(
            "http://uc",
            400,
            "Bad Request",
            {},
            io.BytesIO(b'{"error_code":"CATALOG_ALREADY_EXISTS"}'),
        )

    monkeypatch.setattr(uc.urllib.request, "urlopen", already_exists)
    uc.ensure_catalog("http://uc", "shipping_dev")


@pytest.mark.tc("TC-26")
def test_uc_ensure_reraises_other_errors(monkeypatch):
    def bad_request(*args, **kwargs):
        raise urllib.error.HTTPError(
            "http://uc",
            400,
            "Bad Request",
            {},
            io.BytesIO(b'{"error_code":"INVALID_PARAMETER_VALUE"}'),
        )

    monkeypatch.setattr(uc.urllib.request, "urlopen", bad_request)
    with pytest.raises(urllib.error.HTTPError):
        uc.ensure_catalog("http://uc", "shipping_dev")
