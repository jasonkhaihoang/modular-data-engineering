"""AC-2, AC-3, TC-45, TC-76, TC-77: finance ODCS contracts parse, validate and drive the gates."""

from datetime import datetime
from pathlib import Path

import pytest

from finance.contracts import specs as contract_specs
from finance.contracts.check import ContractBreach, assert_product, enforce_source, load_contract

CONTRACTS = [
    "source_trade_finance",
    "gold_lc_exposure",
    "gold_portfolio_summary",
    "gold_document_discrepancies_and_causes",
]


@pytest.mark.parametrize("name", CONTRACTS)
@pytest.mark.tc("TC-45")
def test_contract_parses_with_required_sections(name):
    """TC-45: every finance contract parses with the ODCS sections."""
    c = load_contract(name)
    assert c["apiVersion"].startswith("v3.2")
    assert c["kind"] == "DataContract"
    for section in ("fundamentals", "schema", "quality", "sla", "team", "roles", "support"):
        assert section in c, f"{name} missing {section}"


@pytest.mark.tc("TC-45", "TC-77")
def test_retired_document_discrepancy_contract_removed():
    """TC-45, TC-77: the old physical aggregate contract is replaced, not kept stale."""
    specs = Path(contract_specs.__file__).resolve().parent
    assert (specs / "gold_document_discrepancies_and_causes.yaml").exists()
    assert not (specs / "gold_document_discrepancies.yaml").exists()


@pytest.mark.tc("TC-45")
def test_contract_ids_unique():
    """TC-45: finance contract IDs are unique."""
    ids = [load_contract(n)["id"] for n in CONTRACTS]
    assert len(set(ids)) == len(CONTRACTS)


@pytest.mark.tc("TC-77")
def test_document_discrepancy_fact_contract_and_gate(spark):
    """TC-77: presentation-grain fact contract exposes nullable reason and gates fields."""
    contract = load_contract("gold_document_discrepancies_and_causes")
    entry = next(
        e
        for e in contract["schema"]
        if e["name"] == "gold_document_discrepancies_and_causes"
    )
    columns = {c["name"]: c for c in entry["columns"]}
    assert set(columns) == {
        "presentation_id",
        "presented_date",
        "doc_type",
        "discrepancy_code",
        "discrepancy_reason",
    }
    assert columns["presentation_id"]["required"] is True
    assert columns["presented_date"]["required"] is True
    assert columns["discrepancy_code"]["required"] is True
    assert columns["discrepancy_reason"]["required"] is False

    df = spark.createDataFrame(
        [
            ("P1", datetime(2024, 2, 10), "INVOICE", "NONE", None),
            (
                "P2",
                datetime(2024, 3, 10),
                "BILL_OF_LADING",
                "LATE_PRESENTATION",
                "CARRIER_DELAY",
            ),
        ],
        ["presentation_id", "presented_date", "doc_type", "discrepancy_code", "discrepancy_reason"],
    )
    assert_product(df, "gold_document_discrepancies_and_causes")
    for bad in (
        [("P3", datetime(2024, 2, 10), "INVOICE", "NONE", "SELLER_PROCESS")],
        [("P4", datetime(2024, 2, 10), "INVOICE", "LATE_PRESENTATION", None)],
        [("P5", datetime(2024, 2, 10), "INVOICE", "OTHER", "UNKNOWN")],
        [("P6", datetime(2024, 2, 10), "PASSPORT", "NONE", None)],
        [("P7", datetime(2024, 2, 10), None, "NONE", None)],
        [("P8", datetime(2024, 2, 10), "INVOICE", None, None)],
    ):
        with pytest.raises(ContractBreach, match="invalid discrepancy"):
            assert_product(
                spark.createDataFrame(bad, df.schema),
                "gold_document_discrepancies_and_causes",
            )
    with pytest.raises(ContractBreach, match="missing columns"):
        assert_product(df.drop("discrepancy_code"), "gold_document_discrepancies_and_causes")
    with pytest.raises(ValueError, match="unknown product contract"):
        assert_product(df, "gold_document_discrepancies")


def _lcs(spark, rows):
    return spark.createDataFrame(
        rows,
        ["lc_id", "applicant_id", "currency", "amount", "issue_date", "expiry_date"],
    )


def _presentations(spark, rows):
    return spark.createDataFrame(
        rows,
        [
            "presentation_id",
            "lc_id",
            "doc_type",
            "amount",
            "presented_date",
            "discrepancy_code",
            "discrepancy_reason",
        ],
    )


@pytest.mark.tc("TC-45", "TC-76")
def test_presentations_source_gate_carries_and_validates_discrepancy_reason(spark):
    """TC-45, TC-76: source contract and gate carry nullable discrepancy_reason."""
    contract = load_contract("source_trade_finance")
    entry = next(e for e in contract["schema"] if e["name"] == "presentations")
    columns = {c["name"]: c for c in entry["columns"]}
    assert columns["discrepancy_reason"]["required"] is False

    df = _presentations(
        spark,
        [
            ("P1", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "NONE", None),
            (
                "P2",
                "L1",
                "BILL_OF_LADING",
                100.0,
                "2024-02-01T00:00:00",
                "LATE_PRESENTATION",
                "CARRIER_DELAY",
            ),
            ("P3", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "NONE", "SELLER_PROCESS"),
            (
                "P4",
                "L1",
                "INVOICE",
                100.0,
                "2024-02-01T00:00:00",
                "AMOUNT_MISMATCH",
                "PORT_DELAY",
            ),
            (
                "P5",
                "L1",
                "INVOICE",
                100.0,
                "2024-02-01T00:00:00",
                "MISSING_DOCUMENT",
                None,
            ),
        ],
    )
    valid, q = enforce_source(df, "source_trade_finance")
    assert sorted(r["presentation_id"] for r in valid.collect()) == ["P1", "P2"]
    assert "discrepancy_reason" in valid.columns
    assert {r["presentation_id"]: r["discrepancy_reason"] for r in valid.collect()} == {
        "P1": None,
        "P2": "CARRIER_DELAY",
    }
    assert q.filter("reason_code = 'invalid_discrepancy_reason'").count() == 3
    assert "discrepancy_reason" in q.columns


@pytest.mark.tc("TC-45")
def test_enforce_source_quarantines_bad_currency(spark):
    """TC-45: source gate quarantines invalid currency and missing columns."""
    df = _lcs(
        spark,
        [
            ("L1", "A1", "USD", 100.0, "2024-01-01T00:00:00", "2024-02-01T00:00:00"),
            ("L2", "A1", "JPY", 100.0, "2024-01-01T00:00:00", "2024-02-01T00:00:00"),
        ],
    )
    valid, q = enforce_source(df, "source_trade_finance")
    assert valid.count() == 1
    assert q.filter("reason_code = 'invalid_currency'").count() == 1
    with pytest.raises(ContractBreach, match="source_trade_finance"):
        enforce_source(df.drop("amount"), "source_trade_finance")
    with pytest.raises(ValueError, match="unknown source contract"):
        enforce_source(df, "source_nope")


_JAN, _FEB = "2024-01-01T00:00:00", "2024-02-01T00:00:00"


@pytest.mark.parametrize(
    ("key", "schema", "rows", "reasons"),
    [
        (
            "applicant_id",
            "applicant_id string, applicant_name string, country string, credit_rating string",
            [("ok", "N", "US", "A"), ("rating", "N", "US", None), (None, "N", "US", None)],
            {"rating": "invalid_rating", None: "null_key"},
        ),
        (
            "lc_id",
            "lc_id string, applicant_id string, currency string, amount double, issue_date string, expiry_date string",
            [
                ("ok", "A1", "USD", 1.0, _JAN, _FEB),
                ("applicant", None, "USD", 1.0, _JAN, _FEB),
                ("currency", "A1", None, 1.0, _JAN, _FEB),
                ("amount", "A1", "USD", None, _JAN, _FEB),
                ("expiry", "A1", "USD", 1.0, _JAN, None),
                ("order", "A1", "USD", 1.0, _FEB, _JAN),
                (None, "A1", "USD", 1.0, _JAN, _FEB),
            ],
            {
                "applicant": "null_key",
                "currency": "invalid_currency",
                "amount": "bad_amount",
                "expiry": "bad_timestamp",
                "order": "expiry_before_issue",
                None: "null_key",
            },
        ),
        (
            "presentation_id",
            "presentation_id string, lc_id string, doc_type string, amount double, presented_date string, discrepancy_code string, discrepancy_reason string",
            [
                ("ok", "L1", "INVOICE", 1.0, _JAN, "NONE", None),
                ("lc", None, "INVOICE", 1.0, _JAN, "NONE", None),
                ("doc", "L1", None, 1.0, _JAN, "NONE", None),
                ("code", "L1", "INVOICE", 1.0, _JAN, None, None),
                ("reason", "L1", "INVOICE", 1.0, _JAN, "LATE_PRESENTATION", None),
                ("date", "L1", "INVOICE", 1.0, None, "NONE", None),
            ],
            {
                "lc": "null_key",
                "doc": "invalid_doc_type",
                "code": "invalid_discrepancy_code",
                "reason": "invalid_discrepancy_reason",
                "date": "bad_timestamp",
            },
        ),
    ],
)
@pytest.mark.tc("TC-102")
def test_every_finance_row_is_valid_or_quarantined(spark, key, schema, rows, reasons):
    """TC-102: null and invalid values are quarantined with the first failed rule."""
    valid, q = enforce_source(spark.createDataFrame(rows, schema), "source_trade_finance")
    assert [r[key] for r in valid.collect()] == ["ok"]
    assert sorted((str(r[key]), r["reason_code"]) for r in q.collect()) == sorted(
        (str(k), v) for k, v in reasons.items()
    )


@pytest.mark.tc("TC-45")
def test_assert_product_rejects_negative_amount(spark):
    """TC-45: product gate rejects negative amounts and out-of-bounds rates."""
    df = spark.createDataFrame(
        [("A1", "US", "A", "USD", 1, 100.0, 50.0, 50.0)],
        [
            "applicant_id",
            "country",
            "credit_rating",
            "currency",
            "lc_count",
            "total_issued",
            "total_drawn",
            "utilization_pct",
        ],
    )
    assert_product(df, "gold_lc_exposure")
    negative = spark.createDataFrame(
        [("A1", "US", "A", "USD", 1, -1.0, 0.0, 0.0)],
        df.columns,
    )
    with pytest.raises(ContractBreach, match="negative total_issued"):
        assert_product(negative, "gold_lc_exposure")
    bad_pct = spark.createDataFrame(
        [("A1", "US", "A", "USD", 1, 100.0, 50.0, 150.0)],
        df.columns,
    )
    with pytest.raises(ContractBreach, match="utilization_pct out of bounds"):
        assert_product(bad_pct, "gold_lc_exposure")
    with pytest.raises(ContractBreach, match="missing columns"):
        assert_product(df.drop("total_drawn"), "gold_lc_exposure")
    with pytest.raises(ValueError, match="unknown product contract"):
        assert_product(df, "gold_nope")


@pytest.mark.tc("TC-45")
def test_yaml_drives_gate_without_code_change(spark, monkeypatch):
    """TC-45: YAML mutation drives the source/product gates without code change."""
    import finance.contracts.check as check_mod

    df = _lcs(
        spark,
        [("L1", "A1", "USD", 100.0, "2024-01-01T00:00:00", "2024-02-01T00:00:00")],
    )
    valid, _ = enforce_source(df, "source_trade_finance")
    assert valid.count() == 1
    product = spark.createDataFrame(
        [("A1", "US", "A", "USD", 1, 100.0, 50.0, 50.0)],
        [
            "applicant_id",
            "country",
            "credit_rating",
            "currency",
            "lc_count",
            "total_issued",
            "total_drawn",
            "utilization_pct",
        ],
    )
    assert_product(product, "gold_lc_exposure")

    real_load = check_mod.load_contract

    def patched(name):
        c = real_load(name)
        for entry in c["schema"]:
            entry["columns"].append(
                {"name": "new_field", "type": "string", "required": True}
            )
        return c

    monkeypatch.setattr(check_mod, "load_contract", patched)
    with pytest.raises(ContractBreach, match=r"source_trade_finance.*new_field"):
        enforce_source(df, "source_trade_finance")
    with pytest.raises(ContractBreach, match=r"gold_lc_exposure.*new_field"):
        assert_product(product, "gold_lc_exposure")
