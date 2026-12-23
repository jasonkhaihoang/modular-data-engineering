"""AC-2, AC-3, TC-45: finance ODCS contracts parse, validate and drive the gates."""

import pytest
import yaml

from finance.contracts.check import ContractBreach, assert_product, enforce_source, load_contract

CONTRACTS = [
    "source_trade_finance",
    "gold_lc_exposure",
    "gold_portfolio_summary",
    "gold_document_discrepancies",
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


@pytest.mark.tc("TC-45")
def test_contract_ids_unique():
    """TC-45: finance contract IDs are unique."""
    ids = [load_contract(n)["id"] for n in CONTRACTS]
    assert len(set(ids)) == len(CONTRACTS)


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
