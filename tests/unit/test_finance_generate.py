"""AC-1, AC-9, TC-37, TC-38, TC-76: finance generator pure logic — determinism and injected faults."""
import pytest

from finance.generate import (
    DISCREPANCY_REASONS_BY_CODE,
    FAULTS,
    PRESENTATION_COLUMNS,
)
from finance.generate.generator import generate_all


@pytest.mark.tc("TC-37")
def test_deterministic_same_seed():
    """TC-37: same seed twice yields equal raw finance frames."""
    assert generate_all(7, "tiny") == generate_all(7, "tiny")


@pytest.mark.tc("TC-37")
def test_different_seeds_differ():
    """TC-37: seed 8 differs from seed 7."""
    assert generate_all(7, "tiny")["applicants"] != generate_all(8, "tiny")["applicants"]


@pytest.mark.tc("TC-37")
def test_generated_presentations_include_deterministic_rt_queue_row():
    """TC-37: every generated seed/scale includes a clean B/L late-presentation row."""
    for scale in ("tiny", "small"):
        for seed in (7, 8, 42):
            data = generate_all(seed, scale)
            assert data == generate_all(seed, scale)
            qualifying = [
                row
                for row in data["presentations"]
                if row["doc_type"] == "BILL_OF_LADING"
                and row["discrepancy_code"] == "LATE_PRESENTATION"
                and row["discrepancy_reason"]
                in DISCREPANCY_REASONS_BY_CODE["LATE_PRESENTATION"]
                and row["amount"] > 0
                and row["presented_date"] != "not-a-timestamp"
            ]
            assert qualifying, (seed, scale)


@pytest.mark.tc("TC-38")
def test_faults_injected():
    """TC-38: dirty-data manifest counts injected faults; dirty rows present."""
    data = generate_all(7, "tiny")
    manifest = data["_manifest"]
    assert set(manifest) == set(FAULTS)
    for fault in FAULTS:
        assert manifest[fault] > 0, fault
    applicants = data["applicants"]
    assert len(applicants) > len({row["applicant_id"] for row in applicants})
    assert "Z" in {row["credit_rating"] for row in applicants}
    lcs = data["letters_of_credit"]
    assert "JPY" in {row["currency"] for row in lcs}
    assert any(row["amount"] is not None and row["amount"] <= 0 for row in lcs)
    assert any(row["lc_id"] is None for row in lcs)
    presentations = data["presentations"]
    assert any(row["presented_date"] == "not-a-timestamp" for row in presentations)
    assert any(row["doc_type"] == "PASSPORT" for row in presentations)
    assert any(row["discrepancy_code"] == "OTHER" for row in presentations)


@pytest.mark.tc("TC-76")
def test_presentations_carry_discrepancy_reason():
    """TC-76: generated presentations carry nullable reason allowed by discrepancy_code."""
    assert "discrepancy_reason" in PRESENTATION_COLUMNS
    presentations = generate_all(7, "tiny")["presentations"]
    assert presentations
    for row in presentations:
        assert "discrepancy_reason" in row
        code = row["discrepancy_code"]
        if code not in DISCREPANCY_REASONS_BY_CODE:
            continue
        if code == "NONE":
            assert row["discrepancy_reason"] is None
        else:
            assert row["discrepancy_reason"] in DISCREPANCY_REASONS_BY_CODE[code]
    assert any(row["discrepancy_code"] == "NONE" for row in presentations)
    assert any(row["discrepancy_reason"] is not None for row in presentations)
