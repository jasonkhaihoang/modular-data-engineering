"""AC-1, AC-2, TC-14, TC-39..TC-42, TC-76, TC-81: finance dbt silver models, quarantine reasons, SCD2 history."""

from __future__ import annotations
import pytest

from data_platform import batch
from tests.behavior.dbt.helpers import read_table, reason_counts


@pytest.mark.tc("TC-39")
def test_clean_applicants_rejects_and_dedupes(spark, finance_dbt_lake):
    """TC-39: applicants dedupe and quarantine null_key/invalid_rating/duplicate."""
    lake = finance_dbt_lake["lake"]
    clean = read_table(spark, lake, "finance", "silver", "applicants")
    assert sorted(r["applicant_id"] for r in clean.collect()) == ["A1", "A2", "A4"]
    q = read_table(spark, lake, "finance", "silver", "applicants_quarantine")
    assert reason_counts(q) == {"duplicate": 1, "invalid_rating": 1, "null_key": 1}
    assert q.filter("source_table = 'silver_applicants'").count() == q.count()


@pytest.mark.tc("TC-40")
def test_clean_lcs_rejects_all_faults(spark, finance_dbt_lake):
    """TC-40: letters of credit reject every dirty reason and keep valid rows."""
    lake = finance_dbt_lake["lake"]
    clean = read_table(spark, lake, "finance", "silver", "letters_of_credit")
    assert sorted(r["lc_id"] for r in clean.collect()) == ["L1", "L2"]
    q = read_table(spark, lake, "finance", "silver", "letters_of_credit_quarantine")
    assert reason_counts(q) == {
        "bad_amount": 1,
        "bad_timestamp": 1,
        "duplicate": 1,
        "expiry_before_issue": 1,
        "invalid_currency": 1,
        "null_key": 1,
    }
    assert q.filter("source_table = 'silver_letters_of_credit'").count() == q.count()


@pytest.mark.tc("TC-41")
def test_clean_presentations_rejects_all_faults(spark, finance_dbt_lake):
    """TC-41: presentations reject every dirty reason and keep valid rows."""
    lake = finance_dbt_lake["lake"]
    clean = read_table(spark, lake, "finance", "silver", "presentations")
    assert sorted(r["presentation_id"] for r in clean.collect()) == ["P1", "P2", "P3"]
    assert {
        r["presentation_id"]: r["discrepancy_reason"] for r in clean.collect()
    } == {"P1": None, "P2": "CARRIER_DELAY", "P3": "SELLER_PROCESS"}
    q = read_table(spark, lake, "finance", "silver", "presentations_quarantine")
    assert reason_counts(q) == {
        "bad_amount": 1,
        "bad_timestamp": 1,
        "duplicate": 1,
        "invalid_discrepancy_code": 1,
        "invalid_doc_type": 1,
        "null_key": 2,
    }
    assert q.filter("source_table = 'silver_presentations'").count() == q.count()


@pytest.mark.tc("TC-42")
def test_clean_stage_routes_via_store(spark, finance_dbt_lake):
    """TC-42: clean rows land in finance/silver Delta; rejects in quarantine Delta."""
    lake = finance_dbt_lake["lake"]
    for entity in ("applicants", "letters_of_credit", "presentations"):
        silver_path = lake / "finance" / "silver" / entity
        quarantine_path = lake / "finance" / "silver" / f"{entity}_quarantine"
        assert (silver_path / "_delta_log").exists()
        assert (quarantine_path / "_delta_log").exists()
        q = read_table(spark, lake, "finance", "silver", f"{entity}_quarantine")
        assert q.filter(f"source_table = 'silver_{entity}'").count() == q.count()
        assert not (lake / "shipping").exists()


@pytest.mark.tc("TC-14", "TC-39", "TC-40", "TC-41", "TC-76")
def test_finance_dbt_schema_tests_pass(finance_dbt_lake):
    """TC-14, TC-39..TC-41, TC-76: dbt schema/singular tests pass on the finance fixture."""
    proc = batch.run_dbt(
        "test",
        select="tag:silver tag:gold",
        lake_root=finance_dbt_lake["lake"],
        project="finance",
    )
    assert proc.returncode == 0


@pytest.mark.tc("TC-81")
def test_scd2_applicants_history(finance_history_lake):
    """TC-81: SCD2 snapshot: changed attributes close the old version and add a new one."""
    assert finance_history_lake["initial"] == [("A1", "A", True), ("A2", "B", True)]
    rows = finance_history_lake["after_change"]
    assert sorted((r[0], r[1], r[2]) for r in rows) == [
        ("A1", "A", False),
        ("A1", "B", True),
        ("A2", "B", True),
        ("A3", "C", True),
    ]
    a1_old = [r for r in rows if r[0] == "A1" and r[1] == "A"][0]
    assert a1_old[3] is not None
    a1_current = [r for r in rows if r[0] == "A1" and r[2]][0]
    assert a1_current[3] is None
    assert len(finance_history_lake["after_rerun"]) == len(rows)


@pytest.mark.tc("TC-76")
def test_clean_presentations_discrepancy_reason_rules(spark, finance_reason_lake):
    """TC-76: allowed reason combinations pass; NONE/non-null and bad combos quarantine."""
    lake = finance_reason_lake["lake"]
    clean = read_table(spark, lake, "finance", "silver", "presentations")
    assert {
        r["presentation_id"]: r["discrepancy_reason"] for r in clean.collect()
    } == {
        "R01": None,
        "R02": "SELLER_PROCESS",
        "R03": "CARRIER_DELAY",
        "R04": "PORT_DELAY",
        "R05": "UNKNOWN",
        "R06": "SELLER_PROCESS",
        "R07": "UNKNOWN",
        "R08": "SELLER_PROCESS",
        "R09": "UNKNOWN",
    }
    for row in clean.collect():
        if row["discrepancy_code"] == "NONE":
            assert row["discrepancy_reason"] is None
        else:
            assert row["discrepancy_reason"] is not None
    q = read_table(spark, lake, "finance", "silver", "presentations_quarantine")
    assert reason_counts(q) == {"invalid_discrepancy_reason": 11}
    assert {r["presentation_id"] for r in q.collect()} == {
        f"R{index:02d}" for index in range(10, 21)
    }
    assert q.filter("source_table = 'silver_presentations'").count() == q.count()


@pytest.mark.tc("TC-76")
def test_presentations_reason_schema_tests_pass(finance_reason_lake):
    """TC-76: dbt silver/quarantine schema and reason-rule tests pass on the matrix."""
    proc = batch.run_dbt(
        "test",
        select="silver_presentations silver_presentations_quarantine",
        lake_root=finance_reason_lake["lake"],
        project="finance",
    )
    assert proc.returncode == 0
