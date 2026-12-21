"""AC-1, AC-2, TC-39..TC-42: finance dbt silver models, quarantine reasons, SCD2 history."""

from __future__ import annotations

import pytest

from data_platform import batch
from data_platform.io import writers


def _read(spark, lake, layer, entity):
    return spark.read.format("delta").load(str(lake / "finance" / layer / entity))


def _reason_counts(q):
    return {r["reason_code"]: r["count"] for r in q.groupBy("reason_code").count().collect()}


def test_clean_applicants_rejects_and_dedupes(spark, finance_dbt_lake):
    """TC-39: applicants dedupe and quarantine null_key/invalid_rating/duplicate."""
    lake = finance_dbt_lake["lake"]
    clean = _read(spark, lake, "silver", "applicants")
    assert sorted(r["applicant_id"] for r in clean.collect()) == ["A1", "A2", "A4"]
    q = _read(spark, lake, "silver", "applicants_quarantine")
    assert _reason_counts(q) == {"duplicate": 1, "invalid_rating": 1, "null_key": 1}
    assert q.filter("source_table = 'silver_applicants'").count() == q.count()


def test_clean_lcs_rejects_all_faults(spark, finance_dbt_lake):
    """TC-40: letters of credit reject every dirty reason and keep valid rows."""
    lake = finance_dbt_lake["lake"]
    clean = _read(spark, lake, "silver", "letters_of_credit")
    assert sorted(r["lc_id"] for r in clean.collect()) == ["L1", "L2"]
    q = _read(spark, lake, "silver", "letters_of_credit_quarantine")
    assert _reason_counts(q) == {
        "bad_amount": 1,
        "bad_timestamp": 1,
        "duplicate": 1,
        "expiry_before_issue": 1,
        "invalid_currency": 1,
        "null_key": 1,
    }
    assert q.filter("source_table = 'silver_letters_of_credit'").count() == q.count()


def test_clean_presentations_rejects_all_faults(spark, finance_dbt_lake):
    """TC-41: presentations reject every dirty reason and keep valid rows."""
    lake = finance_dbt_lake["lake"]
    clean = _read(spark, lake, "silver", "presentations")
    assert sorted(r["presentation_id"] for r in clean.collect()) == ["P1", "P2", "P3"]
    q = _read(spark, lake, "silver", "presentations_quarantine")
    assert _reason_counts(q) == {
        "bad_amount": 1,
        "bad_timestamp": 1,
        "duplicate": 1,
        "invalid_discrepancy_code": 1,
        "invalid_doc_type": 1,
        "null_key": 2,
    }
    assert q.filter("source_table = 'silver_presentations'").count() == q.count()


def test_clean_stage_routes_via_store(spark, finance_dbt_lake):
    """TC-42: clean rows land in finance/silver Delta; rejects in quarantine Delta."""
    lake = finance_dbt_lake["lake"]
    for entity in ("applicants", "letters_of_credit", "presentations"):
        silver_path = lake / "finance" / "silver" / entity
        quarantine_path = lake / "finance" / "silver" / f"{entity}_quarantine"
        assert (silver_path / "_delta_log").exists()
        assert (quarantine_path / "_delta_log").exists()
        q = _read(spark, lake, "silver", f"{entity}_quarantine")
        assert q.filter(f"source_table = 'silver_{entity}'").count() == q.count()
        assert not (lake / "shipping").exists()


def test_finance_dbt_schema_tests(finance_dbt_lake):
    """TC-39..TC-41: dbt schema/singular tests pass on the finance fixture."""
    out = finance_dbt_lake["stdout"]
    assert "Completed successfully" in out
    assert "ERROR=0" in out
    assert "gold_lc_exposure_bounds" in out
    assert "unique_silver_applicants_applicant_id" in out


@pytest.fixture(scope="module")
def history_lake(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("finance_scd2") / "lake"
    applicants = spark.createDataFrame(
        [("A1", "Alpha", "US", "A"), ("A2", "Beta", "DE", "B")],
        ["applicant_id", "applicant_name", "country", "credit_rating"],
    )
    writers.write_delta(
        applicants,
        lake / "finance" / "bronze" / "applicants",
        mode="overwrite",
        change_data_feed=True,
    )
    batch.run_dbt(
        "run", select="silver_applicants_history", lake_root=lake, project="finance"
    )
    initial = sorted(
        (r["applicant_id"], r["credit_rating"], r["is_current"])
        for r in _read(spark, lake, "silver", "applicants_history").collect()
    )
    writers.write_delta(
        spark.createDataFrame(
            [("A1", "Alpha", "US", "B"), ("A2", "Beta", "DE", "B"), ("A3", "Gamma", "GB", "C")],
            ["applicant_id", "applicant_name", "country", "credit_rating"],
        ),
        lake / "finance" / "bronze" / "applicants",
        mode="append",
        change_data_feed=True,
    )
    batch.run_dbt(
        "run", select="silver_applicants_history", lake_root=lake, project="finance"
    )
    after_change = [
        (r["applicant_id"], r["credit_rating"], r["is_current"], r["valid_to"])
        for r in _read(spark, lake, "silver", "applicants_history").collect()
    ]
    batch.run_dbt(
        "run", select="silver_applicants_history", lake_root=lake, project="finance"
    )
    after_rerun = [
        (r["applicant_id"], r["credit_rating"], r["is_current"], r["valid_to"])
        for r in _read(spark, lake, "silver", "applicants_history").collect()
    ]
    return {
        "initial": initial,
        "after_change": after_change,
        "after_rerun": after_rerun,
    }


def test_scd2_applicants_history(history_lake):
    """SCD2 snapshot: changed attributes close the old version and add a new one."""
    assert history_lake["initial"] == [("A1", "A", True), ("A2", "B", True)]
    rows = history_lake["after_change"]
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
    assert len(history_lake["after_rerun"]) == len(rows)
