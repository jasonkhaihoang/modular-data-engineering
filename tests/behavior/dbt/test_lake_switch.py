"""TC-99: one Thrift Server serves several temp lakes without mixing their tables."""

from __future__ import annotations

import pytest

from data_platform import batch
from data_platform.io import readers, writers

from tests.behavior.dbt.helpers import (
    FINANCE_APPLICANT_COLS,
    FINANCE_PRESENTATION_COLS,
    FINANCE_PRESENTATION_REASON_ROWS,
)

SILVER = "silver_presentations silver_presentations_quarantine"
HISTORY = "silver_applicants_history"
GOLD = "gold_document_discrepancies_and_causes"
# Lake B holds a strict subset of lake A, so row counts identify the lake.
LAKE_B_ROWS = FINANCE_PRESENTATION_REASON_ROWS[:3]


def _dbt(command: str, lake, select: str) -> None:
    batch.run_dbt(command, select=select, lake_root=lake, project="finance")


def _lake(spark, root, rows):
    writers.write_delta(
        spark.createDataFrame(rows, FINANCE_PRESENTATION_COLS),
        root / "finance" / "bronze" / "presentations",
        mode="overwrite",
        change_data_feed=True,
    )
    return root


@pytest.fixture(scope="module")
def lakes(spark, tmp_path_factory):
    """Lake A built with gold and history, then lake B built with silver only."""
    lake_a = _lake(spark, tmp_path_factory.mktemp("lake_a"), FINANCE_PRESENTATION_REASON_ROWS)
    lake_b = _lake(spark, tmp_path_factory.mktemp("lake_b"), LAKE_B_ROWS)
    writers.write_delta(
        spark.createDataFrame([("A1", "Alpha", "US", "A")], FINANCE_APPLICANT_COLS),
        lake_a / "finance" / "bronze" / "applicants",
        mode="overwrite",
        change_data_feed=True,
    )
    _dbt("run", lake_a, f"{SILVER} {HISTORY} {GOLD}")
    _dbt("run", lake_b, SILVER)
    return lake_a, lake_b


@pytest.mark.tc("TC-99")
def test_dbt_test_reads_the_requested_lake(spark, lakes):
    """A breach in lake A must fail its dbt tests even though lake B was built last."""
    lake_a, lake_b = lakes
    _dbt("test", lake_a, SILVER)

    _dbt("run", lake_b, SILVER)
    path = lake_a / "finance" / "silver" / "presentations"
    duplicate = readers.read_delta(spark, path).limit(1)
    writers.write_delta(duplicate, path, mode="append")
    with pytest.raises(RuntimeError, match="unique_silver_presentations_presentation_id"):
        _dbt("test", lake_a, SILVER)


@pytest.mark.tc("TC-99")
def test_run_after_testing_another_lake_reads_its_own_upstream(spark, lakes):
    """Testing lake A must not leave its silver behind as lake B's gold input."""
    lake_a, lake_b = lakes
    _dbt("run", lake_b, SILVER)
    _dbt("test", lake_a, GOLD)
    _dbt("run", lake_b, GOLD)
    silver = readers.read_delta(spark, lake_b / "finance" / "silver" / "presentations")
    gold = readers.read_delta(
        spark, lake_b / "finance" / "gold" / "document_discrepancies_and_causes"
    )
    assert gold.count() == silver.count()


@pytest.mark.tc("TC-99")
def test_partial_run_does_not_hide_the_lakes_other_tables(lakes):
    """Going back to lake A with a gold-only run must keep its other silver testable."""
    lake_a, lake_b = lakes
    _dbt("run", lake_b, SILVER)
    _dbt("run", lake_a, GOLD)
    _dbt("test", lake_a, HISTORY)
