"""Session-scoped dbt behavior fixtures on real temporary Delta lakes.

Fixtures live at session scope in this conftest so splitting tests across
silver/gold files does not multiply dbt runs.
"""

import pytest

from data_platform import batch
from data_platform.io import writers
from tests.behavior.dbt.helpers import (
    FINANCE_APPLICANT_COLS,
    FINANCE_DISCREPANCY_FACT_ROWS,
    FINANCE_PRESENTATION_COLS,
    FINANCE_PRESENTATION_REASON_ROWS,
    VESSEL_COLS,
    control_versions,
    history_versions,
    read_table,
    sorted_rows,
    write_finance_bronze,
    write_shipping_bronze,
)


@pytest.fixture(scope="session")
def base_lake(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("dbt_base") / "lake"
    write_shipping_bronze(spark, lake)
    batch.run_dbt("build", select="tag:silver tag:gold", lake_root=lake, project="shipping")
    return {"lake": lake}


@pytest.fixture(scope="session")
def incremental_state(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("dbt_incremental") / "lake"
    write_shipping_bronze(spark, lake)
    select = "silver_vessels silver_vessels_quarantine"
    hist = lake / "shipping" / "silver" / "vessels"
    qhist = lake / "shipping" / "silver" / "vessels_quarantine"

    def snapshot():
        silver = sorted_rows(read_table(spark, lake, "shipping", "silver", "vessels"), VESSEL_COLS)
        quarantine = sorted_rows(
            read_table(spark, lake, "shipping", "silver", "vessels_quarantine"),
            ["vessel_id", "reason_code", "source_table"],
        )
        return {"silver": silver, "quarantine": quarantine}

    batch.run_dbt("run", select=select, lake_root=lake, project="shipping")
    initial = snapshot()
    control_initial = control_versions(spark, lake)
    history_initial = history_versions(spark, hist)

    # Append-only bronze change: one new valid vessel and one bad-teu vessel.
    writers.write_delta(
        spark.createDataFrame([("V6", "9666666", 3000), ("V7", "9777777", -1)], VESSEL_COLS),
        lake / "shipping" / "bronze" / "vessels",
        mode="append",
        change_data_feed=True,
    )
    window = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 1)
        .option("endingVersion", 1)
        .load(str(lake / "shipping" / "bronze" / "vessels"))
    )

    batch.run_dbt("run", select=select, lake_root=lake, project="shipping")
    after_change = snapshot()
    control_after_change = control_versions(spark, lake)
    history_after_change = history_versions(spark, hist)
    qhistory_after_change = history_versions(spark, qhist)

    batch.run_dbt("run", select=select, lake_root=lake, project="shipping")
    after_rerun = snapshot()
    control_after_rerun = control_versions(spark, lake)
    history_after_rerun = history_versions(spark, hist)
    qhistory_after_rerun = history_versions(spark, qhist)

    batch.run_dbt(
        "run", select=select, lake_root=lake, full_refresh=True, project="shipping"
    )
    after_full_refresh = snapshot()
    control_after_full_refresh = control_versions(spark, lake)

    return {
        "lake": lake,
        "initial": initial,
        "window_rows": sorted_rows(window, ["vessel_id", "_change_type"]),
        "after_change": after_change,
        "control_initial": control_initial,
        "control_after_change": control_after_change,
        "history_initial": history_initial,
        "history_after_change": history_after_change,
        "qhistory_after_change": qhistory_after_change,
        "after_rerun": after_rerun,
        "control_after_rerun": control_after_rerun,
        "history_after_rerun": history_after_rerun,
        "qhistory_after_rerun": qhistory_after_rerun,
        "after_full_refresh": after_full_refresh,
        "control_after_full_refresh": control_after_full_refresh,
    }


@pytest.fixture(scope="session")
def finance_dbt_lake(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("finance_dbt") / "lake"
    write_finance_bronze(spark, lake)
    batch.run_dbt("build", select="tag:silver tag:gold", lake_root=lake, project="finance")
    return {"lake": lake}


@pytest.fixture(scope="session")
def finance_reason_lake(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("finance_reason") / "lake"
    writers.write_delta(
        spark.createDataFrame(FINANCE_PRESENTATION_REASON_ROWS, FINANCE_PRESENTATION_COLS),
        lake / "finance" / "bronze" / "presentations",
        mode="overwrite",
        change_data_feed=True,
    )
    batch.run_dbt(
        "build",
        select="silver_presentations silver_presentations_quarantine",
        lake_root=lake,
        project="finance",
    )
    return {"lake": lake}


@pytest.fixture(scope="session")
def finance_discrepancy_lake(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("finance_discrepancy") / "lake"
    writers.write_delta(
        spark.createDataFrame(FINANCE_DISCREPANCY_FACT_ROWS, FINANCE_PRESENTATION_COLS),
        lake / "finance" / "bronze" / "presentations",
        mode="overwrite",
        change_data_feed=True,
    )
    batch.run_dbt(
        "build",
        select="silver_presentations gold_document_discrepancies_and_causes",
        lake_root=lake,
        project="finance",
    )
    return {"lake": lake}


@pytest.fixture(scope="session")
def finance_history_lake(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("finance_scd2") / "lake"
    applicants = spark.createDataFrame(
        [("A1", "Alpha", "US", "A"), ("A2", "Beta", "DE", "B")],
        FINANCE_APPLICANT_COLS,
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
        for r in read_table(spark, lake, "finance", "silver", "applicants_history").collect()
    )
    writers.write_delta(
        spark.createDataFrame(
            [("A1", "Alpha", "US", "B"), ("A2", "Beta", "DE", "B"), ("A3", "Gamma", "GB", "C")],
            FINANCE_APPLICANT_COLS,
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
        for r in read_table(spark, lake, "finance", "silver", "applicants_history").collect()
    ]
    batch.run_dbt(
        "run", select="silver_applicants_history", lake_root=lake, project="finance"
    )
    after_rerun = [
        (r["applicant_id"], r["credit_rating"], r["is_current"], r["valid_to"])
        for r in read_table(spark, lake, "finance", "silver", "applicants_history").collect()
    ]
    return {"initial": initial, "after_change": after_change, "after_rerun": after_rerun}
