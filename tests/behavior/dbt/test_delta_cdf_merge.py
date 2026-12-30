"""AC-1, AC-24, TC-54, TC-63: shared dbt CDF-window, rerun, full-refresh and SCD2 materialization."""

from __future__ import annotations
from datetime import datetime
import pytest

from data_platform import batch
from data_platform.io import writers
from tests.behavior.dbt.helpers import CPPI_COLS, VESSEL_COLS, read_table


@pytest.mark.tc("TC-54")
def test_incremental_cdf_window(incremental_state):
    """TC-54: incremental model processes only the unprocessed Delta CDF window."""
    rows = incremental_state["window_rows"]
    changed = {row[0] for row in rows}
    assert {"V6", "V7"} <= changed
    assert "V4" not in changed
    assert incremental_state["initial"]["silver"] == [
        ("V1", "9111111", 5000),
        ("V4", "9444444", 2500),
    ]
    assert incremental_state["after_change"]["silver"] == [
        ("V1", "9111111", 5000),
        ("V4", "9444444", 2500),
        ("V6", "9666666", 3000),
    ]
    assert incremental_state["after_change"]["quarantine"] == [
        (None, "null_key", "silver_vessels"),
        ("V1", "duplicate", "silver_vessels"),
        ("V2", "bad_teu", "silver_vessels"),
        ("V3", "bad_teu", "silver_vessels"),
        ("V5", "bad_teu", "silver_vessels"),
        ("V7", "bad_teu", "silver_vessels"),
    ]
    assert incremental_state["control_after_change"][("silver_vessels", "bronze.vessels")] == 1
    assert incremental_state["control_initial"][("silver_vessels", "bronze.vessels")] == 0
    assert max(incremental_state["history_after_change"]) > max(
        incremental_state["history_initial"]
    )


@pytest.mark.tc("TC-54")
def test_rerun_idempotent(incremental_state):
    """TC-54: rerunning with no upstream change adds no rows and no commits."""
    assert incremental_state["after_rerun"] == incremental_state["after_change"]
    assert (
        incremental_state["control_after_rerun"]
        == incremental_state["control_after_change"]
    )
    assert (
        incremental_state["history_after_rerun"]
        == incremental_state["history_after_change"]
    )
    assert (
        incremental_state["qhistory_after_rerun"]
        == incremental_state["qhistory_after_change"]
    )


@pytest.mark.tc("TC-54")
def test_full_refresh(incremental_state):
    """TC-54: full refresh rebuilds the destination from the full upstream snapshot."""
    assert incremental_state["after_full_refresh"]["silver"] == incremental_state["after_change"]["silver"]
    assert (
        incremental_state["after_full_refresh"]["quarantine"]
        == incremental_state["after_change"]["quarantine"]
    )
    assert (
        incremental_state["control_after_full_refresh"]
        == incremental_state["control_after_change"]
    )


@pytest.mark.tc("TC-54")
def test_schema_change_rebuilds_destination(spark, tmp_path):
    """TC-54: additive model-schema changes rebuild from the full upstream snapshot."""
    lake = tmp_path / "lake"
    writers.write_delta(
        spark.createDataFrame([("V1", "9111111", 5000)], VESSEL_COLS),
        lake / "shipping" / "bronze" / "vessels",
        mode="overwrite",
        change_data_feed=True,
    )
    writers.write_delta(
        spark.createDataFrame([("V0", "9000000")], ["vessel_id", "imo"]),
        lake / "shipping" / "silver" / "vessels",
        mode="overwrite",
    )
    writers.write_delta(
        spark.createDataFrame(
            [("silver_vessels", "bronze.vessels", 0, datetime(2024, 1, 1))],
            ["model", "upstream", "last_version", "updated_at"],
        ),
        lake / "shipping" / "control" / "dbt_model_versions",
        mode="overwrite",
    )

    batch.run_dbt("run", select="silver_vessels", lake_root=lake, project="shipping")

    df = read_table(spark, lake, "shipping", "silver", "vessels")
    assert set(VESSEL_COLS) <= set(df.columns)
    assert sorted((r["vessel_id"], r["capacity_teu"]) for r in df.collect()) == [
        ("V1", 5000)
    ]


@pytest.mark.tc("TC-63")
def test_scd2_snapshot(spark, tmp_path):
    """TC-63, AC-24: SCD2 snapshot over the watermark-ingested reference source."""
    lake = tmp_path / "lake"
    bronze = lake / "shipping" / "bronze" / "cppi"
    writers.write_delta(
        spark.createDataFrame(
            [
                ("SGSIN", 2024, 1, 95.0, "2024-01-01T00:00:00"),
                ("NLRTM", 2024, 2, 90.0, "2024-01-01T00:00:00"),
            ],
            CPPI_COLS,
        ),
        bronze,
        mode="overwrite",
        change_data_feed=True,
    )
    batch.run_dbt(
        "run", select="silver_port_reference_history", lake_root=lake, project="shipping"
    )

    def snapshot():
        df = read_table(spark, lake, "shipping", "silver", "port_reference_history")
        return sorted(
            (r["locode"], int(r["year"]), int(r["rank"]), r["is_current"], r["valid_to"])
            for r in df.collect()
        )

    initial = snapshot()
    assert [(r[0], r[1], r[2], r[3]) for r in initial] == [
        ("NLRTM", 2024, 2, True),
        ("SGSIN", 2024, 1, True),
    ]

    writers.write_delta(
        spark.createDataFrame(
            [
                ("SGSIN", 2024, 3, 91.0, "2024-02-01T00:00:00"),
                ("NLRTM", 2024, 2, 90.0, "2024-02-01T00:00:00"),
            ],
            CPPI_COLS,
        ),
        bronze,
        mode="append",
        change_data_feed=True,
    )
    batch.run_dbt(
        "run", select="silver_port_reference_history", lake_root=lake, project="shipping"
    )
    after_change = snapshot()
    assert [(r[0], r[1], r[2], r[3]) for r in after_change] == [
        ("NLRTM", 2024, 2, True),
        ("SGSIN", 2024, 1, False),
        ("SGSIN", 2024, 3, True),
    ]
    closed = [r for r in after_change if r[0] == "SGSIN" and r[2] == 1][0]
    assert closed[4] is not None
    current = [r for r in after_change if r[0] == "SGSIN" and r[2] == 3][0]
    assert current[4] is None

    batch.run_dbt(
        "run", select="silver_port_reference_history", lake_root=lake, project="shipping"
    )
    assert snapshot() == after_change

    writers.write_delta(
        spark.createDataFrame(
            [("NLRTM", 2024, 4, 85.0, "2024-03-01T00:00:00")], CPPI_COLS
        ),
        bronze,
        mode="append",
        change_data_feed=True,
    )
    batch.run_dbt(
        "run", select="silver_port_reference_history", lake_root=lake, project="shipping"
    )
    assert [(r[0], r[1], r[2], r[3]) for r in snapshot()] == [
        ("NLRTM", 2024, 2, False),
        ("NLRTM", 2024, 4, True),
        ("SGSIN", 2024, 1, False),
        ("SGSIN", 2024, 3, True),
    ]
