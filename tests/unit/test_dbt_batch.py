"""AC-1, AC-2, AC-5, AC-6, AC-14, AC-15, TC-3, TC-4, TC-5, TC-6, TC-7, TC-14, TC-19, TC-32, TC-54, TC-55.

dbt batch engine tests: the shipping dbt project runs silver/gold models against
tiny Delta fixtures through the Spark Thrift Server; incremental models read only
the Delta CDF change window, reruns are idempotent, full refresh rebuilds, and
quarantine/schema tests enforce reason-coded rejects.
"""

from __future__ import annotations

import pytest

from data_platform import batch
from data_platform.io import writers
from delta.tables import DeltaTable

VESSEL_COLS = ["vessel_id", "imo", "capacity_teu"]
VOYAGE_COLS = [
    "voyage_id",
    "vessel_id",
    "origin",
    "dest",
    "dep_planned",
    "dep_actual",
    "arr_planned",
    "arr_actual",
]
EVENT_COLS = [
    "event_id",
    "container_id",
    "voyage_id",
    "port",
    "event_type",
    "event_time",
    "teu",
]
CPPI_COLS = ["locode", "year", "rank", "score", "updated_at"]

# --- tiny dirty fixture rows (deterministic, covers every reason code) -------

VESSELS = [
    ("V1", "9111111", 5000),
    ("V1", "9111111", 5000),
    ("V2", "9222222", -3),
    ("V3", "9333333", 0),
    ("V4", "9444444", 2500),
    ("V5", "9555555", None),
    (None, "9666666", 1000),
]

VOYAGES = [
    ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y2", "V4", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-01T06:00:00"),
    ("Y3", "V1", "XXXXX", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y4", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-05T00:00:00", "2024-02-01T00:00:00", "2024-01-02T00:00:00"),
    (None, "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y6", None, "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
]

EVENTS = [
    ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
    ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
    ("E9", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
    ("E8", "C1", "Y2", "NLRTM", "DISCHARGE", "2024-02-05T00:00:00", 3),
    ("E10", "C2", "Y2", "USLAX", "LOAD", "2024-02-10T00:00:00", 4),
    ("E2", "C2", "Y1", "XXXXX", "LOAD", "2024-01-01T00:00:00", 2),
    ("E3", "C3", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", -1),
    ("E4", "C4", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", None),
    (None, "C5", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
    ("E6", "C6", None, "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
    ("E7", "C7", "Y1", "SGSIN", "LOAD", "not-a-timestamp", 2),
]


def _write_bronze(spark, lake):
    frames = {
        "vessels": (VESSELS, VESSEL_COLS),
        "voyages": (VOYAGES, VOYAGE_COLS),
        "container_events": (EVENTS, EVENT_COLS),
        "cppi": (
            [
                ("SGSIN", 2024, 1, 95.0, "2024-01-01T00:00:00"),
                ("NLRTM", 2024, 2, 90.0, "2024-01-01T00:00:00"),
            ],
            CPPI_COLS,
        ),
    }
    for entity, (rows, cols) in frames.items():
        df = spark.createDataFrame(rows, cols)
        writers.write_delta(
            df,
            lake / "shipping" / "bronze" / entity,
            mode="overwrite",
            change_data_feed=True,
        )


def _read(spark, lake, layer, entity):
    return spark.read.format("delta").load(str(lake / "shipping" / layer / entity))


def _sorted_rows(df, cols):
    rows = [tuple(r) for r in df.select(*cols).collect()]
    return sorted(rows, key=lambda row: tuple("" if v is None else str(v) for v in row))


def _reason_counts(q):
    return {r["reason_code"]: r["count"] for r in q.groupBy("reason_code").count().collect()}


def _control(spark, lake):
    df = spark.read.format("delta").load(str(lake / "shipping" / "control" / "dbt_model_versions"))
    return {(r["model"], r["upstream"]): int(r["last_version"]) for r in df.collect()}


def _history_ops(spark, path):
    return [
        (int(r["version"]), str(r["operation"]))
        for r in DeltaTable.forPath(spark, str(path)).history().collect()
    ]


@pytest.fixture(scope="module")
def base_lake(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("dbt_base") / "lake"
    _write_bronze(spark, lake)
    proc = batch.run_dbt("build", select="tag:silver tag:gold", lake_root=lake)
    return {"lake": lake, "stdout": proc.stdout}


@pytest.fixture(scope="module")
def incremental_state(spark, tmp_path_factory):
    lake = tmp_path_factory.mktemp("dbt_incremental") / "lake"
    _write_bronze(spark, lake)
    select = "silver_vessels silver_vessels_quarantine"
    hist = lake / "shipping" / "silver" / "vessels"
    qhist = lake / "shipping" / "silver" / "vessels_quarantine"

    def snapshot():
        silver = _sorted_rows(_read(spark, lake, "silver", "vessels"), VESSEL_COLS)
        quarantine = _sorted_rows(
            _read(spark, lake, "silver", "vessels_quarantine"),
            ["vessel_id", "reason_code", "source_table"],
        )
        return {"silver": silver, "quarantine": quarantine}

    batch.run_dbt("run", select=select, lake_root=lake)
    initial = snapshot()
    control_initial = _control(spark, lake)
    history_initial = _history_ops(spark, hist)

    # Append-only bronze change (bronze ingestion is append-only): one new valid
    # vessel and one bad-teu vessel arrive in Delta commit version 1.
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

    batch.run_dbt("run", select=select, lake_root=lake)
    after_change = snapshot()
    control_after_change = _control(spark, lake)
    history_after_change = _history_ops(spark, hist)
    qhistory_after_change = _history_ops(spark, qhist)

    batch.run_dbt("run", select=select, lake_root=lake)
    after_rerun = snapshot()
    control_after_rerun = _control(spark, lake)
    history_after_rerun = _history_ops(spark, hist)
    qhistory_after_rerun = _history_ops(spark, qhist)

    batch.run_dbt("run", select=select, lake_root=lake, full_refresh=True)
    after_full_refresh = snapshot()
    control_after_full_refresh = _control(spark, lake)

    return {
        "lake": lake,
        "initial": initial,
        "window_rows": _sorted_rows(window, ["vessel_id", "_change_type"]),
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


# --- migrated shipping silver/gold cases (TC-3..TC-7) -----------------------


def test_silver_vessels_quarantine(spark, base_lake):
    """TC-3: duplicate PK collapses; bad/null TEU quarantined as bad_teu."""
    clean = _read(spark, base_lake["lake"], "silver", "vessels")
    assert sorted(r["vessel_id"] for r in clean.collect()) == ["V1", "V4"]
    q = _read(spark, base_lake["lake"], "silver", "vessels_quarantine")
    counts = _reason_counts(q)
    assert counts["duplicate"] == 1
    assert counts["bad_teu"] == 3
    assert counts["null_key"] == 1
    assert q.count() == 5
    assert q.filter("source_table = 'silver_vessels'").count() == 5


def test_silver_voyages_quarantine(spark, base_lake):
    """TC-4: unknown LOCODE / arrival before departure / null keys / duplicate."""
    clean = _read(spark, base_lake["lake"], "silver", "voyages")
    assert sorted(r["voyage_id"] for r in clean.collect()) == ["Y1", "Y2"]
    q = _read(spark, base_lake["lake"], "silver", "voyages_quarantine")
    counts = _reason_counts(q)
    assert counts == {"invalid_locode": 1, "arr_before_dep": 1, "null_key": 2, "duplicate": 1}
    assert q.count() == 5
    assert q.filter("source_table = 'silver_voyages'").count() == 5


def test_silver_container_events_quarantine(spark, base_lake):
    """TC-5: every dirty event is quarantined with its reason code and count."""
    clean = _read(spark, base_lake["lake"], "silver", "container_events")
    assert sorted(r["event_id"] for r in clean.collect()) == ["E1", "E10", "E8", "E9"]
    q = _read(spark, base_lake["lake"], "silver", "container_events_quarantine")
    counts = _reason_counts(q)
    assert counts == {
        "duplicate": 1,
        "invalid_locode": 1,
        "bad_teu": 2,
        "null_key": 2,
        "bad_timestamp": 1,
    }
    assert q.count() == 7
    assert q.filter("source_table = 'silver_container_events'").count() == 7


def test_gold_port_performance(spark, base_lake):
    """TC-6: gold_port_performance sane bounds and expected grain on the fixture."""
    out = _read(spark, base_lake["lake"], "gold", "port_performance")
    assert out.count() == 3
    assert out.filter("avg_dwell_hrs < 0").count() == 0
    assert out.filter("on_time_pct < 0 OR on_time_pct > 100").count() == 0
    assert out.filter("total_teu <= 0").count() == 0
    row = (
        out.filter("locode = 'SGSIN'")
        .select("vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct")
        .collect()[0]
    )
    assert row["vessel_calls"] == 1
    assert row["total_teu"] == 4
    assert float(row["avg_dwell_hrs"]) == 48.0
    assert float(row["on_time_pct"]) == 100.0


def test_gold_voyage_economics(spark, base_lake):
    """TC-6: gold_voyage_economics lane, delay and utilization bounds."""
    out = _read(spark, base_lake["lake"], "gold", "voyage_economics")
    assert out.count() == 2
    assert out.filter("utilization_pct < 0 OR utilization_pct > 100").count() == 0
    y1 = out.filter("voyage_id = 'Y1'").collect()[0]
    assert y1["lane"] == "SGSIN->NLRTM"
    assert float(y1["delay_hrs"]) == 0.0
    assert 0.0 < float(y1["utilization_pct"]) <= 100.0
    y2 = out.filter("voyage_id = 'Y2'").collect()[0]
    assert float(y2["delay_hrs"]) == 6.0


def test_gold_container_journeys(spark, base_lake):
    """TC-6: gold_container_journeys origin/dest, transship count and dwell."""
    out = _read(spark, base_lake["lake"], "gold", "container_journeys")
    assert out.count() == 2
    assert out.filter("total_dwell_hrs < 0 OR transship_count < 0").count() == 0
    c1 = out.filter("container_id = 'C1'").collect()[0]
    assert (c1["origin"], c1["dest"]) == ("SGSIN", "NLRTM")
    assert c1["transship_count"] == 1
    assert float(c1["total_dwell_hrs"]) == 624.0


def test_dbt_silver_routing_via_store(spark, base_lake):
    """TC-7, TC-32: clean rows route to silver, rejects to quarantine with source_table."""
    lake = base_lake["lake"]
    for entity in ("vessels", "voyages", "container_events"):
        assert (lake / "shipping" / "silver" / entity / "_delta_log").exists()
        assert (lake / "shipping" / "silver" / f"{entity}_quarantine" / "_delta_log").exists()
    q = _read(spark, lake, "silver", "vessels_quarantine")
    assert q.filter("source_table = 'silver_vessels'").count() == q.count()


# --- dbt model / test contracts (TC-14, TC-19, TC-55) -----------------------


def test_silver_models_sql(spark, base_lake):
    """TC-14: silver models execute on Delta fixtures and materialize as Delta."""
    for entity, cols in (
        ("vessels", VESSEL_COLS),
        ("voyages", VOYAGE_COLS),
        ("container_events", EVENT_COLS),
    ):
        path = base_lake["lake"] / "shipping" / "silver" / entity
        assert (path / "_delta_log").exists()
        df = spark.read.format("delta").load(str(path))
        assert df.count() > 0
        assert set(cols) <= set(df.columns)


def test_gold_models_sql(spark, base_lake):
    """TC-14: gold models execute on silver Delta tables and materialize as Delta."""
    for entity in ("port_performance", "voyage_economics", "container_journeys"):
        path = base_lake["lake"] / "shipping" / "gold" / entity
        assert (path / "_delta_log").exists()
        assert spark.read.format("delta").load(str(path)).count() > 0


def test_quarantine_models(spark, base_lake):
    """TC-55, TC-19: every quarantine model carries reason_code + source_table."""
    for entity, source in (
        ("vessels_quarantine", "silver_vessels"),
        ("voyages_quarantine", "silver_voyages"),
        ("container_events_quarantine", "silver_container_events"),
    ):
        q = _read(spark, base_lake["lake"], "silver", entity)
        assert q.count() > 0
        assert set(r["reason_code"] for r in q.select("reason_code").distinct().collect())
        assert q.filter(f"source_table = '{source}'").count() == q.count()


def test_dbt_schema_tests(base_lake):
    """TC-55: dbt schema/singular tests run and pass on the fixture."""
    out = base_lake["stdout"]
    assert "Completed successfully" in out
    assert "ERROR=0" in out
    assert "unique_silver_vessels_vessel_id" in out
    assert "gold_port_performance_bounds" in out


def test_dbt_schema_tests_fail_on_mutation(spark, tmp_path):
    """TC-55: mutating clean silver data to violate a schema test fails dbt test."""
    lake = tmp_path / "lake"
    _write_bronze(spark, lake)
    batch.run_dbt("run", select="tag:silver", lake_root=lake)
    writers.write_delta(
        spark.createDataFrame([("V1", "9111111", 5000)], VESSEL_COLS),
        lake / "shipping" / "silver" / "vessels",
        mode="append",
    )
    with pytest.raises(RuntimeError, match="unique_silver_vessels_vessel_id"):
        batch.run_dbt("test", select="tag:silver", lake_root=lake)


# --- TC-54: CDF window, idempotent rerun, full refresh -----------------------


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
    after_versions = [v for v, _ in incremental_state["history_after_change"]]
    initial_versions = [v for v, _ in incremental_state["history_initial"]]
    assert max(after_versions) > max(initial_versions)
    newest_version = max(after_versions)
    newest_op = dict((v, op) for v, op in incremental_state["history_after_change"])[newest_version]
    assert newest_op == "MERGE"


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
    batch.run_dbt("run", select="silver_port_reference_history", lake_root=lake)

    def snapshot():
        df = _read(spark, lake, "silver", "port_reference_history")
        return sorted(
            (r["locode"], int(r["year"]), int(r["rank"]), r["is_current"], r["valid_to"])
            for r in df.collect()
        )

    initial = snapshot()
    assert [(r[0], r[1], r[2], r[3]) for r in initial] == [
        ("NLRTM", 2024, 2, True),
        ("SGSIN", 2024, 1, True),
    ]

    # watermark ingestion appends a changed SGSIN row and an unchanged NLRTM row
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
    batch.run_dbt("run", select="silver_port_reference_history", lake_root=lake)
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

    # rerun with no new data creates no new version
    batch.run_dbt("run", select="silver_port_reference_history", lake_root=lake)
    assert snapshot() == after_change

    # a later change to NLRTM closes its old version and adds one new version
    writers.write_delta(
        spark.createDataFrame(
            [("NLRTM", 2024, 4, 85.0, "2024-03-01T00:00:00")], CPPI_COLS
        ),
        bronze,
        mode="append",
        change_data_feed=True,
    )
    batch.run_dbt("run", select="silver_port_reference_history", lake_root=lake)
    assert [(r[0], r[1], r[2], r[3]) for r in snapshot()] == [
        ("NLRTM", 2024, 2, False),
        ("NLRTM", 2024, 4, True),
        ("SGSIN", 2024, 1, False),
        ("SGSIN", 2024, 3, True),
    ]
