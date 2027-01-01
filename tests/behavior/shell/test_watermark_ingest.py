"""AC-24, TC-62: watermark ingestion of non-CDC reference sources (CPPI with updated_at) on temp Delta."""

from __future__ import annotations

import pytest

from data_platform.io import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.watermark import ingest_watermark, watermark_table
from shipping.contracts.check import enforce_source
from shipping.pipeline import read_reference_entity, run_batch_ingest


@pytest.fixture()
def store(spark, tmp_path):
    return DeltaStore(spark, AddressLayout("shipping", tmp_path / "lake"))


COLS = ["locode", "year", "rank", "score", "updated_at"]


def _rows(spark, rows):
    return spark.createDataFrame(rows, COLS)


def _run(store, spark, rows):
    frame = _rows(spark, rows)
    return ingest_watermark(
        store,
        "cppi",
        lambda: frame,
        "source_cppi",
        enforce_source,
        key_columns=("locode", "year"),
    )


def _watermark(store):
    control = watermark_table("cppi")
    assert store.exists(control)
    row = store.read(control).collect()[0]
    return row["watermark"]


@pytest.mark.tc("TC-62")
def test_watermark_incremental(store, spark):
    """TC-62, AC-24: first run ingests all; rerun ingests none; newer rows append only."""
    first = [
        ("SGSIN", 2024, 1, 95.0, "2024-01-01T00:00:00"),
        ("NLRTM", 2024, 2, 90.0, "2024-01-02T00:00:00"),
        ("SGSIN", 2025, 3, 88.0, "2024-02-01T00:00:00"),
    ]
    bronze, quarantine = _run(store, spark, first)
    assert bronze.count() == 3
    assert quarantine.count() == 0
    assert store.read("bronze_cppi").count() == 3
    assert str(_watermark(store)) == "2024-02-01 00:00:00"

    # rerun with the same source appends nothing and leaves the watermark put
    bronze2, quarantine2 = _run(store, spark, first)
    assert bronze2.count() == 0
    assert store.read("bronze_cppi").count() == 3
    assert str(_watermark(store)) == "2024-02-01 00:00:00"

    # newer rows are appended; older/equal rows (even for new keys) only via late path
    second = first + [
        ("SGSIN", 2025, 4, 89.5, "2024-03-01T00:00:00"),
        ("BEANR", 2025, 5, 70.0, "2024-03-02T00:00:00"),
    ]
    bronze3, _ = _run(store, spark, second)
    assert bronze3.count() == 2
    assert store.read("bronze_cppi").count() == 5
    assert str(_watermark(store)) == "2024-03-02 00:00:00"

    # bad updated_at and invalid locode are quarantined with reason codes
    bad = [
        ("SGSIN", 2025, 6, 90.0, "not-a-timestamp"),
        ("XXXXX", 2025, 7, 50.0, "2024-04-01T00:00:00"),
    ]
    _, q = _run(store, spark, bad)
    reasons = {r["reason_code"] for r in q.collect()}
    assert "bad_watermark" in reasons
    assert "invalid_locode" in reasons
    assert store.read("bronze_cppi_quarantine").count() == 2


@pytest.mark.tc("TC-62")
def test_late_rows(store, spark):
    """TC-62, AC-24: late new-key rows are appended once; stale existing-key rows are skipped."""
    first = [
        ("SGSIN", 2024, 1, 95.0, "2024-01-01T00:00:00"),
        ("NLRTM", 2024, 2, 90.0, "2024-05-01T00:00:00"),
    ]
    _run(store, spark, first)
    assert str(_watermark(store)) == "2024-05-01 00:00:00"

    # late arrival: older timestamp but a natural key not yet in bronze -> appended
    late = first + [
        ("BEANR", 2024, 9, 60.0, "2023-12-01T00:00:00"),
        # stale update for an existing key -> must not create a duplicate append
        ("SGSIN", 2024, 8, 60.0, "2023-11-01T00:00:00"),
    ]
    bronze, _ = _run(store, spark, late)
    assert sorted((r["locode"], r["year"]) for r in bronze.collect()) == [("BEANR", 2024)]
    assert store.read("bronze_cppi").count() == 3
    # watermark never moves backwards on late rows
    assert str(_watermark(store)) == "2024-05-01 00:00:00"

    # rerunning the late source appends nothing (idempotent late handling)
    bronze2, _ = _run(store, spark, late)
    assert bronze2.count() == 0
    assert store.read("bronze_cppi").count() == 3


@pytest.mark.tc("TC-62")
def test_null_natural_key_quarantined(store, spark):
    """TC-62: rows without a natural key are quarantined rather than appended."""
    frame = spark.createDataFrame(
        [("SGSIN", None, 1, 95.0, "2024-01-01T00:00:00")],
        "locode string, year int, rank int, score double, updated_at string",
    )
    bronze, q = ingest_watermark(
        store,
        "cppi",
        lambda: frame,
        "source_cppi",
        enforce_source,
        key_columns=("locode", "year"),
    )
    assert bronze.count() == 0
    assert q.filter("reason_code = 'null_key'").count() == 1
    assert store.read("bronze_cppi_quarantine").count() == 1


@pytest.mark.tc("TC-62")
def test_batch_ingest_reads_landed_reference(store, spark, tmp_path, monkeypatch):
    """TC-62: the production batch path ingests landed reference Parquet into bronze."""
    monkeypatch.setenv("REFERENCE_ROOT", str(tmp_path / "reference"))

    def read(entity):
        return read_reference_entity(spark, entity)

    with pytest.raises(FileNotFoundError, match="cppi"):
        run_batch_ingest(store, read_fn=read)

    landed = _rows(spark, [("SGSIN", 2024, 1, 95.0, "2024-01-01T00:00:00")])
    landed.write.parquet(str(tmp_path / "reference" / "cppi"))
    run_batch_ingest(store, read_fn=read)
    assert [row["locode"] for row in store.read("bronze_cppi").collect()] == ["SGSIN"]
