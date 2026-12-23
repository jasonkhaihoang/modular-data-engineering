"""AC-1, AC-2, AC-14, TC-3, TC-4, TC-5, TC-7, TC-14, TC-19, TC-32, TC-55.

Shipping dbt silver models on tiny real Delta fixtures through the Spark Thrift
Server: clean rows MERGE into silver, rejects route to quarantine models with
reason codes and source_table.
"""

from __future__ import annotations
import pytest

from tests.behavior.dbt.helpers import (
    EVENT_COLS,
    VESSEL_COLS,
    VOYAGE_COLS,
    read_table,
    reason_counts,
)


@pytest.mark.tc("TC-3")
def test_silver_vessels_quarantine(spark, base_lake):
    """TC-3: duplicate PK collapses; bad/null TEU quarantined as bad_teu."""
    clean = read_table(spark, base_lake["lake"], "shipping", "silver", "vessels")
    assert sorted(r["vessel_id"] for r in clean.collect()) == ["V1", "V4"]
    q = read_table(spark, base_lake["lake"], "shipping", "silver", "vessels_quarantine")
    counts = reason_counts(q)
    assert counts["duplicate"] == 1
    assert counts["bad_teu"] == 3
    assert counts["null_key"] == 1
    assert q.count() == 5
    assert q.filter("source_table = 'silver_vessels'").count() == 5


@pytest.mark.tc("TC-4")
def test_silver_voyages_quarantine(spark, base_lake):
    """TC-4: unknown LOCODE / arrival before departure / null keys / duplicate."""
    clean = read_table(spark, base_lake["lake"], "shipping", "silver", "voyages")
    assert sorted(r["voyage_id"] for r in clean.collect()) == ["Y1", "Y2"]
    q = read_table(spark, base_lake["lake"], "shipping", "silver", "voyages_quarantine")
    counts = reason_counts(q)
    assert counts == {"invalid_locode": 1, "arr_before_dep": 1, "null_key": 2, "duplicate": 1}
    assert q.count() == 5
    assert q.filter("source_table = 'silver_voyages'").count() == 5


@pytest.mark.tc("TC-5")
def test_silver_container_events_quarantine(spark, base_lake):
    """TC-5: every dirty event is quarantined with its reason code and count."""
    clean = read_table(spark, base_lake["lake"], "shipping", "silver", "container_events")
    assert sorted(r["event_id"] for r in clean.collect()) == ["E1", "E10", "E8", "E9"]
    q = read_table(spark, base_lake["lake"], "shipping", "silver", "container_events_quarantine")
    counts = reason_counts(q)
    assert counts == {
        "duplicate": 1,
        "invalid_locode": 1,
        "bad_teu": 2,
        "null_key": 2,
        "bad_timestamp": 1,
    }
    assert q.count() == 7
    assert q.filter("source_table = 'silver_container_events'").count() == 7


@pytest.mark.tc("TC-7", "TC-32")
def test_dbt_silver_routing_via_store(spark, base_lake):
    """TC-7, TC-32: clean rows route to silver, rejects to quarantine with source_table."""
    lake = base_lake["lake"]
    for entity in ("vessels", "voyages", "container_events"):
        assert (lake / "shipping" / "silver" / entity / "_delta_log").exists()
        assert (lake / "shipping" / "silver" / f"{entity}_quarantine" / "_delta_log").exists()
    q = read_table(spark, lake, "shipping", "silver", "vessels_quarantine")
    assert q.filter("source_table = 'silver_vessels'").count() == q.count()


@pytest.mark.tc("TC-14")
def test_silver_models_sql(spark, base_lake):
    """TC-14: silver models execute on Delta fixtures and materialize as Delta."""
    for entity, cols in (
        ("vessels", VESSEL_COLS),
        ("voyages", VOYAGE_COLS),
        ("container_events", EVENT_COLS),
    ):
        path = base_lake["lake"] / "shipping" / "silver" / entity
        assert (path / "_delta_log").exists()
        df = read_table(spark, base_lake["lake"], "shipping", "silver", entity)
        assert df.count() > 0
        assert set(cols) <= set(df.columns)


@pytest.mark.tc("TC-19", "TC-55")
def test_quarantine_models(spark, base_lake):
    """TC-55, TC-19: every quarantine model carries reason_code + source_table."""
    for entity, source in (
        ("vessels_quarantine", "silver_vessels"),
        ("voyages_quarantine", "silver_voyages"),
        ("container_events_quarantine", "silver_container_events"),
    ):
        q = read_table(spark, base_lake["lake"], "shipping", "silver", entity)
        assert q.count() > 0
        assert set(r["reason_code"] for r in q.select("reason_code").distinct().collect())
        assert q.filter(f"source_table = '{source}'").count() == q.count()
