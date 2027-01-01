"""TC-100: pure watermark row selection on plain DataFrames, without tables."""

from __future__ import annotations

from datetime import datetime

import pytest

from data_platform.watermark import select_new_rejects, select_pending, split_by_watermark

pytestmark = pytest.mark.tc("TC-100")

SCHEMA = "k string, v int, updated_at string"
JAN, FEB, MAR = "2024-01-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00"


def _values(frame):
    return sorted(row["v"] for row in frame.collect())


def test_split_gives_each_bad_row_one_reason(spark):
    rows = [("a", 1, JAN), ("a", 2, "bad"), (None, 3, JAN), (None, 4, None)]
    good, rejects = split_by_watermark(spark.createDataFrame(rows, SCHEMA), ["k"])
    assert _values(good) == [1]
    assert {r["v"]: r["reason_code"] for r in rejects.collect()} == {
        2: "bad_watermark",
        3: "null_key",
        4: "bad_watermark",
    }


@pytest.mark.parametrize(
    ("previous", "bronze", "expected"),
    [
        (None, None, [1, 2, 3]),
        (datetime(2024, 1, 15), [("a", 1, JAN)], [2, 3]),
        # Row 2 was written by a run that crashed before advancing the watermark.
        (datetime(2024, 1, 15), [("a", 1, JAN), ("a", 2, FEB)], [3]),
        (None, [("a", 1, JAN)], [2, 3]),
        # Row 3 is late: its key is new to bronze, so it is still loaded.
        (datetime(2024, 3, 15), [("a", 1, JAN)], [3]),
        (datetime(2024, 3, 15), [("a", 1, JAN), ("b", 9, FEB)], []),
    ],
    ids=["first", "newer", "crashed", "crashed-first", "late-new-key", "late-known-key"],
)
def test_select_pending(spark, previous, bronze, expected):
    source = spark.createDataFrame([("a", 1, JAN), ("a", 2, FEB), ("b", 3, MAR)], SCHEMA)
    good, _ = split_by_watermark(source, ["k"])
    loaded = None if bronze is None else spark.createDataFrame(bronze, SCHEMA)
    assert _values(select_pending(good, loaded, previous, ["k"])) == expected


def test_rejects_are_compared_by_content_and_reason(spark):
    schema = "k string, v int, reason_code string, rejected_at string"
    rejects = spark.createDataFrame(
        [(None, 1, "null_key", "now"), ("a", 2, "bad", "now"), ("a", 3, "bad", "now")], schema
    )
    recorded = spark.createDataFrame(
        [(None, 1, "null_key", "before"), ("a", 2, "other", "before")], schema
    )
    assert _values(select_new_rejects(rejects, recorded)) == [2, 3]
    assert _values(select_new_rejects(rejects, None)) == [1, 2, 3]
    # A quarantine table written before a column existed still works.
    assert _values(select_new_rejects(rejects, recorded.drop("v"))) == [1, 2, 3]
