"""TC-83: the streaming service shell keeps its heartbeat truthful."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from data_platform.streaming import jobs

pytestmark = pytest.mark.tc("TC-83")


class FakeHeartbeat:
    def __init__(self):
        self.events = []

    def update(self, **fields):
        self.events.append(("update", fields["queries"]))

    def stop(self, *, status, error=None):
        self.events.append((status, error))


def _query(name="q", *, active=False, error=None):
    return SimpleNamespace(
        name=name,
        isActive=active,
        exception=lambda: error,
        awaitTermination=lambda timeout: None,
    )


def _run(start, heartbeat, *, available_now=True, **kwargs):
    spark = SimpleNamespace(streams=SimpleNamespace(awaitAnyTermination=lambda: None))
    return jobs.run_service(
        spark,
        heartbeat,
        start,
        checkpoint_root="cp",
        available_now=available_now,
        timeout=1.0,
        **kwargs,
    )


def test_finished_service_reports_queries_and_stops_heartbeat():
    heartbeat = FakeHeartbeat()
    result = _run(lambda: [_query("a"), _query("b")], heartbeat, report=lambda: {"rows": 1})
    assert result == {"queries": ["a", "b"], "checkpoint_root": "cp", "rows": 1}
    assert heartbeat.events == [("update", ["a", "b"]), ("stopped", None)]


@pytest.mark.parametrize(
    ("query", "message"),
    [
        (_query("a", error="boom"), r"queries failed: \['a'\]"),
        (_query("a"), r"stopped unexpectedly: \['a'\]"),
    ],
)
def test_continuous_service_fails_when_a_query_ends(query, message):
    heartbeat = FakeHeartbeat()
    with pytest.raises(RuntimeError, match=message):
        _run(lambda: [query, _query("b", active=True)], heartbeat, available_now=False)
    assert heartbeat.events[-1][0] == "failed"


def test_failed_start_marks_the_service_failed():
    def start():
        raise ValueError("no topic")

    heartbeat = FakeHeartbeat()
    with pytest.raises(ValueError, match="no topic"):
        _run(start, heartbeat)
    assert heartbeat.events == [("failed", "ValueError: no topic")]
