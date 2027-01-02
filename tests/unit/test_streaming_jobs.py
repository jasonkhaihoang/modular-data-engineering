"""TC-83, TC-103: the streaming service shell keeps its heartbeat truthful and blocks on mistakes."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from data_platform.streaming import jobs

pytestmark = pytest.mark.tc("TC-83")


class FakeHeartbeat:
    def __init__(self):
        self.events = []

    def update(self, **fields):
        self.events.append((fields["status"], fields.get("error"), fields["queries"]))

    def stop(self, *, status, error=None):
        self.events.append((status, error))


def _query(name="q", *, active=False, error=None):
    return SimpleNamespace(
        name=name,
        isActive=active,
        exception=lambda: error,
        awaitTermination=lambda timeout: None,
    )


def _run(start, heartbeat, *, available_now=True, wait=None, mistakes=(), **kwargs):
    spark = SimpleNamespace(streams=SimpleNamespace(awaitAnyTermination=lambda: None))
    return jobs.supervise(
        heartbeat,
        lambda: jobs.run_service(
            spark,
            heartbeat,
            start,
            checkpoint_root="cp",
            available_now=available_now,
            timeout=1.0,
            mistakes=mistakes,
            **kwargs,
        ),
        available_now=available_now,
        wait=wait or (lambda: pytest.fail("the service must not wait")),
    )


def test_finished_service_reports_queries_and_stops_heartbeat():
    heartbeat = FakeHeartbeat()
    result = _run(lambda: [_query("a"), _query("b")], heartbeat, report=lambda: {"rows": 1})
    assert result == {"queries": ["a", "b"], "checkpoint_root": "cp", "rows": 1}
    assert heartbeat.events == [("running", None, ["a", "b"]), ("stopped", None)]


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


def _mistake():
    with jobs.configuration():
        raise KeyError("no schema entry 'voyages'")


@pytest.mark.tc("TC-103")
def test_configuration_mistake_blocks_the_service_until_it_is_stopped():
    heartbeat = FakeHeartbeat()
    _run(
        _mistake, heartbeat, available_now=False, wait=lambda: heartbeat.events.append("waiting")
    )
    (status, error, queries), waiting = heartbeat.events
    assert (status, queries, waiting) == ("blocked", [], "waiting")
    assert error.startswith("KeyError: ") and "voyages" in error


@pytest.mark.tc("TC-103")
def test_configuration_mistake_fails_a_one_off_run():
    heartbeat = FakeHeartbeat()
    with pytest.raises(jobs.ConfigurationError, match="voyages"):
        _run(_mistake, heartbeat, available_now=True)
    assert [event[0] for event in heartbeat.events] == ["failed"]


@pytest.mark.tc("TC-103")
def test_outage_still_fails_a_continuous_service():
    def start():
        raise ConnectionError("broker down")

    heartbeat = FakeHeartbeat()
    with pytest.raises(ConnectionError):
        _run(start, heartbeat, available_now=False)
    assert heartbeat.events == [("failed", "ConnectionError: broker down")]


CONTRACT = {
    "id": "source_x",
    "schema": [{"name": "vessels", "columns": [{"name": "vessel_id", "type": "string"}]}],
}


def _accept_all(df, _name):
    return df, df.limit(0)


def _broken_gate(df, _name):
    raise FileNotFoundError("source_x.yaml")


@pytest.mark.tc("TC-103")
@pytest.mark.parametrize(
    ("entities", "gate", "message"),
    [
        (["vessels"], _broken_gate, "vessels.*FileNotFoundError.*source_x.yaml"),
        (["vessels"], lambda df, _n: (df.select("nope"), df), "vessels.*nope"),
        # passes on contract columns alone, but drops the CDC columns a batch carries
        (["vessels"], lambda df, _n: (df.select("vessel_id"), df), "vessels.*_cdc_op"),
        (["vessels", "voyages"], _accept_all, "voyages.*no schema entry"),
    ],
)
def test_gate_check_reports_the_entity_and_the_mistake(spark, entities, gate, message):
    contract = jobs.SourceContract(name="source_x", content=CONTRACT, gate=gate)
    with pytest.raises(jobs.ConfigurationError, match=message):
        jobs.check_gates(spark, contract, entities, domain="shipping")


@pytest.mark.tc("TC-103")
def test_gate_check_passes_for_working_gates(spark):
    contract = jobs.SourceContract(name="source_x", content=CONTRACT, gate=_accept_all)
    jobs.check_gates(spark, contract, ["vessels"], domain="shipping")


@pytest.mark.tc("TC-104")
def test_service_is_not_reported_as_running_while_it_shuts_down_after_a_failure():
    heartbeat = FakeHeartbeat()
    mistake = jobs.ConfigurationError("gate")
    with pytest.raises(jobs.ConfigurationError):
        jobs.run_service(
            SimpleNamespace(streams=SimpleNamespace(awaitAnyTermination=lambda: None)),
            heartbeat,
            lambda: [_query("a", error="boom")],
            checkpoint_root="cp",
            available_now=False,
            timeout=1.0,
            mistakes=[mistake],
        )
    assert [event[0] for event in heartbeat.events] == ["running", "stopping"]
