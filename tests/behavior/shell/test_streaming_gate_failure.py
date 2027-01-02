"""TC-104 (AC-37): a contract gate that fails mid-stream stops and blocks the service."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from pyspark.sql import functions as F

from data_platform.cdc.producer import CdcProducer
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.streaming import jobs
from data_platform.streaming.health import Heartbeat, read_status
from shipping.cdc import SOURCE_CONTRACT, TOPICS
from shipping.contracts.check import enforce_source, load_contract

GOOD = {
    "event_id": "E1",
    "container_id": "C1",
    "voyage_id": "Y1",
    "port": "SGSIN",
    "event_type": "LOAD",
    "event_time": "2024-01-10T00:00:00",
    "teu": 2,
}
BAD_PORT = {**GOOD, "event_id": "E2", "port": "XXXXX"}


class _Kafka:
    """Stands in for `spark.readStream`: serves Kafka-shaped rows from files."""

    def __init__(self, spark, path):
        self._spark, self._path = spark, path

    def format(self, _name):
        return self

    def option(self, _key, _value):
        return self

    def load(self):
        schema = self._spark.read.parquet(self._path).schema
        return self._spark.readStream.schema(schema).parquet(self._path)


@pytest.fixture
def service(spark, tmp_path):
    """Run the real ingest queries against a temporary lake, with a chosen gate."""
    records = []
    publisher = SimpleNamespace(send=lambda topic, key, value: records.append((key, value)))
    producer = CdcProducer(TOPICS["container_events"], load_contract(SOURCE_CONTRACT), 5, publisher)
    for row in (GOOD, BAD_PORT):
        producer.publish(row)
    topic = str(tmp_path / "topic")
    spark.createDataFrame(
        [("shipping.container_events.cdc", 0, i, *record) for i, record in enumerate(records)],
        "topic string, partition int, offset long, key binary, value binary",
    ).coalesce(1).write.parquet(topic)
    store = DeltaStore(spark, AddressLayout("shipping", tmp_path / "lake"))
    source = SimpleNamespace(readStream=_Kafka(spark, topic))

    def run(gate, *, available_now: bool, write_store=store) -> dict:
        heartbeat = Heartbeat("job", domain="shipping", mode="ingest", root=tmp_path / "health")
        waited = []
        mistakes: list = []
        contract = jobs.SourceContract(SOURCE_CONTRACT, load_contract(SOURCE_CONTRACT), gate)
        try:
            jobs.supervise(
                heartbeat,
                lambda: jobs.run_service(
                    spark,
                    heartbeat,
                    lambda: jobs.start_ingest(
                        source,
                        write_store,
                        domain="shipping",
                        entities=["container_events"],
                        contract=contract,
                        mistakes=mistakes,
                        checkpoint_root=tmp_path / "checkpoints",
                        bootstrap="unused",
                        trigger="1 second",
                        available_now=available_now,
                        starting_offsets="earliest",
                    ),
                    checkpoint_root=tmp_path / "checkpoints",
                    available_now=available_now,
                    timeout=60,
                    mistakes=mistakes,
                ),
                available_now=available_now,
                wait=lambda: waited.append(True),
            )
        finally:
            spark.streams.resetTerminated()
        status = read_status("job", tmp_path / "health")
        return {"status": status["status"], "error": status["error"], "waited": bool(waited)}

    def ids(table: str) -> list[str]:
        if not store.exists(table):
            return []
        column = "event_id" if not table.endswith("_quarantine") else "reason_code"
        return [row[column] for row in store.read(table).collect()]

    return SimpleNamespace(
        run=run, ids=ids, store=store, commits=tmp_path / "checkpoints" / "container_events-bronze" / "commits"
    )


def _gate_failing_on_rejects(rows, name):
    """Good rows evaluate; the error appears only when Spark evaluates the rejects."""
    valid, rejected = enforce_source(rows, name)
    return valid, rejected.withColumn("reason_code", F.raise_error(F.lit("bad rule")))


def _broken_gate(_rows, _name):
    raise KeyError("no rule for port")


@pytest.mark.tc("TC-104")
def test_gate_failure_blocks_and_the_batch_is_processed_once_after_the_fix(service):
    result = service.run(_broken_gate, available_now=False)
    assert (result["status"], result["waited"]) == ("blocked", True)
    assert "container_events" in result["error"]
    assert "KeyError" in result["error"] and "no rule for port" in result["error"]
    assert service.ids("bronze_container_events") == []
    assert service.ids("bronze_container_events_quarantine") == []
    assert not list(service.commits.glob("[0-9]*"))

    for _ in range(2):  # the second run finds nothing new
        assert service.run(enforce_source, available_now=True)["status"] == "stopped"
    assert service.ids("bronze_container_events") == ["E1"]
    assert service.ids("bronze_container_events_quarantine") == ["invalid_locode"]


@pytest.mark.tc("TC-104")
def test_gate_error_during_evaluation_writes_no_part_of_the_batch(service):
    with pytest.raises(Exception, match="bad rule"):
        service.run(_gate_failing_on_rejects, available_now=True)
    assert service.ids("bronze_container_events") == []
    assert service.ids("bronze_container_events_quarantine") == []


@pytest.mark.tc("TC-104")
def test_gate_failure_ends_a_one_off_run_with_its_error(service):
    with pytest.raises(jobs.ConfigurationError, match="KeyError.*no rule for port"):
        service.run(_broken_gate, available_now=True)


@pytest.mark.tc("TC-104")
def test_storage_failure_is_not_a_gate_failure(service):
    def unavailable(*_args, **_kwargs):
        raise ConnectionError("storage down")

    with pytest.raises(Exception, match="storage down") as caught:
        service.run(
            enforce_source, available_now=False, write_store=SimpleNamespace(write=unavailable)
        )
    assert not isinstance(caught.value, jobs.ConfigurationError)
