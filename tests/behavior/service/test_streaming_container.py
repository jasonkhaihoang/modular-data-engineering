"""AC-36, AC-37, TC-105: the real ingest container blocks on a broken contract and recovers.

Runs the `shipping_stream_ingest` Compose service from its own image against Kafka and
Silo. Covers only what cheaper tests cannot: Docker health, restarts, `docker stop`, and
recovery of real Kafka batches. Skips cleanly when Docker or the services are down.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
import uuid

import pytest
import yaml

from data_platform.cdc import (
    CdcProducer,
    KafkaPublisher,
    SchemaRegistryClient,
    avro_schema_from_odcs,
    ensure_topics,
    kafka_available,
)
from shipping.cdc import TOPICS
from shipping.contracts.check import load_contract

from silo_support import REPO, object_store, require_silo

pytestmark = pytest.mark.service

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SERVICE = "shipping_stream_ingest"
CONTRACT = "shipping/contracts/specs/source_container_events.yaml"
JARS_VOLUME = "stream_container_test_jars"
START_TIMEOUT = 600  # The first start downloads 600 MB of Spark jars.


def _docker(*arguments: str, env: dict | None = None, timeout: int = 1200) -> str:
    result = subprocess.run(
        ["docker", *arguments],
        cwd=REPO,
        env=os.environ | (env or {}),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    # CI retries the run when this output shows a brief download failure.
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout.strip()


class IngestContainer:
    """The Compose service with its own lake and a private copy of `src`."""

    def __init__(self, folder):
        self.lake = f"s3a://lake/_service_stream_container/{uuid.uuid4().hex}"
        source = folder / "src"
        shutil.copytree(REPO / "src", source, ignore=shutil.ignore_patterns("__pycache__"))
        self._contract = source / CONTRACT
        self._good_contract = self._contract.read_text()
        override = folder / "compose.yml"
        compose = yaml.safe_load((REPO / "docker-compose.yml").read_text())
        service = {
            # The default trigger starts a batch every five minutes.
            "command": [*compose["services"][SERVICE]["command"], "--trigger", "2 seconds"],
            "volumes": [f"{source}:/app/src:ro", f"{JARS_VOLUME}:/root/.ivy2.5.2"],
            # The real check, only more often.
            "healthcheck": {"interval": "10s", "retries": 3},
        }
        override.write_text(
            yaml.safe_dump({"services": {SERVICE: service}, "volumes": {JARS_VOLUME: {}}})
        )
        files = ("-f", str(REPO / "docker-compose.yml"), "-f", str(override))
        self._compose = ("compose", *files, "--profile", "streaming")
        self._store = object_store()

    def start(self) -> None:
        env = {"LAKE_ROOT": self.lake, "STREAMING_HEALTH_DIR": ""}
        command = ("up", "-d", "--build", "--no-deps", "--force-recreate", SERVICE)
        _docker(*self._compose, *command, env=env)
        self._id = _docker(*self._compose, "ps", "-aq", SERVICE)

    def restart(self) -> None:
        _docker(*self._compose, "restart", SERVICE)

    def stop(self) -> None:
        _docker(*self._compose, "stop", SERVICE)

    def remove(self) -> None:
        _docker(*self._compose, "rm", "-sf", SERVICE)

    def rename_contract_entry(self, entry: str) -> None:
        text = self._good_contract.replace(f"name: {entry}\n", f"name: {entry}_typo\n", 1)
        assert text != self._good_contract
        self._contract.write_text(text)

    def corrupt_contract(self) -> None:
        self._contract.write_text("schema: [not closed")

    def fix_contract(self) -> None:
        self._contract.write_text(self._good_contract)

    def state(self) -> dict:
        found = json.loads(_docker("inspect", self._id))[0]
        return found["State"] | {"RestartCount": found["RestartCount"]}

    def status(self) -> dict:
        text = self._store.get_text(f"{self.lake}/_ops/streaming/{SERVICE}.json")
        return json.loads(text) if text else {}

    def wrote_data(self) -> bool:
        return self._store.has_entries(f"{self.lake}/shipping")

    def wait_for(self, *, status: str, health: str) -> None:
        def reached() -> bool:
            return self.status().get("status") == status and (
                self.state()["Health"]["Status"] == health
            )

        self.wait_until(reached, f"{status} and {health}")

    def wait_until(self, reached, description: str) -> None:
        deadline = time.monotonic() + START_TIMEOUT
        while not reached():
            if time.monotonic() > deadline:
                log = subprocess.run(
                    ["docker", "logs", "--tail", "80", self._id],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                pytest.fail(f"never {description}: {self.status()}\n{log.stdout}{log.stderr}")
            time.sleep(2)


@pytest.fixture
def container(tmp_path):
    require_silo()
    pytest.importorskip("confluent_kafka")
    if shutil.which("docker") is None:
        pytest.skip("docker unavailable")
    if not kafka_available(BOOTSTRAP) or not SchemaRegistryClient().is_up():
        pytest.skip("Kafka or Schema Registry not reachable")
    ensure_topics(list(TOPICS.values()), BOOTSTRAP)
    ingest = IngestContainer(tmp_path)
    yield ingest
    ingest.remove()


def _send(event_id: str) -> None:
    spec = TOPICS["container_events"]
    contract = load_contract("source_container_events")
    envelope = avro_schema_from_odcs(contract, "container_events", namespace="shipping")
    schema_id = SchemaRegistryClient().register(spec.value_subject, envelope)
    event = {
        "event_id": event_id,
        "container_id": "C1",
        "voyage_id": "Y1",
        "port": "SGSIN",
        "event_type": "LOAD",
        "event_time": "2024-01-10T00:00:00",
        "teu": 2,
    }
    producer = CdcProducer(spec, contract, schema_id, KafkaPublisher(BOOTSTRAP))
    published, rejected = producer.publish_many([event])
    assert len(published) == 1 and not rejected


@pytest.mark.tc("TC-105")
def test_broken_contract_blocks_the_container_until_it_is_fixed(container):
    container.rename_contract_entry("voyages")
    container.start()
    container.wait_for(status="blocked", health="unhealthy")
    assert "voyages" in container.status()["error"]
    state = container.state()
    assert state["Running"] and state["RestartCount"] == 0
    assert not container.wrote_data()

    container.stop()
    # 0 means it ended by itself; Docker's kill after the timeout gives 137.
    assert container.state()["ExitCode"] == 0

    container.fix_contract()
    container.restart()
    container.wait_for(status="running", health="healthy")


@pytest.mark.tc("TC-105")
def test_contract_broken_while_running_loses_and_duplicates_nothing(container, spark):
    names = ("before", "during", "after", "last")
    before, during, after, last = (f"E-{name}-{uuid.uuid4().hex}" for name in names)

    def counts(table: str) -> dict[str, int]:
        path = f"{container.lake}/shipping/bronze/{table}"
        if not object_store().has_entries(f"{path}/_delta_log"):
            return {}
        rows = spark.read.format("delta").load(path)
        rows = rows.filter(rows["event_id"].isin(before, during, after, last))
        return {row["event_id"]: row["count"] for row in rows.groupBy("event_id").count().collect()}

    container.start()
    container.wait_for(status="running", health="healthy")
    _send(before)
    container.wait_until(lambda: counts("container_events") == {before: 1}, "ingested")

    container.corrupt_contract()
    _send(during)
    container.wait_for(status="blocked", health="unhealthy")
    state = container.state()
    assert state["Running"] and state["RestartCount"] == 0
    assert counts("container_events") == {before: 1}
    assert counts("container_events_quarantine") == {}

    container.fix_contract()
    _send(after)
    container.restart()
    container.wait_until(lambda: len(counts("container_events")) == 3, "recovered")
    container.wait_for(status="running", health="healthy")
    _send(last)  # a later batch, so a repeat of the recovered one would show
    container.wait_until(lambda: last in counts("container_events"), "past the recovery")
    assert counts("container_events") == {before: 1, during: 1, after: 1, last: 1}
    assert counts("container_events_quarantine") == {}
