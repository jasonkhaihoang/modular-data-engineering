# Streaming service blocked by a configuration mistake

Evidence for issue #106 (FR-22, AC-36, TC-103), collected on 2027-01-02 with the real `shipping_stream_ingest` container, Kafka and Silo.

The `voyages` entry in the shipping source contract was renamed to `voyages_typo`, the service was started, and the contract was then restored.

| Check | Result |
|---|---|
| Status | `blocked`, naming the entity and the missing contract entry |
| Container | `unhealthy`, restart count 0 after two minutes |
| Objects written | only the health status file |
| `docker stop` while blocked | under one second, exit code 0 |
| After the fix and `make stream-restart DOMAIN=shipping MODE=ingest` | `running` and `healthy`, three queries |

An unplanned Spark start-up failure earlier in the same session exited with `failed` and was restarted by Compose, as crashes should be.

```text
== blocked for two minutes
12:18:34 running health=unhealthy restarts=0
shipping_stream_ingest: {"domain": "shipping", "error": "contract gate for voyages: KeyError: \"contract 'source_container_events' has no schema entry 'voyages'\"", "heartbeat_at": "2027-01-02T05:18:28.625616+00:00", "job": "shipping_stream_ingest", "mode": "ingest", "queries": [], "status": "blocked"}
== objects in the lake
2027-01-02 05:18:28        295 _ops/streaming/shipping_stream_ingest.json
== docker stop while blocked
took 0s, exited exit=0
== contract fixed, make stream-restart
 Container mde-wt-mde-106-shipping_stream_ingest-1 Started
12:18:47 running health=healthy restarts=0
shipping_stream_ingest: {"checkpoint_root": "s3a://lake/shipping/_streaming/checkpoints", "domain": "shipping", "error": null, "heartbeat_at": "2027-01-02T05:18:40.936975+00:00", "job": "shipping_stream_ingest", "mode": "ingest", "queries": ["shipping.container_events.bronze", "shipping.vessels.bronze", "shipping.voyages.bronze"], "status": "running"}
```

## Automated since issue #121

`tests/behavior/service/test_streaming_container.py` (TC-105) now repeats this check with the real container, and adds a contract that breaks while the stream is running. CI runs it in the `behavior-service-silo-streaming` job.

Local run on 2027-01-02: both tests passed in 2 minutes 34 seconds, with the Spark jars already downloaded. Two deliberate faults were caught:

| Fault | Result |
|---|---|
| Service ignores SIGTERM while blocked | failed: exit code 137 instead of 0 |
| Service exits instead of waiting | failed: 2 restarts instead of 0 |

First [CI run](https://github.com/jasonkhaihoang/modular-data-engineering/actions/runs/53290540384) on PR #122: the image was built, the jars were downloaded and both tests passed; the whole job took 8 minutes 46 seconds.

The test differs from production settings in three ways: the health check runs every 10 seconds instead of 30, batches start every 2 seconds instead of 5 minutes, and the Spark jars are kept in a volume.
