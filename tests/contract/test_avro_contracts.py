"""AC-21, TC-56: ODCS source contracts ↔ Avro schemas, schema evolution gate, producer gate.

The ODCS source contract is the source of truth for the CDC row schema; the
Avro envelope derives from it deterministically, aligns field-for-field, and
the producer structural gate refuses non-conforming payloads before Kafka.
"""

from __future__ import annotations

import json

import pytest

from data_platform.cdc import (
    CdcProducer,
    IncompatibleSchema,
    SchemaRegistryClient,
    SchemaRegistryError,
    StructuralGateError,
    avro_schema_from_odcs,
    compatibility_errors,
    decode_confluent,
    encode_confluent,
    is_backward_compatible,
    row_avro_schema,
    validate_record,
)
from data_platform.cdc.schema import odcs_table_columns
from finance.cdc import SOURCE_CONTRACT as FINANCE_CONTRACT, TOPICS as FINANCE_TOPICS
from finance.contracts.check import load_contract as load_finance_contract
from shipping.cdc import SOURCE_CONTRACT as SHIPPING_CONTRACT, TOPICS as SHIPPING_TOPICS
from shipping.contracts.check import load_contract as load_shipping_contract

DOMAINS = {
    "shipping": (load_shipping_contract, SHIPPING_CONTRACT, SHIPPING_TOPICS),
    "finance": (load_finance_contract, FINANCE_CONTRACT, FINANCE_TOPICS),
}

SAMPLE_ROWS = {
    "shipping": {
        "vessels": {"vessel_id": "V1", "imo": "9111111", "capacity_teu": 5000},
        "voyages": {
            "voyage_id": "Y1",
            "vessel_id": "V1",
            "origin": "SGSIN",
            "dest": "NLRTM",
            "dep_planned": "2024-01-01T00:00:00",
            "dep_actual": "2024-01-01T00:00:00",
            "arr_planned": "2024-02-01T00:00:00",
            "arr_actual": "2024-02-01T00:00:00",
        },
        "container_events": {
            "event_id": "E1",
            "container_id": "C1",
            "voyage_id": "Y1",
            "port": "SGSIN",
            "event_type": "LOAD",
            "event_time": "2024-01-01T00:00:00",
            "teu": 2,
        },
    },
    "finance": {
        "applicants": {
            "applicant_id": "A1",
            "applicant_name": "Alpha",
            "country": "US",
            "credit_rating": "A",
        },
        "letters_of_credit": {
            "lc_id": "L1",
            "applicant_id": "A1",
            "currency": "USD",
            "amount": 1000.0,
            "issue_date": "2024-01-01T00:00:00",
            "expiry_date": "2024-06-01T00:00:00",
        },
        "presentations": {
            "presentation_id": "P1",
            "lc_id": "L1",
            "doc_type": "INVOICE",
            "amount": 100.0,
            "presented_date": "2024-02-01T00:00:00",
            "discrepancy_code": "NONE",
        },
    },
}

AVRO_PRIMITIVES = {
    "string": "string",
    "integer": "long",
    "number": "double",
    "boolean": "boolean",
}


def _all_entities():
    for domain, (load, contract_name, topics) in DOMAINS.items():
        contract = load(contract_name)
        for entity, spec in topics.items():
            yield domain, contract, entity, spec


def test_odcs_avro_alignment():
    """TC-56, AC-21: ODCS columns align with Avro fields, topic keys and subjects."""
    for domain, contract, entity, spec in _all_entities():
        columns = odcs_table_columns(contract, entity)
        row_schema = row_avro_schema(contract, entity, namespace=domain)
        envelope = avro_schema_from_odcs(contract, entity, namespace=domain)

        assert [c["name"] for c in columns] == [f["name"] for f in row_schema["fields"]]
        for column, field in zip(columns, row_schema["fields"]):
            expected = AVRO_PRIMITIVES[column["type"]]
            if column.get("required", False):
                assert field["type"] == expected
                assert "default" not in field
            else:
                assert field["type"] == ["null", expected]
                assert field["default"] is None

        after = next(f for f in envelope["fields"] if f["name"] == "after")
        after_record = after["type"][1]
        assert after["type"][0] == "null"
        assert [f["name"] for f in after_record["fields"]] == [
            c["name"] for c in columns
        ]
        assert [f["type"] for f in after_record["fields"]] == [
            f["type"] for f in row_schema["fields"]
        ]

        # deterministic derivation
        assert avro_schema_from_odcs(contract, entity, namespace=domain) == envelope

        # the natural key columns are required, non-null row fields
        field_names = {f["name"] for f in row_schema["fields"]}
        assert set(spec.key_columns) <= field_names
        for key in spec.key_columns:
            field = next(f for f in row_schema["fields"] if f["name"] == key)
            assert field["type"] != ["null", "string"] or "default" not in field

        # canonical topic and Confluent-compatible subject naming
        assert spec.name == f"{domain}.{entity}.cdc"
        assert spec.value_subject == f"{spec.name}-value"
        assert spec.key_subject == f"{spec.name}-key"
        assert spec.partitions == 3

        # valid sample row validates and roundtrips through Avro
        sample = SAMPLE_ROWS[domain][entity]
        assert validate_record(sample, row_schema) == []
        envelope_value = {
            "before": None,
            "after": sample,
            "source": {
                "db": domain,
                "schema": "public",
                "table": entity,
                "lsn": None,
                "ts_ms": 1,
            },
            "op": "c",
            "ts_ms": 1,
        }
        schema_id, decoded = decode_confluent(
            envelope, encode_confluent(envelope, 42, envelope_value)
        )
        assert schema_id == 42
        assert decoded["after"] == sample
        assert decoded["op"] == "c"


def test_odcs_alignment_structural_breaches_detected():
    """TC-56: structural breaches (missing/unknown/null/type) are reported per field."""
    contract = load_shipping_contract(SHIPPING_CONTRACT)
    schema = row_avro_schema(contract, "container_events", namespace="shipping")
    good = SAMPLE_ROWS["shipping"]["container_events"]

    missing = dict(good)
    missing.pop("teu")
    assert validate_record(missing, schema) == ["missing_field:teu"]

    unknown = {**good, "extra": 1}
    assert validate_record(unknown, schema) == ["unknown_field:extra"]

    wrong_type = {**good, "teu": "two"}
    assert validate_record(wrong_type, schema) == ["bad_type:teu"]

    # required columns reject null; optional contract columns accept null
    contract_fin = load_finance_contract(FINANCE_CONTRACT)
    lc_schema = row_avro_schema(contract_fin, "letters_of_credit", namespace="finance")
    lc = SAMPLE_ROWS["finance"]["letters_of_credit"]
    assert validate_record({**lc, "amount": None}, lc_schema) == ["null_required:amount"]

    cppi_schema = row_avro_schema(
        load_shipping_contract("source_cppi"), "cppi", namespace="shipping"
    )
    assert validate_record(
        {
            "locode": "SGSIN",
            "year": 2024,
            "rank": 1,
            "score": None,
            "updated_at": "2024-01-01T00:00:00",
        },
        cppi_schema,
    ) == []
    assert validate_record(
        {
            "locode": None,
            "year": 2024,
            "rank": 1,
            "score": 50.0,
            "updated_at": "2024-01-01T00:00:00",
        },
        cppi_schema,
    ) == ["null_required:locode"]


def test_producer_gate_rejects_structural_breach_and_never_publishes():
    """TC-56: invalid payloads raise at the producer gate and are not sent to Kafka."""
    contract = load_shipping_contract(SHIPPING_CONTRACT)

    class RecordingPublisher:
        def __init__(self):
            self.sent: list[tuple[str, bytes, bytes]] = []

        def send(self, topic: str, key: bytes, value: bytes) -> None:
            self.sent.append((topic, key, value))

    publisher = RecordingPublisher()
    producer = CdcProducer(SHIPPING_TOPICS["container_events"], contract, 7, publisher)
    good = SAMPLE_ROWS["shipping"]["container_events"]

    published, rejected = producer.publish_many(
        [good, {**good, "teu": None}, {**good, "unexpected": "x"}]
    )
    assert len(published) == 1
    assert len(rejected) == 2
    assert rejected[0][1] == ["null_required:teu"]
    assert rejected[1][1] == ["unknown_field:unexpected"]
    assert len(publisher.sent) == 1
    topic, key, value = publisher.sent[0]
    assert topic == "shipping.container_events.cdc"
    assert key == b'["E1"]'
    schema_id, decoded = decode_confluent(
        avro_schema_from_odcs(contract, "container_events", namespace="shipping"), value
    )
    assert schema_id == 7
    assert decoded["after"] == good

    with pytest.raises(StructuralGateError, match="missing_field:event_id"):
        producer.publish({k: v for k, v in good.items() if k != "event_id"})
    assert len(publisher.sent) == 1


def test_incompatible_schema_rejected():
    """TC-56: schema evolution gate rejects breaking changes, accepts backward-compatible ones."""
    contract = load_shipping_contract(SHIPPING_CONTRACT)
    old = row_avro_schema(contract, "container_events", namespace="shipping")

    # backward compatible: add an optional field with a default
    optional_added = json.loads(json.dumps(old))
    optional_added["fields"].append(
        {"name": "updated_at", "type": ["null", "string"], "default": None}
    )
    assert is_backward_compatible(old, optional_added)

    # breaking: type change
    type_changed = json.loads(json.dumps(old))
    for field in type_changed["fields"]:
        if field["name"] == "teu":
            field["type"] = "string"
    assert not is_backward_compatible(old, type_changed)
    assert any("incompatible_type" in e for e in compatibility_errors(old, type_changed))

    # breaking: new required field without a default
    required_added = json.loads(json.dumps(old))
    required_added["fields"].append({"name": "required_col", "type": "string"})
    assert not is_backward_compatible(old, required_added)
    assert any(
        "new_field_without_default:required_col" in e
        for e in compatibility_errors(old, required_added)
    )

    # breaking: removing a required (non-null) field from the reader is fine for
    # resolution, but narrowing a nullable field to non-null is rejected.
    narrowed = json.loads(json.dumps(old))
    narrowed["fields"].append({"name": "note", "type": ["null", "string"], "default": None})
    narrowed_to_required = json.loads(json.dumps(narrowed))
    for field in narrowed_to_required["fields"]:
        if field["name"] == "note":
            field.pop("default", None)
            field["type"] = "string"
    assert not is_backward_compatible(narrowed, narrowed_to_required)

    # registry client refuses incompatible evolution before posting
    client = SchemaRegistryClient("http://registry.invalid/apis/ccompat/v7")
    calls: list[tuple[str, str, dict | None]] = []

    def fake_req(method, path, body=None):
        calls.append((method, path, body))
        if method == "GET" and path.endswith("/versions/latest"):
            return {"id": 1, "schema": json.dumps(old)}
        raise AssertionError(f"unexpected registry call {method} {path}")

    client._req = fake_req  # type: ignore[method-assign]
    with pytest.raises(IncompatibleSchema):
        client.register("shipping.container_events.cdc-value", type_changed)
    assert all(method == "GET" for method, _, _ in calls)


def test_schema_registry_registers_odcs_schemas():
    """TC-56: registry registration is idempotent and returns a schema id."""
    contract = load_finance_contract(FINANCE_CONTRACT)
    schema = avro_schema_from_odcs(contract, "presentations", namespace="finance")
    client = SchemaRegistryClient("http://registry.invalid/apis/ccompat/v7")
    store: dict[str, tuple[int, dict]] = {}
    calls: list[tuple[str, str, dict | None]] = []

    def fake_req(method, path, body=None):
        calls.append((method, path, body))
        if method == "GET" and path == "/subjects":
            return list(store)
        if method == "GET" and path.endswith("/versions/latest"):
            subject = path.split("/")[2]
            if subject not in store:
                raise SchemaRegistryError("GET versions/latest -> HTTP 404: unknown subject")
            schema_id, payload = store[subject]
            return {"id": schema_id, "schema": json.dumps(payload)}
        if method == "POST" and path.endswith("/versions"):
            subject = path.split("/")[2]
            schema_id = len(store) + 1
            store[subject] = (schema_id, json.loads(body["schema"]))
            return {"id": schema_id}
        raise AssertionError(f"unexpected registry call {method} {path}")

    client._req = fake_req  # type: ignore[method-assign]
    first = client.register("finance.presentations.cdc-value", schema)
    second = client.register("finance.presentations.cdc-value", schema)
    assert first == second == 1
    assert store["finance.presentations.cdc-value"][1] == schema
    assert sum(1 for method, _, _ in calls if method == "POST") == 1


def test_schema_registry_live_alignment_skips_when_down():
    """TC-56: when a registry is running, registered Avro schemas align with ODCS."""
    from data_platform.cdc.schema import alignment_errors

    client = SchemaRegistryClient()
    if not client.is_up():
        pytest.skip("Schema Registry not reachable at " + client.base_url)
    for domain, contract, entity, spec in _all_entities():
        existing = client.latest(spec.value_subject)
        if existing is None:
            schema = avro_schema_from_odcs(contract, entity, namespace=domain)
            schema_id = client.register(spec.value_subject, schema)
            assert schema_id > 0
            assert client.check_compatibility(spec.value_subject, schema)
            existing = client.latest(spec.value_subject)
        assert existing is not None
        # Registered schema (the ODCS-derived envelope or Debezium's own
        # Envelope auto-registered by the connector) must align with the ODCS
        # source contract row fields.
        assert alignment_errors(contract, entity, existing, namespace=domain) == []
