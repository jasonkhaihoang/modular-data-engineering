"""AC-21, TC-57: Kafka topic shape, natural-key ordering and Debezium connector config (pure)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from data_platform.cdc.topics import TopicSpec, topic_catalog
from finance.cdc import TOPICS as FINANCE_TOPICS
from shipping.cdc import TOPICS as SHIPPING_TOPICS


@pytest.mark.tc("TC-57")
def test_topic_shape_defaults():
    """TC-57: one topic per source table, `<domain>.<entity>.cdc`, 3 partitions default."""
    for domain, topics in (("shipping", SHIPPING_TOPICS), ("finance", FINANCE_TOPICS)):
        for entity, spec in topics.items():
            assert spec.name == f"{domain}.{entity}.cdc"
            assert spec.partitions == 3
            assert spec.replication_factor == 1
            assert spec.value_subject == f"{spec.name}-value"
    spec = TopicSpec(domain="shipping", entity="vessels", key_columns=("vessel_id",))
    assert spec.partitions == 3
    custom = TopicSpec(
        domain="shipping", entity="vessels", key_columns=("vessel_id",), partitions=6
    )
    assert custom.partitions == 6
    with pytest.raises(ValueError):
        TopicSpec(domain="shipping", entity="vessels", key_columns=())
    with pytest.raises(ValueError):
        TopicSpec(domain="shipping", entity="vessels", key_columns=("vessel_id",), partitions=0)
    assert topic_catalog("x", {"a": ("id",)})["a"].name == "x.a.cdc"


@pytest.mark.tc("TC-57")
def test_natural_key_is_deterministic_and_ordered():
    """TC-57: composite key preserves natural-key column order and is stable."""
    spec = TopicSpec(
        domain="finance", entity="presentations", key_columns=("lc_id", "presentation_id")
    )
    row = {"presentation_id": "P1", "lc_id": "L1", "other": "ignored"}
    assert spec.key_bytes(row) == b'["L1","P1"]'
    assert spec.key_bytes(dict(reversed(list(row.items())))) == spec.key_bytes(row)
    with pytest.raises(ValueError):
        spec.key_bytes({"presentation_id": None})


@pytest.mark.tc("TC-57")
def test_connector_configs_match_topics_and_avro():
    """TC-57: Debezium connector configs route one topic per source table with Avro."""
    repo = Path(__file__).resolve().parents[2]
    for domain, topics in (("shipping", SHIPPING_TOPICS), ("finance", FINANCE_TOPICS)):
        path = repo / "cdc" / "debezium" / f"{domain}-connector.json"
        config = json.loads(path.read_text())["config"]
        assert config["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
        assert config["topic.prefix"] == domain
        assert config["key.converter"].endswith("AvroConverter")
        assert config["value.converter"].endswith("AvroConverter")
        assert config["value.converter.apicurio.registry.url"] == "http://apicurio:8080"
        assert config["key.converter.apicurio.registry.url"] == "http://apicurio:8080"
        regex = config["transforms.route.regex"]
        replacement = re.sub(r"\$(\d+)", r"\\g<\1>", config["transforms.route.replacement"])
        included = set(config["table.include.list"].split(","))
        assert included == {f"public.{entity}" for entity in topics}
        for entity, spec in topics.items():
            source_topic = f"{domain}.public.{entity}"
            assert re.sub(regex, replacement, source_topic) == spec.name
        ddl = (repo / "cdc" / "oltp" / f"{domain}_schema.sql").read_text().lower()
        for entity in topics:
            assert f"create table if not exists {entity}" in ddl
