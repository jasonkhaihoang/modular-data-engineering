"""Shipping domain CDC bindings: natural keys and topics per OLTP source table."""

from __future__ import annotations

from data_platform.cdc.topics import TopicSpec, topic_catalog

# CPPI rankings are a non-CDC reference source (watermark ingestion), not a topic.
CDC_ENTITIES: dict[str, tuple[str, ...]] = {
    "vessels": ("vessel_id",),
    "voyages": ("voyage_id",),
    "container_events": ("event_id",),
}

TOPICS: dict[str, TopicSpec] = topic_catalog("shipping", CDC_ENTITIES)

SOURCE_CONTRACT = "source_container_events"
