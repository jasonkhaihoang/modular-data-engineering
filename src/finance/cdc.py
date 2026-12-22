"""Finance domain CDC bindings: natural keys and topics per OLTP source table."""

from __future__ import annotations

from data_platform.cdc.topics import TopicSpec, topic_catalog

CDC_ENTITIES: dict[str, tuple[str, ...]] = {
    "applicants": ("applicant_id",),
    "letters_of_credit": ("lc_id",),
    "presentations": ("presentation_id",),
}

TOPICS: dict[str, TopicSpec] = topic_catalog("finance", CDC_ENTITIES)

SOURCE_CONTRACT = "source_trade_finance"
