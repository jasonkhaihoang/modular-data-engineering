"""Shipping domain configuration."""

from __future__ import annotations

from data_platform.domain_binding import DomainBinding
from shipping.cdc import TOPICS
from shipping.streaming import PRODUCTS, RT_TABLES

BINDING = DomainBinding(
    domain="shipping",
    dbt_project="shipping",
    source_contract="source_container_events",
    cdc_entities=("vessels", "voyages", "container_events"),
    batch_entities=("cppi",),
    entity_contracts=(
        ("vessels", "source_container_events"),
        ("voyages", "source_container_events"),
        ("container_events", "source_container_events"),
        ("cppi", "source_cppi"),
    ),
    watermark_keys=(("cppi", ("locode", "year")),),
    silver_tables=(
        "silver_vessels",
        "silver_voyages",
        "silver_container_events",
        "silver_vessels_quarantine",
        "silver_voyages_quarantine",
        "silver_container_events_quarantine",
        "silver_port_reference_history",
    ),
    gold_tables=(
        "gold_port_performance",
        "gold_voyage_economics",
        "gold_container_journeys",
    ),
    rt_tables=tuple(RT_TABLES),
    contracts=(
        "source_container_events",
        "source_cppi",
        "gold_port_performance",
        "gold_voyage_economics",
        "gold_container_journeys",
    ),
    topics=tuple(TOPICS.items()),
    rt_products=tuple(PRODUCTS.items()),
)
