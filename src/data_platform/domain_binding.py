"""Declarative domain identity and configuration shared by entrypoints and shells."""

from __future__ import annotations

from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Iterable


@dataclass(frozen=True)
class DomainBinding:
    domain: str
    dbt_project: str
    source_contract: str = ""
    cdc_entities: tuple[str, ...] = ()
    batch_entities: tuple[str, ...] = ()
    entity_contracts: tuple[tuple[str, str], ...] = ()
    watermark_keys: tuple[tuple[str, tuple[str, ...]], ...] = ()
    silver_tables: tuple[str, ...] = ()
    gold_tables: tuple[str, ...] = ()
    rt_tables: tuple[str, ...] = ()
    contracts: tuple[str, ...] = ()
    topics: tuple[tuple[str, object], ...] = ()
    rt_products: tuple[tuple[str, object], ...] = ()

    def catalog_name(self, env: str = "dev") -> str:
        return f"{self.domain}_{env}"

    def entity_contract(self, entity: str) -> str:
        mapping = dict(self.entity_contracts)
        if entity not in mapping:
            raise ValueError(f"unknown entity {entity!r} for domain {self.domain!r}")
        return mapping[entity]

    def watermark_key(self, entity: str) -> tuple[str, ...] | None:
        return dict(self.watermark_keys).get(entity)

    @property
    def entities(self) -> tuple[str, ...]:
        return self.cdc_entities + self.batch_entities


def select_batch_entities(
    binding: DomainBinding, entities: Iterable[str] | None = None
) -> tuple[str, ...]:
    """Pure binding-driven batch preflight: CDC overlap and unknown entities."""
    selected = tuple(binding.batch_entities if entities is None else entities)
    overlap = [entity for entity in selected if entity in binding.cdc_entities]
    if overlap:
        raise ValueError(
            f"{binding.domain} batch ingest cannot write CDC-owned bronze entities {overlap}; "
            "use the CDC streaming ingest service"
        )
    unknown = [
        entity
        for entity in selected
        if entity not in dict(binding.entity_contracts) or binding.watermark_key(entity) is None
    ]
    if unknown:
        raise ValueError(f"unknown {binding.domain} batch reference entities {unknown}")
    return selected


def available_domains() -> tuple[str, ...]:
    """Discover domain packages that provide a declarative binding module."""
    src_root = Path(__file__).resolve().parents[1]
    return tuple(sorted(path.parent.name for path in src_root.glob("*/binding.py")))


def load_binding(domain: str) -> DomainBinding:
    domains = available_domains()
    if domain not in domains:
        raise ValueError(f"unknown domain {domain!r}; available: {list(domains)}")
    module = import_module(f"{domain}.binding")
    binding = getattr(module, "BINDING", None)
    if not isinstance(binding, DomainBinding):
        raise TypeError(f"{domain}.binding must export BINDING: DomainBinding")
    if binding.domain != domain:
        raise ValueError(
            f"{domain}.binding declares domain {binding.domain!r}, expected {domain!r}"
        )
    return binding
