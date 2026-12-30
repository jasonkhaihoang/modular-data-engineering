"""Candidate 4: DomainBinding owns domain identity/configuration; platform code has no domain literals."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from data_platform.cdc import setup as cdc_setup
from data_platform.domain_binding import (
    DomainBinding,
    available_domains,
    load_binding,
    select_batch_entities,
)
from data_platform.streaming import cli as streaming_cli

REPO = Path(__file__).resolve().parents[2]
PLATFORM_DIR = REPO / "src" / "data_platform"
DOMAIN_LITERAL = re.compile(r"\b(shipping|finance)\b")


def test_domain_bindings_own_identity_tables_contracts_and_rt_products():
    domains = available_domains()
    assert domains
    for domain in domains:
        binding = load_binding(domain)
        assert isinstance(binding, DomainBinding)
        assert binding.domain == domain
        assert binding.catalog_name("dev") == f"{domain}_dev"
        assert binding.dbt_project == domain
        assert binding.source_contract
        assert binding.cdc_entities
        assert binding.silver_tables
        assert binding.gold_tables
        assert binding.rt_tables
        assert binding.contracts
        assert binding.topics
        assert binding.rt_products
        assert binding.entities
        for entity, contract in binding.entity_contracts:
            assert entity in binding.entities
            assert contract in binding.contracts


def test_domain_bindings_match_domain_pipeline_and_streaming_metadata():
    for domain in available_domains():
        binding = load_binding(domain)
        pipeline = __import__(f"{domain}.pipeline", fromlist=["*"])
        streaming_bindings = __import__(f"{domain}.streaming", fromlist=["*"])
        assert list(binding.silver_tables) == list(pipeline.SILVER_TABLES)
        assert list(binding.gold_tables) == list(pipeline.GOLD_TABLES)
        assert list(binding.rt_tables) == list(pipeline.STREAMING_RT_TABLES)
        assert list(binding.rt_tables) == list(streaming_bindings.RT_TABLES)
        assert set(name for name, _ in binding.rt_products) == set(streaming_bindings.PRODUCTS)
        assert set(name for name, _ in binding.topics) == set(
            __import__(f"{domain}.cdc", fromlist=["TOPICS"]).TOPICS
        )


def test_entrypoints_resolve_binding_and_dynamic_choices():
    for domain in available_domains():
        binding = load_binding(domain)
        assert cdc_setup.domain_catalog(domain)[2] == binding.source_contract
        assert streaming_cli._bindings(domain)[0] == binding.source_contract
        assert set(streaming_cli._bindings(domain)[1]) == set(dict(binding.topics))
        assert set(streaming_cli._bindings(domain)[4]) == set(dict(binding.rt_products))


def test_dag_entrypoints_resolve_domain_binding():
    for name in (
        "shipping_batch_ingest.py",
        "shipping_batch_transform.py",
        "finance_batch_ingest.py",
        "finance_batch_transform.py",
    ):
        text = (REPO / "dags" / name).read_text()
        assert "BINDING" in text, name
        assert "BINDING.domain" in text, name


def test_unknown_domain_is_rejected():
    with pytest.raises(ValueError, match="unknown domain"):
        load_binding("not_a_domain")


def test_shared_batch_preflight_rejects_cdc_overlap_and_unknown_entities():
    shipping = load_binding("shipping")
    finance = load_binding("finance")
    assert select_batch_entities(shipping) == ("cppi",)
    assert select_batch_entities(finance) == ()
    with pytest.raises(ValueError, match="CDC-owned bronze"):
        select_batch_entities(shipping, ["vessels"])
    with pytest.raises(ValueError, match="CDC-owned bronze"):
        select_batch_entities(finance, ["applicants"])
    with pytest.raises(ValueError, match="unknown"):
        select_batch_entities(shipping, ["not_an_entity"])


def test_platform_code_has_no_hardcoded_domain_literals():
    violations: list[str] = []
    for path in sorted(PLATFORM_DIR.rglob("*.py")):
        text = path.read_text()
        for lineno, line in enumerate(text.splitlines(), 1):
            if DOMAIN_LITERAL.search(line):
                violations.append(f"{path.relative_to(REPO)}:{lineno}: {line.strip()}")
    assert violations == []


def test_platform_code_has_no_hardcoded_domain_tuple_or_default_choice():
    for path in sorted(PLATFORM_DIR.rglob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, (ast.Tuple, ast.List)):
                continue
            values = {
                item.value
                for item in node.elts
                if isinstance(item, ast.Constant) and isinstance(item.value, str)
            }
            assert not {"shipping", "finance"} <= values, path
