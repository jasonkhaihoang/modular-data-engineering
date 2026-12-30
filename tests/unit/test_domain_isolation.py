"""AC-20, TC-52: finance and shipping domains stay isolated in catalog, lake path and imports."""

from __future__ import annotations
import pytest

import ast
from pathlib import Path

from data_platform.io import uc
from data_platform.io.layout import AddressLayout

REPO = Path(__file__).resolve().parent.parent.parent


def _imports(package: str) -> set[str]:
    roots: set[str] = set()
    for path in (REPO / "src" / package).rglob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                roots.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                roots.add(node.module.split(".")[0])
    return roots


@pytest.mark.tc("TC-52")
def test_catalog_and_path_isolation(tmp_path):
    """TC-52: catalogs/paths are domain-scoped, tables disjoint, no cross-domain imports."""
    shipping_layout = AddressLayout("shipping", tmp_path)
    finance_layout = AddressLayout("finance", tmp_path)
    assert uc.catalog_name("shipping") == "shipping_dev"
    assert uc.catalog_name("finance") == "finance_dev"
    assert uc.catalog_name("shipping") != uc.catalog_name("finance")

    assert uc.uc_name("gold_lc_exposure", domain="finance") == "finance_dev.gold.lc_exposure"
    assert (
        uc.uc_name("gold_document_discrepancies_and_causes", domain="finance")
        == "finance_dev.gold.document_discrepancies_and_causes"
    )
    assert uc.uc_name("gold_port_performance", domain="shipping") == (
        "shipping_dev.gold.port_performance"
    )
    assert finance_layout.table_path("gold_lc_exposure") == (
        tmp_path / "finance" / "gold" / "lc_exposure"
    )
    assert finance_layout.table_path("gold_document_discrepancies_and_causes") == (
        tmp_path / "finance" / "gold" / "document_discrepancies_and_causes"
    )
    assert shipping_layout.table_path("gold_port_performance") == (
        tmp_path / "shipping" / "gold" / "port_performance"
    )
    finance_root = tmp_path / "finance"
    shipping_root = tmp_path / "shipping"
    assert finance_root != shipping_root

    from finance import pipeline as finance_pipeline
    from shipping import pipeline as shipping_pipeline
    from finance.streaming import PRODUCTS as finance_rt
    from shipping.streaming import PRODUCTS as shipping_rt

    assert set(finance_pipeline.ENTITIES).isdisjoint(shipping_pipeline.ENTITIES)
    assert set(finance_pipeline.GOLD_TABLES).isdisjoint(shipping_pipeline.GOLD_TABLES)
    assert set(finance_pipeline.SILVER_TABLES).isdisjoint(shipping_pipeline.SILVER_TABLES)
    assert set(finance_pipeline.STREAMING_RT_TABLES) == {
        "gold_document_late_presentation_ops_rt"
    }
    assert set(finance_pipeline.STREAMING_RT_TABLES).isdisjoint(
        shipping_pipeline.STREAMING_RT_TABLES
    )
    assert set(finance_rt) == {"gold_document_late_presentation_ops_rt"}
    assert set(finance_rt).isdisjoint(shipping_rt)
    assert all(product.domain == "finance" for product in finance_rt.values())
    assert all(product.domain == "shipping" for product in shipping_rt.values())

    assert "shipping" not in _imports("finance")
    assert "finance" not in _imports("shipping")
    platform_imports = _imports("data_platform")
    assert "shipping" not in platform_imports
    assert "finance" not in platform_imports
