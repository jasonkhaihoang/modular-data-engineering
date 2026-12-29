"""AC-10, TC-22, TC-23, TC-49: per-domain batch DAG topology and callable binding."""
import ast
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def _source(name: str) -> str:
    return (REPO / "dags" / name).read_text()


def _imported(source: str, module: str) -> set[str]:
    tree = ast.parse(source)
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == module:
            imported.update(alias.asname or alias.name for alias in node.names)
    return imported


@pytest.mark.tc("TC-22")
def test_shipping_batch_dags_topology():
    ingest = _source("shipping_batch_ingest.py")
    transform = _source("shipping_batch_transform.py")
    assert 'dag_id="shipping_batch_ingest"' in ingest
    assert 'task_id="batch_ingest"' in ingest
    for forbidden in ("seed_store", "run_bronze", "run_streaming_health", "task_seed"):
        assert forbidden not in ingest
    assert 'dag_id="shipping_batch_transform"' in transform
    for task in ("silver", "gold", "verify"):
        assert f'task_id="{task}"' in transform
    chain = transform[transform.index("silver >>"):]
    assert [chain.index(t) for t in ("silver", "gold", "verify")] == sorted(
        chain.index(t) for t in ("silver", "gold", "verify")
    )
    for forbidden in ("seed_store", "run_bronze", "run_streaming_health", "streaming"):
        assert forbidden not in transform


@pytest.mark.tc("TC-23")
def test_shipping_batch_dags_bind_pipeline_callables():
    assert "run_batch_ingest" in _imported(_source("shipping_batch_ingest.py"), "shipping.pipeline")
    transform_imports = _imported(_source("shipping_batch_transform.py"), "shipping.pipeline")
    assert {"run_silver", "run_gold", "run_verify"} <= transform_imports
    assert "seed_store" not in transform_imports


@pytest.mark.tc("TC-49")
def test_finance_batch_dags_topology_and_bindings():
    ingest = _source("finance_batch_ingest.py")
    transform = _source("finance_batch_transform.py")
    assert 'dag_id="finance_batch_ingest"' in ingest
    assert 'task_id="validate_batch_sources"' in ingest
    assert "validate_batch_sources" in _imported(ingest, "finance.pipeline")
    for forbidden in ("seed_store", "run_bronze", "run_streaming_health"):
        assert forbidden not in ingest
    assert 'dag_id="finance_batch_transform"' in transform
    for task in ("silver", "gold", "verify"):
        assert f'task_id="{task}"' in transform
    assert {"run_silver", "run_gold", "run_verify"} <= _imported(
        transform, "finance.pipeline"
    )


def test_legacy_domain_monolith_dags_removed():
    assert not (REPO / "dags" / "shipping.py").exists()
    assert not (REPO / "dags" / "finance.py").exists()
