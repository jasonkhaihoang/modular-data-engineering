"""AC-10, TC-22, TC-23: the shipping DAG exists with the five ordered stage tasks."""
import pytest

import ast
from pathlib import Path


def _dag_source():
    return (Path(__file__).parent.parent.parent / "dags" / "shipping.py").read_text()


@pytest.mark.tc("TC-22")
def test_dag_defines_five_ordered_tasks():
    """AC-10: generate -> bronze -> silver -> gold -> verify tasks exist in order."""
    src = _dag_source()
    for task in ("generate", "bronze", "silver", "gold", "verify"):
        assert f'task_id="{task}"' in src
    chain = src[src.index("generate >>"):]
    order = ["generate", "bronze", "silver", "gold", "verify"]
    positions = [chain.index(t) for t in order]
    assert positions == sorted(positions)


@pytest.mark.tc("TC-23")
def test_dag_tasks_map_to_pipeline_callables():
    """AC-10: each task invokes the matching pipeline.py stage callable."""
    tree = ast.parse(_dag_source())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "shipping.pipeline":
            imported.update(a.asname or a.name for a in node.names)
    assert {"run_bronze", "run_silver", "run_gold", "run_verify", "seed_store"} <= imported


def _finance_dag_source():
    return (Path(__file__).parent.parent.parent / "dags" / "finance.py").read_text()


@pytest.mark.tc("TC-49")
def test_finance_dag_defines_five_ordered_tasks():
    """TC-49, AC-10: finance DAG has five ordered tasks."""
    src = _finance_dag_source()
    for task in ("generate", "bronze", "silver", "gold", "verify"):
        assert f'task_id="{task}"' in src
    chain = src[src.index("generate >>"):]
    order = ["generate", "bronze", "silver", "gold", "verify"]
    positions = [chain.index(t) for t in order]
    assert positions == sorted(positions)


@pytest.mark.tc("TC-49")
def test_finance_dag_tasks_map_to_pipeline_callables():
    """TC-49, AC-10: finance DAG tasks map to finance.pipeline callables."""
    tree = ast.parse(_finance_dag_source())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "finance.pipeline":
            imported.update(a.asname or a.name for a in node.names)
    assert {"run_bronze", "run_silver", "run_gold", "run_verify", "seed_store"} <= imported
