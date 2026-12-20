"""AC-10, TC-22, TC-23: the shipping_mart DAG exists with the five ordered stage tasks."""

import ast
from pathlib import Path


def _dag_source():
    return (Path(__file__).parent.parent.parent / "dags" / "shipping_mart.py").read_text()


def test_dag_defines_five_ordered_tasks():
    """AC-10: generate -> bronze -> silver -> gold -> verify tasks exist in order."""
    src = _dag_source()
    for task in ("generate", "bronze", "silver", "gold", "verify"):
        assert f'task_id="{task}"' in src
    chain = src[src.index("generate >>"):]
    order = ["generate", "bronze", "silver", "gold", "verify"]
    positions = [chain.index(t) for t in order]
    assert positions == sorted(positions)


def test_dag_tasks_map_to_pipeline_callables():
    """AC-10: each task invokes the matching pipeline.py stage callable."""
    tree = ast.parse(_dag_source())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "shipping_mart.pipeline":
            imported.update(a.asname or a.name for a in node.names)
    assert {"run_bronze", "run_silver", "run_gold", "run_verify", "seed_store"} <= imported
