"""Boundary checks for the io calculation, seam, and adapter split."""

from __future__ import annotations

import ast
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
IO = REPO / "src" / "data_platform" / "io"


def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".")[0])
    return roots


def test_layout_calculation_is_pure():
    imports = _imports(IO / "layout.py")
    assert not imports & {"pyspark", "delta", "data_platform", "os"}


def test_table_store_seam_is_interface_only():
    source = (IO / "table_store.py").read_text()
    tree = ast.parse(source)
    classes = {node.name for node in tree.body if isinstance(node, ast.ClassDef)}
    assert classes == {"TableStore"}
    assert "DeltaStore" not in source
    assert "MemoryStore" not in source
    assert not _imports(IO / "table_store.py") & {"delta", "data_platform"}


def test_delta_store_adapter_uses_explicit_layout():
    source = (IO / "delta_store.py").read_text()
    assert "AddressLayout" in source
    assert "LAKE_ROOT" not in source
    assert "class DeltaStore" in source


def test_legacy_store_module_is_removed_and_paths_have_no_ambient_global():
    assert not (IO / "store.py").exists()
    source = (IO / "paths.py").read_text()
    assert "LAKE_ROOT =" not in source
    assert "def lake_path(" not in source
    assert "def lake_root_from_env(" in source
