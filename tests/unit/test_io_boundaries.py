"""Boundary checks for the io calculation, seam, and adapter split."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

import pytest

from data_platform.io.delta_store import DeltaStore
from data_platform.io.memory_store import MemoryStore
from data_platform.io.table_store import TableStore

REPO = Path(__file__).resolve().parents[2]
SRC = REPO / "src"
IO = SRC / "data_platform" / "io"
SEAM_METHODS = {
    name for name, _ in inspect.getmembers(TableStore, inspect.isfunction) if name[0] != "_"
}


def _undeclared_store_uses(tree: ast.AST) -> list[tuple[int, str]]:
    """Uses of a `TableStore` parameter that the seam does not declare.

    Covers parameters annotated with `TableStore` and unannotated ones named `store`.
    """
    found: set[tuple[int, str]] = set()
    for function in ast.walk(tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        args = function.args
        stores = {
            arg.arg
            for arg in (*args.posonlyargs, *args.args, *args.kwonlyargs)
            if (arg.annotation is None and arg.arg == "store")
            or (arg.annotation is not None and "TableStore" in ast.unparse(arg.annotation))
        }
        for node in ast.walk(function):
            if isinstance(node, ast.Attribute):
                target, undeclared = node.value, node.attr not in SEAM_METHODS
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id in {"getattr", "hasattr"}
                and node.args
            ):
                target, undeclared = node.args[0], True
            else:
                continue
            if undeclared and isinstance(target, ast.Name) and target.id in stores:
                found.add((node.lineno, ast.unparse(node)))
    return sorted(found)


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


def test_shells_use_only_declared_table_store_methods():
    violations = [
        f"{path.relative_to(REPO)}:{lineno}: {use}"
        for path in sorted(SRC.rglob("*.py"))
        for lineno, use in _undeclared_store_uses(ast.parse(path.read_text()))
    ]
    assert violations == []


@pytest.mark.parametrize(
    "body", ["store.spark", "getattr(store, 'register', None)", "hasattr(store, 'path')"]
)
@pytest.mark.parametrize("parameter", ["store", "store: TableStore", "store: TableStore | None"])
def test_seam_check_detects_undeclared_use(parameter, body):
    assert _undeclared_store_uses(ast.parse(f"def shell({parameter}):\n    {body}\n"))


@pytest.mark.parametrize("adapter", [DeltaStore, MemoryStore])
def test_adapters_match_table_store_signatures(adapter):
    for name in sorted(SEAM_METHODS):
        implementation = getattr(adapter, name, None)
        assert implementation is not None, f"{adapter.__name__} lacks {name}"
        assert list(inspect.signature(implementation).parameters.values()) == list(
            inspect.signature(getattr(TableStore, name)).parameters.values()
        ), f"{adapter.__name__}.{name}"
