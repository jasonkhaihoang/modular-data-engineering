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


def _is_environ(node: ast.AST) -> bool:
    return isinstance(node, ast.Attribute) and ast.unparse(node) in {"os.environ", "os.getenv"}


def _import_time_env_reads(tree: ast.Module) -> list[int]:
    """Lines that read a value from the environment while the module is imported."""
    found: list[int] = []

    def visit(node: ast.AST) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            return
        if isinstance(node, ast.If) and "__name__" in ast.unparse(node.test):
            return
        # `os.environ` passed on whole is still read at call time.
        if isinstance(node, (ast.Attribute, ast.Subscript)) and _is_environ(node.value):
            found.append(node.lineno)
        elif _is_environ(node) and ast.unparse(node) == "os.getenv":
            found.append(node.lineno)
        for child in ast.iter_child_nodes(node):
            visit(child)

    visit(tree)
    return found


def _env_writes(tree: ast.Module) -> list[int]:
    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Subscript) and _is_environ(target.value)
    ]


def test_environment_is_not_read_at_import_or_mutated():
    # iceberg.py still fixes its catalog at import. thriftserver.py is the main of its
    # own process and must set PYSPARK_SUBMIT_ARGS before Spark starts.
    read_exempt = {"data_platform/streaming/iceberg.py"}
    write_exempt = {"data_platform/io/thriftserver.py"}
    reads, writes = {}, {}
    for path in SRC.rglob("*.py"):
        name, tree = str(path.relative_to(SRC)), ast.parse(path.read_text())
        if lines := _import_time_env_reads(tree):
            reads[name] = lines
        if lines := _env_writes(tree):
            writes[name] = lines
    assert set(reads) == read_exempt, reads
    assert set(writes) == write_exempt, writes


def test_dbt_planning_is_pure():
    assert not _imports(SRC / "data_platform" / "dbt_plan.py") & {
        "os",
        "subprocess",
        "socket",
        "tempfile",
        "pyspark",
    }
