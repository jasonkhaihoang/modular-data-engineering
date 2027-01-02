"""Boundary checks for the streaming sink seam and TableStore bronze routing."""

from __future__ import annotations

import ast
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
STREAMING = REPO / "src" / "data_platform" / "streaming"


FILE_CALLS = {
    "glob",
    "iterdir",
    "mkdir",
    "open",
    "read_bytes",
    "read_text",
    "rename",
    "unlink",
    "write_bytes",
    "write_text",
}


def _file_calls(tree: ast.AST) -> list[tuple[int, str]]:
    return sorted(
        (node.lineno, name)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and (name := ast.unparse(node.func).rsplit(".", 1)[-1]) in FILE_CALLS
    )


def _classes(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    return {node.name for node in tree.body if isinstance(node, ast.ClassDef)}


def test_rt_sink_is_interface_only():
    assert _classes(STREAMING / "rt_sink.py") == {"RtSink"}
    source = (STREAMING / "rt_sink.py").read_text()
    assert "class DeltaRtSink" not in source
    assert "class IcebergRtSink" not in source


def test_rt_adapters_are_separate_and_rt_has_no_concrete_sinks():
    assert "DeltaRtSink" in _classes(STREAMING / "delta_rt_sink.py")
    assert "IcebergRtSink" in _classes(STREAMING / "iceberg_rt_sink.py")
    rt = (STREAMING / "rt.py").read_text()
    assert "class DeltaRtSink" not in rt
    assert "class IcebergRtSink" not in rt
    assert 'hasattr(store, "path")' not in rt


def test_streaming_ingest_routes_bronze_writes_through_table_store():
    source = (STREAMING / "ingest.py").read_text()
    assert "writers.write_delta" not in source
    assert "paths.LAKE_ROOT" not in source
    assert "store.write(" in source


def test_streaming_shells_leave_file_handling_to_their_modules():
    """Checkpoint files belong to `checkpoint.py` and heartbeat files to `health.py`."""
    found = {
        path.name for path in STREAMING.glob("*.py") if _file_calls(ast.parse(path.read_text()))
    }
    assert found == {"checkpoint.py", "health.py"}
