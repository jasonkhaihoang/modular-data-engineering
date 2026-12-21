"""Check test file/function references in docs/functional, docs/design and top-level docs exist."""

from __future__ import annotations

import ast
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
DOCS = [
    *(REPO / "docs" / "functional").rglob("*.md"),
    *(REPO / "docs" / "design").rglob("*.md"),
    *(REPO / "docs" / "explainers").rglob("*.md"),
    REPO / "docs" / "REPO_MAP.md",
    REPO / "AGENTS.md",
    REPO / "CODING_STANDARDS.md",
]
TOKEN_RE = re.compile(r"`([^`]+)`")
BARE_TEST_RE = re.compile(r"test_[A-Za-z0-9_]+")


def _functions(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    return {
        node.name
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }


_cache: dict[Path, set[str]] = {}


def _cached_functions(path: Path) -> set[str]:
    if path not in _cache:
        _cache[path] = _functions(path)
    return _cache[path]


def test_doc_test_references_exist():
    missing: list[str] = []
    for doc in DOCS:
        if not doc.exists():
            continue
        for line in doc.read_text().splitlines():
            current: Path | None = None
            for token in TOKEN_RE.findall(line):
                token = token.strip()
                if token.startswith("tests/") and ".py" in token:
                    file_part, _, func = token.partition("::")
                    path = REPO / file_part
                    if not path.exists():
                        missing.append(f"{doc.relative_to(REPO)}: missing file {file_part}")
                        current = None
                        continue
                    current = path
                    if func and func not in _cached_functions(path):
                        missing.append(
                            f"{doc.relative_to(REPO)}: missing function {file_part}::{func}"
                        )
                elif current is not None and BARE_TEST_RE.fullmatch(token):
                    if token not in _cached_functions(current):
                        missing.append(
                            f"{doc.relative_to(REPO)}: missing function {current.name}::{token}"
                        )
    assert not missing, "\n".join(sorted(set(missing)))
