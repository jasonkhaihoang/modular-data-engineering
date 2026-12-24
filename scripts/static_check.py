#!/usr/bin/env python3
"""Mechanical static checks derived from CODING_STANDARDS.md.

Run locally with `make static-check` or in the CI `static-check` job. The
checker is dependency-free (stdlib only) and complements `ruff` by enforcing
repo-specific boundaries that a generic linter cannot know about.
"""

from __future__ import annotations

import ast
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
AGENTS_MAX_LINES = 100
SECRET_FILE_NAMES = {".env", "llm.api.key.env"}
SECRET_SUFFIXES = {".pem", ".key"}
SCAN_SUFFIXES = {
    ".py",
    ".yml",
    ".yaml",
    ".toml",
    ".json",
    ".cfg",
    ".ini",
    ".conf",
    ".properties",
    ".sh",
    ".md",
}
SECRET_PATTERNS = [
    ("aws-access-key", re.compile(r"AKIA[0-9A-Z]{16}")),
    ("github-token", re.compile(r"(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})")),
    ("openai-key", re.compile(r"sk-[A-Za-z0-9]{20,}")),
    ("private-key", re.compile(r"-----BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY-----")),
    ("slack-token", re.compile(r"xox[baprs]-[A-Za-z0-9-]{10,}")),
    ("api-key-assignment", re.compile("COMMAND_CODE_API_KEY" + r"=\S+")),
]


def _python_files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*.py") if "__pycache__" not in path.parts)


def _source_files() -> list[Path]:
    files: list[Path] = []
    for relative in ("src", "scripts", "tests"):
        root = REPO / relative
        if root.exists():
            files.extend(_python_files(root))
    return files


def _parse(path: Path, errors: list[str]) -> ast.AST | None:
    try:
        return ast.parse(path.read_text(), filename=str(path))
    except SyntaxError as exc:
        location = f"{path.relative_to(REPO)}:{exc.lineno}"
        errors.append(f"{location}: syntax: {exc.msg}")
        return None


def _imported_roots(tree: ast.AST) -> list[tuple[str, int]]:
    roots: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.extend((alias.name.split(".")[0], node.lineno) for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            roots.append((node.module.split(".")[0], node.lineno))
    return roots


def check_python_and_import_boundaries(errors: list[str]) -> None:
    boundaries = [
        (
            "src/data_platform",
            {"shipping", "finance"},
            "platform must not import domain packages",
        ),
        (
            "src/shipping",
            {"finance"},
            "shipping must not import finance",
        ),
        (
            "src/finance",
            {"shipping"},
            "finance must not import shipping",
        ),
    ]
    for path in _source_files():
        tree = _parse(path, errors)
        if tree is None:
            continue
        relative = str(path.relative_to(REPO))
        for prefix, forbidden, message in boundaries:
            if not relative.startswith(prefix + "/"):
                continue
            for root, lineno in _imported_roots(tree):
                if root in forbidden:
                    errors.append(
                        f"{relative}:{lineno}: import-boundary: {message} ('{root}')"
                    )


def check_agents_pointer_file(errors: list[str]) -> None:
    path = REPO / "AGENTS.md"
    if not path.is_file():
        errors.append("AGENTS.md: missing pointer file (CODING_STANDARDS.md Docs)")
        return
    text = path.read_text()
    lines = len(text.splitlines())
    if lines > AGENTS_MAX_LINES:
        errors.append(
            f"AGENTS.md: {lines} lines exceeds {AGENTS_MAX_LINES}-line pointer limit "
            "(CODING_STANDARDS.md Docs)"
        )
    if "docs/REPO_MAP.md" not in text:
        errors.append("AGENTS.md: pointer must reference docs/REPO_MAP.md")


def _tracked_files(errors: list[str]) -> list[Path]:
    result = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=REPO,
        check=False,
        capture_output=True,
    )
    if result.returncode != 0:
        errors.append("secret-hygiene: unable to run `git ls-files`")
        return []
    return [
        REPO / item
        for item in result.stdout.decode("utf-8", "replace").split("\0")
        if item
    ]


def check_secret_hygiene(errors: list[str]) -> None:
    for path in _tracked_files(errors):
        if not path.is_file():
            continue
        relative = str(path.relative_to(REPO))
        if path.name in SECRET_FILE_NAMES or path.suffix.lower() in SECRET_SUFFIXES:
            errors.append(f"{relative}: secret-file: tracked secret-like file")
            continue
        if path.suffix.lower() not in SCAN_SUFFIXES or path.stat().st_size > 1_000_000:
            continue
        try:
            text = path.read_text(errors="ignore")
        except OSError:
            continue
        for lineno, line in enumerate(text.splitlines(), start=1):
            for name, pattern in SECRET_PATTERNS:
                if pattern.search(line):
                    # Never echo the matched value.
                    errors.append(f"{relative}:{lineno}: secret-pattern: {name}")
                    break


def main() -> int:
    errors: list[str] = []
    check_python_and_import_boundaries(errors)
    check_agents_pointer_file(errors)
    check_secret_hygiene(errors)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("static-check: all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
