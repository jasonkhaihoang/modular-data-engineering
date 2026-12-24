"""AC/TC traceability invariant.

Functional specs declare acceptance criteria (`AC-N`) in each spec's
`README.md`; their normative verification coverage (`TC-N` test cases and
other verification items) lives in the sibling `coverage/` folder. Each test
function carries `@pytest.mark.tc("TC-N", ...)` metadata linking it to the
test-case ID(s) it defends. This test enforces that:

- every AC-N declared in a functional spec is mapped in a design doc and cited
  by at least one test;
- every functional spec has a `coverage/` directory with a `## Test cases`
  section;
- TC-N IDs are globally unique and each names the AC-N it defends;
- every declared AC-N is covered by at least one TC-N;
- every non-pending declared TC-N is tagged on at least one test, and pending
  TC-N IDs are not tagged on a test (so covered vs still-needed is derivable),
  except explicitly partial-pending IDs that carry metadata only for the
  covered portion while remaining pending for the rest of their scope.

Presence, not completeness: one metadata tag per ID passes. Specs without AC-N
or TC-N impose no ID constraint (lazy adoption).
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent.parent
FUNCTIONAL = REPO / "docs" / "functional"
AC_RE = re.compile(r"\bAC-(\d+)\b")
TC_RE = re.compile(r"\bTC-(\d+)\b")

# Approved but not yet implemented IDs. M4 semantic-layer & visualization spec
# draft (docs/functional/platform/semantic-layer/README.md) is pending design/tests.
# All M4 semantic-layer AC/TC IDs are implemented and covered. Serving auth and
# catalog config (TC-65, AC-26) is covered at unit altitude; MinIO credential
# vending, UC token denial and Entra ID OIDC token propagation remain M5/user-tenant
# items (ADR 0008/0009).
_PENDING_AC: set[str] = set()
_PENDING_TC: set[str] = set()
_PARTIAL_PENDING_TC: set[str] = set()

DESIGN_DOCS = sorted(
    [
        *(REPO / "docs" / "design" / "master").glob("*.md"),
        *(REPO / "docs" / "design" / "domains").glob("*.md"),
    ]
)


SPEC_ROOTS = (FUNCTIONAL / "domains", FUNCTIONAL / "platform")


def _specs() -> list[Path]:
    return sorted(path for root in SPEC_ROOTS for path in root.glob("*/README.md"))


def _coverage_files() -> list[Path]:
    return sorted(
        path
        for spec in _specs()
        for path in (spec.parent / "coverage").glob("*.md")
    )


def _spec_acs() -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for spec in _specs():
        acs = {f"AC-{n}" for n in AC_RE.findall(spec.read_text())}
        if acs:
            found[str(spec.relative_to(REPO))] = acs
    return found


def _design_text() -> str:
    return "\n".join(p.read_text() for p in DESIGN_DOCS if p.exists())


def _tc_metadata() -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for path in sorted((REPO / "tests").rglob("test_*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if not node.name.startswith("test_"):
                continue
            for decorator in node.decorator_list:
                if not isinstance(decorator, ast.Call):
                    continue
                func = decorator.func
                if not isinstance(func, ast.Attribute) or func.attr != "tc":
                    continue
                for arg in decorator.args:
                    if not isinstance(arg, ast.Constant) or not isinstance(arg.value, str):
                        continue
                    for n in TC_RE.findall(arg.value):
                        tc = f"TC-{n}"
                        found.setdefault(tc, []).append(
                            f"{path.relative_to(REPO)}::{node.name}"
                        )
    return found


def _cited(identifier: str, text: str) -> bool:
    return re.search(rf"\b{re.escape(identifier)}\b", text) is not None


def _tc_declarations() -> tuple[dict[str, tuple[str, set[str]]], list[str]]:
    declarations: dict[str, tuple[str, set[str]]] = {}
    duplicates: list[str] = []
    for coverage in _coverage_files():
        for line in coverage.read_text().splitlines():
            ids = TC_RE.findall(line)
            if not ids:
                continue
            acs = {f"AC-{n}" for n in AC_RE.findall(line)}
            for n in ids:
                tc = f"TC-{n}"
                if tc in declarations:
                    duplicates.append(tc)
                declarations[tc] = (str(coverage.relative_to(REPO)), acs)
    return declarations, duplicates


def test_every_ac_mapped_in_design():
    acs = {ac for ids in _spec_acs().values() for ac in ids}
    assert acs, "no AC-N found in any functional spec"
    design = _design_text()
    missing = sorted(ac for ac in acs - _PENDING_AC if not _cited(ac, design))
    assert not missing, f"AC-N not mapped in any design doc: {missing}"


def test_every_ac_cited_by_a_test():
    acs = {ac for ids in _spec_acs().values() for ac in ids}
    assert acs, "no AC-N found in any functional spec"
    assert _PENDING_AC <= acs, f"stale pending AC ids: {sorted(_PENDING_AC - acs)}"
    declarations, _ = _tc_declarations()
    metadata = _tc_metadata()
    covered = {
        ac
        for tc, (_, tc_acs) in declarations.items()
        if tc in metadata
        for ac in tc_acs
    }
    missing = sorted(ac for ac in acs - _PENDING_AC if ac not in covered)
    assert not missing, f"AC-N with no test-covered TC-N: {missing}"


def test_every_spec_has_verification_coverage():
    specs = _specs()
    assert specs, "no functional specs found"
    missing = []
    for spec in specs:
        coverage_dir = spec.parent / "coverage"
        coverage_files = sorted(coverage_dir.glob("*.md")) if coverage_dir.is_dir() else []
        if not coverage_files or not any(
            "## Test cases" in path.read_text() for path in coverage_files
        ):
            missing.append(str(spec.parent.relative_to(REPO)))
    assert not missing, f"functional spec missing coverage/README.md with '## Test cases': {missing}"


def test_tc_ids_unique():
    declarations, duplicates = _tc_declarations()
    assert declarations, "no TC-N found in any functional spec"
    assert not duplicates, f"duplicate TC ids: {sorted(set(duplicates))}"


def test_every_tc_names_an_ac():
    declarations, _ = _tc_declarations()
    missing = sorted(tc for tc, (_, acs) in declarations.items() if not acs)
    assert not missing, f"TC-N with no AC-N: {missing}"


def test_every_ac_has_a_test_case():
    declarations, _ = _tc_declarations()
    covered = {ac for _, acs in declarations.values() for ac in acs}
    acs = {ac for ids in _spec_acs().values() for ac in ids}
    missing = sorted(acs - covered)
    assert not missing, f"AC-N with no TC-N: {missing}"


def test_tc_metadata_ids_are_declared():
    declarations, _ = _tc_declarations()
    metadata = _tc_metadata()
    unknown = sorted(set(metadata) - set(declarations))
    assert not unknown, f"unknown TC ids in test metadata: {unknown}"


def test_every_tc_cited_by_a_test():
    declarations, _ = _tc_declarations()
    metadata = _tc_metadata()
    assert _PENDING_TC <= set(declarations), (
        f"stale pending TC ids: {sorted(_PENDING_TC - set(declarations))}"
    )
    missing = sorted(
        tc for tc in declarations if tc not in _PENDING_TC and tc not in metadata
    )
    assert not missing, f"TC-N with no test metadata: {missing}"
    missing_partial = sorted(tc for tc in _PARTIAL_PENDING_TC if tc not in metadata)
    assert not missing_partial, f"partial-pending TC-N with no tagged test: {missing_partial}"
    unexpected = sorted(
        tc
        for tc in _PENDING_TC
        if tc in metadata and tc not in _PARTIAL_PENDING_TC
    )
    assert not unexpected, f"pending TC-N tagged on a test: {unexpected}"
    assert _PARTIAL_PENDING_TC <= _PENDING_TC, "partial-pending IDs must stay pending"
