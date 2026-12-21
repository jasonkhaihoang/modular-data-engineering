"""AC/TC traceability invariant.

Functional specs declare acceptance criteria (`AC-N`) and normative test cases
(`TC-N`). This test enforces that:

- every AC-N declared in a functional spec is mapped in a design doc and cited
  by at least one test;
- every functional spec has a `## Test cases` section;
- TC-N IDs are globally unique and each names the AC-N it defends;
- every declared AC-N is covered by at least one TC-N;
- every declared TC-N is cited by at least one test.

Presence, not completeness: one citation per ID passes. Specs without AC-N or
TC-N impose no ID constraint (lazy adoption).
"""

from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent.parent
FUNCTIONAL = REPO / "docs" / "functional"
AC_RE = re.compile(r"\bAC-(\d+)\b")
TC_RE = re.compile(r"\bTC-(\d+)\b")

# Approved but not yet implemented: serving-auth tail (#29/#30).
# Implemented in #28 (dbt batch + UC Iceberg REST gold serving): TC-54, TC-55, TC-64.
# Implemented in #29 (finance mart + finance serving/isolation): TC-37..TC-53, AC-18..AC-20.
# Implemented in #30 (CDC + streaming + Delta CDF + watermark + native Iceberg RT):
#   AC-21..AC-25, TC-56..TC-63, TC-66 (UniForm freshness metadata check + RT no-lag).
# Remaining pending: serving auth (TC-65) keeps AC-26 open until it lands.
# Remove each ID as its ticket lands; stale entries fail below.
_PENDING_AC = {"AC-26"}
_PENDING_TC = {"TC-65"}

DESIGN_DOCS = sorted(
    [
        *(REPO / "docs" / "design" / "master").glob("*.md"),
        *(REPO / "docs" / "design" / "domains").glob("*.md"),
    ]
)


def _specs() -> list[Path]:
    return sorted(FUNCTIONAL.rglob("*.md"))


def _spec_acs() -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for spec in _specs():
        acs = {f"AC-{n}" for n in AC_RE.findall(spec.read_text())}
        if acs:
            found[str(spec.relative_to(REPO))] = acs
    return found


def _design_text() -> str:
    return "\n".join(p.read_text() for p in DESIGN_DOCS if p.exists())


def _test_text() -> str:
    parts = []
    for path in (REPO / "tests").rglob("test_*.py"):
        parts.append(path.read_text())
        parts.append(path.name)
    return "\n".join(parts)


def _cited(identifier: str, text: str) -> bool:
    return re.search(rf"\b{re.escape(identifier)}\b", text) is not None


def _tc_declarations() -> tuple[dict[str, tuple[str, set[str]]], list[str]]:
    declarations: dict[str, tuple[str, set[str]]] = {}
    duplicates: list[str] = []
    for spec in _specs():
        for line in spec.read_text().splitlines():
            ids = TC_RE.findall(line)
            if not ids:
                continue
            acs = {f"AC-{n}" for n in AC_RE.findall(line)}
            for n in ids:
                tc = f"TC-{n}"
                if tc in declarations:
                    duplicates.append(tc)
                declarations[tc] = (str(spec.relative_to(REPO)), acs)
    return declarations, duplicates


def test_every_ac_mapped_in_design():
    acs = {ac for ids in _spec_acs().values() for ac in ids}
    assert acs, "no AC-N found in any functional spec"
    design = _design_text()
    missing = sorted(ac for ac in acs if not _cited(ac, design))
    assert not missing, f"AC-N not mapped in any design doc: {missing}"


def test_every_ac_cited_by_a_test():
    acs = {ac for ids in _spec_acs().values() for ac in ids}
    assert acs, "no AC-N found in any functional spec"
    assert _PENDING_AC <= acs, f"stale pending AC ids: {sorted(_PENDING_AC - acs)}"
    tests = _test_text()
    missing = sorted(ac for ac in acs - _PENDING_AC if not _cited(ac, tests))
    assert not missing, f"AC-N with no defending test: {missing}"


def test_every_spec_has_test_cases_section():
    specs = _specs()
    assert specs, "no functional specs found"
    missing = [
        str(spec.relative_to(REPO))
        for spec in specs
        if "## Test cases" not in spec.read_text()
    ]
    assert not missing, f"functional spec missing '## Test cases': {missing}"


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


def test_every_tc_cited_by_a_test():
    declarations, _ = _tc_declarations()
    assert _PENDING_TC <= set(declarations), (
        f"stale pending TC ids: {sorted(_PENDING_TC - set(declarations))}"
    )
    tests = _test_text()
    missing = sorted(tc for tc in declarations if tc not in _PENDING_TC and not _cited(tc, tests))
    assert not missing, f"TC-N with no defending test: {missing}"
