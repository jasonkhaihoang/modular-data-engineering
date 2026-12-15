"""AC traceability invariant: every AC-N declared in a functional spec must be
mapped in a design doc and cited by at least one test.

Presence, not completeness: one citation per AC-N passes. Specs without AC-N
impose no constraint (lazy adoption).
"""

from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent.parent
AC_RE = re.compile(r"\bAC-(\d+)\b")

DESIGN_DOCS = [
    REPO / "docs" / "design" / "master" / "architecture.md",
    REPO / "docs" / "functional" / "fake-world-harness.md",
]


def _spec_acs() -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for spec in (REPO / "docs" / "functional").glob("*.md"):
        acs = set(f"AC-{n}" for n in AC_RE.findall(spec.read_text()))
        if acs:
            found[spec.name] = acs
    return found


def _design_text() -> str:
    return "\n".join(p.read_text() for p in DESIGN_DOCS if p.exists())


def _test_text() -> str:
    parts = []
    for path in (REPO / "tests").rglob("test_*.py"):
        parts.append(path.read_text())
        parts.append(path.name)
    return "\n".join(parts)


def test_every_ac_mapped_in_design():
    acs = {ac for ids in _spec_acs().values() for ac in ids}
    assert acs, "no AC-N found in any functional spec"
    design = _design_text()
    missing = sorted(ac for ac in acs if ac not in design)
    assert not missing, f"AC-N not mapped in any design doc: {missing}"


def test_every_ac_cited_by_a_test():
    acs = {ac for ids in _spec_acs().values() for ac in ids}
    assert acs, "no AC-N found in any functional spec"
    tests = _test_text()
    missing = sorted(ac for ac in acs if ac not in tests)
    assert not missing, f"AC-N with no defending test: {missing}"
