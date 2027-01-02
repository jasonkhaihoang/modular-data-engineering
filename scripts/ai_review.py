#!/usr/bin/env python3
"""Turn Claude's structured review into the pull request comment.

The `AI review` workflow passes the review as JSON in `REVIEW_JSON`. The verdict
is worked out here, so each comment has exactly one and it always agrees with
the findings. Output that is missing or malformed becomes "Could not review".

Claude names the tests behind each criterion. Their outcomes are looked up in the
CI results file (`CI_TESTS`), and a status they do not support is corrected.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

MAX_COMMENT = 65_000  # GitHub rejects comments over 65,536 characters.
FINDING_FIELDS = ("location", "title", "reason", "suggestion")
CRITERION_STATUSES = ("met", "not met", "not verifiable")
EVIDENCE = ("test", "code", "manual")
NO_OUTPUT = "The review did not return a usable result. Check the workflow run for details."


def _text(item: dict, field: str) -> str:
    value = item[field]
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be non-empty text")
    return value.strip()


def _findings(items: list[dict], empty: str) -> list[str]:
    if not items:
        return [empty]
    lines = []
    for number, item in enumerate(items, 1):
        location, title, reason, suggestion = (_text(item, f) for f in FINDING_FIELDS)
        lines += [
            f"{number}. **{title}** (`{location}`)",
            f"   - **Why it matters:** {_indent(reason)}",
            f"   - **Suggestion:** {_indent(suggestion)}",
        ]
    return lines


def _indent(text: str) -> str:
    return text.replace("\n", "\n     ")


def _outcome(test: str, outcomes: dict[str, str]) -> str:
    """Return a test's outcome. A name without parameters covers all its cases."""
    found = {o for name, o in outcomes.items() if name == test or name.startswith(f"{test}[")}
    worst_first = ("failed", "skipped", "passed")
    return next((o for o in worst_first if o in found), "not in the CI results")


def _checked(item: dict, outcomes: dict[str, str]) -> dict:
    """Return the criterion with a status that its evidence supports."""
    claimed, evidence = item["status"], item["evidence"]
    if claimed not in CRITERION_STATUSES or evidence not in EVIDENCE:
        raise ValueError(f"unknown criterion status or evidence: {claimed}, {evidence}")
    found = {test: _outcome(test, outcomes) for test in item["tests"]}
    unproven = [f"{test}: {outcome}" for test, outcome in found.items() if outcome != "passed"]
    status, reason = claimed, "; ".join(unproven)
    if evidence == "manual":
        status, reason = "not verifiable", "a manual check needs a person"
    elif "failed" in found.values():
        status = "not met"
    elif claimed == "met" and (unproven or (evidence == "test" and not found)):
        status, reason = "not verifiable", reason or "no test was named"
    if status == claimed:
        return item
    note = f'{item["note"]} (Corrected from "{claimed}": {reason}.)'.strip()
    return item | {"status": status, "note": note}


def _note(item: dict) -> str:
    names = ", ".join(f"`{test}`" for test in item["tests"])
    return f"{item['note']} Tests: {names}." if names else str(item["note"])


def _criteria(items: list[dict]) -> list[str]:
    rows = []
    for item in items:
        cells = (_text(item, "id"), item["status"], _note(item))
        rows.append("| " + " | ".join(" ".join(c.split()).replace("|", "\\|") for c in cells) + " |")
    return ["| Criterion | Status | Note |", "|---|---|---|", *rows]


def _compose(review: dict, ci_state: str, outcomes: dict[str, str]) -> str:
    problems = review["problems"]
    criteria = [_checked(item, outcomes) for item in review["criteria"]]
    linked_issues = review["linked_issues"]
    if review["completed"] is not True:
        verdict = "Could not review"
        intro = str(review["incomplete_reason"]).strip() or NO_OUTPUT
    elif ci_state == "failed":
        verdict, intro = "Changes recommended", "CI failed for this commit."
    elif problems or any(item["status"] == "not met" for item in criteria):
        verdict, intro = "Changes recommended", ""
    else:
        verdict, intro = "Ready to merge", ""

    parts = [f"## AI review: {verdict}", intro, str(review["summary"]).strip()]
    parts += ["### Problems to fix", "\n".join(_findings(problems, "No problems found."))]
    parts += [
        "### Suggested improvements",
        "\n".join(_findings(review["improvements"], "No improvements suggested.")),
    ]
    if criteria:
        parts += ["### Linked issue criteria", "\n".join(_criteria(criteria))]
    elif linked_issues:
        issues = ", ".join(f"#{number}" for number in linked_issues)
        parts += ["### Linked issue criteria", f"No acceptance criteria reported for {issues}."]
    return "\n\n".join(part for part in parts if part)


def render_review(
    raw: str,
    error: str = "",
    commit: str = "",
    ci_state: str = "",
    outcomes: dict[str, str] | None = None,
) -> str:
    """Return the Markdown comment for one review result, or for the error that prevented it."""
    try:
        body = _compose(json.loads(raw), ci_state, outcomes or {})
    except (ValueError, KeyError, TypeError, AttributeError):
        body = f"## AI review: Could not review\n\n{NO_OUTPUT}"
        if error.strip():
            body += f"\n\nClaude reported: {error.strip()}"
    # A zero-width space stops names in the review from notifying people.
    body = body.replace("@", "@\u200b")
    reviewed = f"Reviewed commit {commit[:7]}. CI: {ci_state or 'unknown'}. " if commit else ""
    footer = f"\n\n_{reviewed}Advisory only: this verdict does not approve or block the pull request._"
    if len(body) + len(footer) > MAX_COMMENT:
        footer = "\n\n**This review was cut because it is too long for one comment.**" + footer
    return body[: MAX_COMMENT - len(footer)] + footer


def _read_outcomes(path: str) -> dict[str, str]:
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}  # Nothing is proven, so no criterion stays "met" on a test.


if __name__ == "__main__":
    names = ("REVIEW_JSON", "REVIEW_ERROR", "REVIEW_COMMIT", "CI_STATE")
    context = [os.environ.get(name, "") for name in names]
    print(render_review(*context, outcomes=_read_outcomes(os.environ.get("CI_TESTS", ""))))
