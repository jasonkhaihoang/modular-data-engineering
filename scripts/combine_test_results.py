#!/usr/bin/env python3
"""Combine the results of all CI test jobs into one file and one Markdown report.

`tests.json` is the evidence for the AI review (`scripts/ci_results.py`).
`comment.md` is the same content for people, cut to fit a pull request comment.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

MARKER = "<!-- ci-test-results -->"  # ci.yml finds the comment to replace by this.
MAX_COMMENT = 60_000  # GitHub rejects comments over 65,536 characters.
STRENGTH = ("skipped", "passed", "failed")


def combine(folder: Path) -> dict[str, str]:
    """Return one outcome per test; for a test run twice, the one that says most."""
    tests: dict[str, str] = {}
    for file in sorted(folder.rglob("*.json")):
        for test, outcome in json.loads(file.read_text()).items():
            tests[test] = max(tests.get(test, "skipped"), outcome, key=STRENGTH.index)
    return tests


def _state(jobs: dict[str, dict]) -> str:
    results = {job["result"] for job in jobs.values()}
    if "failure" in results:
        return "failed"
    return "cancelled" if "cancelled" in results else "passed"


def report(
    tests: dict[str, str], jobs: dict[str, dict], commit: str, url: str, limit: int | None = None
) -> str:
    """Return the Markdown report, cut to `limit` characters if given."""
    # A zero-width space stops names from notifying people.
    tests = {test.replace("@", "@\u200b"): outcome for test, outcome in tests.items()}
    names = {state: [t for t, o in tests.items() if o == state] for state in STRENGTH}
    counts = ", ".join(f"{len(names[o])} {o}" for o in ("passed", "failed", "skipped"))
    head = [
        MARKER,
        f"## CI {_state(jobs)}: {counts}",
        "",
        f"Commit {commit[:7]}. [CI run]({url})",
    ]
    lines = [f"- Job {n}: {j['result']}" for n, j in jobs.items() if j["result"] == "failure"]
    for outcome in ("failed", "skipped"):
        if names[outcome]:
            lines += ["", f"### {outcome.capitalize()} tests", ""]
            lines += [f"- `{test}`" for test in names[outcome]]
    full_list = [f"{outcome} {test}" for test, outcome in sorted(tests.items())]

    # Half each at most, so a long list of failures still leaves room for the rest.
    lines = _cut(lines, limit and limit // 2)
    used = sum(len(line) + 1 for line in head + lines)
    full_list = _cut(full_list, limit and limit - used - 200)
    fold = ["", "<details><summary>All tests</summary>", "", "```text", *full_list, "```", ""]
    return "\n".join([*head, "", *lines, *fold, "</details>", ""])


def _cut(lines: list[str], limit: int | None) -> list[str]:
    if limit is None:
        return lines
    used = 0
    for count, line in enumerate(lines):
        used += len(line) + 1
        if used > limit:
            return [*lines[:count], f"... {len(lines) - count} more on the CI run page"]
    return lines


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", type=Path, required=True, help="folder with one file per job")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    tests = combine(args.results)
    context = (json.loads(os.environ["JOBS"]), os.environ["COMMIT"], os.environ["RUN_URL"])
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "tests.json").write_text(json.dumps(tests, indent=0))
    (args.out / "comment.md").write_text(report(tests, *context, limit=MAX_COMMENT))
    print(report(tests, *context))


if __name__ == "__main__":
    main()
