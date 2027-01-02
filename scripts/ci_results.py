#!/usr/bin/env python3
"""Write the CI results of a pull request's commit to a file for the AI review.

Waits for CI to finish, up to a limit, then lists every job and every test in the
results file that CI saved (`scripts/combine_test_results.py`). Never fails the
review: if the results cannot be read, the report says so.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

POLL_SECONDS = 30
START_GRACE_MINUTES = 5  # CI that has not started by then is not coming.
STATES = {
    "success": "passed",
    "failure": "failed",
    "timed_out": "failed",
    "startup_failure": "failed",
}


class GitHub:
    """The `gh` command line, for one repository."""

    def __init__(self, repository: str):
        self._repository = repository

    def _gh(self, *arguments: str) -> str:
        result = subprocess.run(["gh", *arguments], capture_output=True, text=True, check=False)
        if result.returncode:
            raise OSError(result.stderr.strip() or f"gh failed: {' '.join(arguments)}")
        return result.stdout

    def _api(self, path: str) -> str:
        return self._gh("api", f"repos/{self._repository}/{path}")

    def head(self, pull_request: str) -> str:
        return json.loads(self._api(f"pulls/{pull_request}"))["head"]["sha"]

    def runs(self, commit: str) -> list[dict]:
        query = f"actions/workflows/ci.yml/runs?head_sha={commit}&event=pull_request"
        return json.loads(self._api(query))["workflow_runs"]

    def jobs(self, run_id: int) -> list[dict]:
        return json.loads(self._api(f"actions/runs/{run_id}/jobs?per_page=100"))["jobs"]

    def tests(self, run_id: int) -> dict[str, str]:
        with tempfile.TemporaryDirectory() as folder:
            source = ("--repo", self._repository, "--name", "ci-results", "--dir", folder)
            self._gh("run", "download", str(run_id), *source)
            return json.loads((Path(folder) / "tests.json").read_text())


def _wait(github, commit: str, wait_minutes: float, sleep: Callable, now: Callable) -> dict | None:
    start = now()
    while True:
        expired = now() - start >= wait_minutes * 60
        try:
            run = max(github.runs(commit), key=lambda item: item["id"], default=None)
        except OSError:
            if expired:
                raise
        else:
            if run is None:
                expired = expired or now() - start >= START_GRACE_MINUTES * 60
            if expired or (run and run["status"] == "completed"):
                return run
        sleep(POLL_SECONDS)


def collect(
    github,
    commit: str,
    *,
    wait_minutes: float,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], float] = time.monotonic,
) -> tuple[str, dict[str, str], str]:
    """Return how CI ended for a commit, the outcome of each test, and a report of both."""
    tests: dict[str, str] = {}
    lines: list[str] = []
    try:
        run = _wait(github, commit, wait_minutes, sleep, now)
        if run is None:
            state = "not started"
        elif run["status"] != "completed":
            state = "still running"
        else:
            state = STATES.get(run["conclusion"], run["conclusion"])
        for job in github.jobs(run["id"]) if run else []:
            lines.append(f"- {job['name']}: {job['conclusion'] or job['status']}")
        if run and run["status"] == "completed":
            try:
                tests = github.tests(run["id"])
                lines += ["", "## Tests", "", *(f"{o} {test}" for test, o in tests.items())]
            except (OSError, ValueError) as exc:
                lines += ["", f"The test results could not be read: {exc}"]
    except (OSError, ValueError, KeyError) as exc:
        state = "could not be read"
        lines += ["", f"Reading the results failed: {exc}"]
    head = [f"# CI results for commit {commit}", "", f"CI {state}.", "", "## Jobs", ""]
    return state, tests, "\n".join([*head, *lines, ""])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pr", required=True)
    parser.add_argument("--commit", help="defaults to the pull request's latest commit")
    parser.add_argument("--wait-minutes", type=float, default=0)
    parser.add_argument("--out", type=Path, required=True, help="folder for the results")
    args = parser.parse_args()
    github = GitHub(os.environ["GITHUB_REPOSITORY"])
    commit = args.commit or github.head(args.pr)
    state, tests, report = collect(github, commit, wait_minutes=args.wait_minutes)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "ci-results.md").write_text(report)
    (args.out / "tests.json").write_text(json.dumps(tests))
    print(f"CI {state} for {commit}")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a") as file:
            file.write(f"state={state}\n")


if __name__ == "__main__":
    main()
