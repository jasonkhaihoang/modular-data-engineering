#!/usr/bin/env python3
"""Write the CI results of a pull request's commit to a file for the AI review.

Waits for CI to finish, up to a limit, then lists every job and every test result
that CI printed (`scripts/pytest_ci_results.py`). Never fails the review: if the
results cannot be read, the file says so.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import time
from collections.abc import Callable
from pathlib import Path

POLL_SECONDS = 30
START_GRACE_MINUTES = 5  # CI that has not started by then is not coming.
TIMESTAMP = re.compile(r"^\S+Z ")
COLOUR = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
STATES = {
    "success": "passed",
    "failure": "failed",
    "timed_out": "failed",
    "startup_failure": "failed",
}


class GitHub:
    """The `gh` command line, for one repository."""

    def __init__(self, repository: str):
        self._base = f"repos/{repository}"

    def _api(self, path: str, *flags: str) -> str:
        result = subprocess.run(
            ["gh", "api", f"{self._base}/{path}", *flags],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode:
            raise OSError(result.stderr.strip() or f"gh api failed for {path}")
        return result.stdout

    def head(self, pull_request: str) -> str:
        return json.loads(self._api(f"pulls/{pull_request}"))["head"]["sha"]

    def runs(self, commit: str) -> list[dict]:
        query = f"actions/workflows/ci.yml/runs?head_sha={commit}&event=pull_request"
        return json.loads(self._api(query))["workflow_runs"]

    def jobs(self, run_id: int) -> list[dict]:
        return json.loads(self._api(f"actions/runs/{run_id}/jobs?per_page=100"))["jobs"]

    def log(self, job_id: int) -> str:
        # Newer `gh` versions refuse the colour codes in CI logs without this flag; older ones
        # do not know the flag.
        path, flag = f"actions/jobs/{job_id}/logs", "--allow-escape-sequences"
        try:
            return self._api(path)
        except OSError as exc:
            if flag not in str(exc):
                raise
            return self._api(path, flag)


def parse_results(log: str) -> list[str]:
    """Return `<outcome> <test>` for each test in the job's last attempt."""
    results: list[str] = []
    for line in log.splitlines():
        text = TIMESTAMP.sub("", COLOUR.sub("", line))
        if text == "CI_TEST_START":
            results = []
        elif text.startswith("CI_TEST "):
            results.append(text.removeprefix("CI_TEST "))
    return results


def _job_results(github, job_id: int) -> list[str]:
    try:
        return parse_results(github.log(job_id)) or ["(no test results printed)"]
    except OSError as exc:
        return [f"(log could not be read: {exc})"]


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
) -> tuple[str, str]:
    """Return how CI ended for a commit, and the report for the reviewer."""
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
            lines += ["", f"## {job['name']}: {job['conclusion'] or job['status']}"]
            if job["status"] == "completed" and job["conclusion"] != "skipped":
                lines += _job_results(github, job["id"])
    except (OSError, ValueError, KeyError) as exc:
        state = "could not be read"
        lines += ["", f"Reading the results failed: {exc}"]
    return state, "\n".join([f"# CI results for commit {commit}", "", f"CI {state}.", *lines, ""])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pr", required=True)
    parser.add_argument("--commit", help="defaults to the pull request's latest commit")
    parser.add_argument("--wait-minutes", type=float, default=0)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    github = GitHub(os.environ["GITHUB_REPOSITORY"])
    commit = args.commit or github.head(args.pr)
    state, report = collect(github, commit, wait_minutes=args.wait_minutes)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(report)
    print(f"CI {state} for {commit}")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a") as file:
            file.write(f"state={state}\n")


if __name__ == "__main__":
    main()
