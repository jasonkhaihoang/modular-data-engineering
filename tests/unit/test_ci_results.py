"""CI test results as evidence for the AI review."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_runner_prints_one_result_line_per_test(tmp_path):
    suite = tmp_path / "test_sample.py"
    suite.write_text(
        "import pytest\n"
        "def test_good(): print('noise')\n"
        "def test_bad(): assert False\n"
        "@pytest.mark.skip(reason='needs Kafka')\n"
        "def test_later(): pass\n"
        "@pytest.mark.parametrize('n', [1, 2])\n"
        "def test_many(n): pass\n"
        "@pytest.fixture\n"
        "def broken(): raise OSError('no service')\n"
        "def test_setup(broken): pass\n"
    )
    result = subprocess.run(
        [sys.executable, str(REPO / "scripts" / "run_selected_tests.py"), "sample"],
        env=os.environ | {"TEST_TARGETS": json.dumps([str(suite)]), "EXTRA_ARGS": "[]"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1  # the pytest exit code is kept
    lines = [line for line in result.stdout.splitlines() if line.startswith("CI_TEST ")]
    outcomes = {line.split("::")[-1]: line.split()[1] for line in lines}
    assert outcomes == {
        "test_good": "passed",
        "test_bad": "failed",
        "test_later": "skipped",
        "test_many[1]": "passed",
        "test_many[2]": "passed",
        "test_setup": "failed",
    }


LOG = """\
2027-01-02T04:00:00.0000000Z CI_TEST_START
2027-01-02T04:00:00.0000000Z CI_TEST failed tests/a.py::test_flaky
2027-01-02T04:00:01.0000000Z noise CI_TEST passed tests/a.py::test_fake
2027-01-02T04:00:02.0000000Z CI_TEST_START
2027-01-02T04:00:02.0000000Z \x1b[32mCI_TEST passed tests/a.py::test_flaky\x1b[0m
2027-01-02T04:00:02.0000000Z CI_TEST skipped tests/a.py::test_live[a b]
"""


class _GitHub:
    """Stands in for the GitHub API: each list of runs is one answer over time."""

    def __init__(self, polls: list[list[dict]], jobs=(), log: str = LOG):
        self.polls, self._jobs, self._log = polls, list(jobs), log

    def runs(self, commit: str) -> list[dict]:
        assert commit == "abc1234def"
        return self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]

    def jobs(self, run_id: int) -> list[dict]:
        return self._jobs

    def log(self, job_id: int) -> str:
        return self._log


def _collect(github, *, wait_minutes=10):
    clock = [0.0]

    def sleep(seconds):
        clock[0] += seconds

    return _load("ci_results").collect(
        github, "abc1234def", wait_minutes=wait_minutes, sleep=sleep, now=lambda: clock[0]
    )


RUNNING = {"id": 1, "status": "in_progress", "conclusion": None}
PASSED = {"id": 1, "status": "completed", "conclusion": "success"}
JOB = {"id": 5, "name": "unit-contract", "status": "completed", "conclusion": "success"}


def test_waits_for_ci_then_lists_each_test_from_its_last_attempt():
    state, report = _collect(_GitHub([[], [RUNNING], [PASSED]], [JOB]))
    assert state == "passed"
    assert "abc1234def" in report
    assert "passed tests/a.py::test_flaky" in report
    assert "failed tests/a.py::test_flaky" not in report
    assert "skipped tests/a.py::test_live[a b]" in report
    assert "test_fake" not in report


@pytest.mark.parametrize("conclusion", ["failure", "timed_out", "startup_failure"])
def test_failed_job_is_named(conclusion):
    job = JOB | {"conclusion": "failure"}
    run = PASSED | {"conclusion": conclusion}
    state, report = _collect(_GitHub([[run]], [job]))
    assert state == "failed"
    assert "unit-contract: failure" in report


@pytest.mark.parametrize(
    ("polls", "state"), [([[]], "not started"), ([[RUNNING]], "still running")]
)
def test_gives_up_waiting_at_the_limit_and_says_so(polls, state):
    found, report = _collect(_GitHub(polls, [JOB | {"status": "in_progress", "conclusion": None}]))
    assert found == state
    assert state in report


def test_no_wait_reports_what_is_there_now():
    assert _collect(_GitHub([[RUNNING], [PASSED]], [JOB]), wait_minutes=0)[0] == "still running"


def test_unreadable_results_are_reported_not_raised():
    class Broken(_GitHub):
        def jobs(self, run_id):
            raise OSError("HTTP 502")

    state, report = _collect(Broken([[PASSED]]))
    assert state == "could not be read"
    assert "HTTP 502" in report


def test_one_unreadable_log_keeps_the_other_results():
    class Partial(_GitHub):
        def log(self, job_id):
            if job_id == 6:
                raise OSError("HTTP 410")
            return super().log(job_id)

    jobs = [JOB, JOB | {"id": 6, "name": "test-pipeline"}]
    state, report = _collect(Partial([[PASSED]], jobs))
    assert state == "passed"
    assert "passed tests/a.py::test_flaky" in report
    assert "(log could not be read: HTTP 410)" in report


@pytest.mark.parametrize("refuses_colour", [True, False])
def test_log_is_read_by_gh_versions_with_and_without_the_colour_check(monkeypatch, refuses_colour):
    flag = "--allow-escape-sequences"

    def run(command, **_kwargs):
        if refuses_colour and flag not in command:
            return subprocess.CompletedProcess(command, 1, stdout="", stderr=f"use {flag}")
        if not refuses_colour and flag in command:
            return subprocess.CompletedProcess(command, 1, stdout="", stderr="unknown flag")
        return subprocess.CompletedProcess(command, 0, stdout="the log", stderr="")

    module = _load("ci_results")
    monkeypatch.setattr(module.subprocess, "run", run)
    assert module.GitHub("o/r").log(5) == "the log"


def test_brief_api_error_while_waiting_does_not_end_the_wait():
    class Flaky(_GitHub):
        failed = False

        def runs(self, commit):
            if not self.failed:
                self.failed = True
                raise OSError("HTTP 502")
            return super().runs(commit)

    assert _collect(Flaky([[RUNNING], [PASSED]], [JOB]))[0] == "passed"
