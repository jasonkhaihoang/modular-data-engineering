"""CI test results as evidence for the AI review."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_runner_saves_one_result_per_test_and_replaces_an_earlier_attempt(tmp_path):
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
    results = tmp_path / "results"
    environment = os.environ | {
        "TEST_TARGETS": json.dumps([str(suite)]),
        "EXTRA_ARGS": "[]",
        "TEST_RESULTS_DIR": str(results),
    }

    def run() -> subprocess.CompletedProcess:
        command = [sys.executable, str(REPO / "scripts" / "run_selected_tests.py"), "a/b (c)"]
        return subprocess.run(command, env=environment, capture_output=True, check=False)

    assert run().returncode == 1  # the pytest exit code is kept
    (saved,) = results.iterdir()
    outcomes = {test.split("::")[-1]: o for test, o in json.loads(saved.read_text()).items()}
    assert outcomes == {
        "test_good": "passed",
        "test_bad": "failed",
        "test_later": "skipped",
        "test_many[1]": "passed",
        "test_many[2]": "passed",
        "test_setup": "failed",
    }

    suite.write_text("def test_good(): pass\n")
    assert run().returncode == 0
    (saved,) = results.iterdir()
    assert list(json.loads(saved.read_text()).values()) == ["passed"]

    suite.unlink()  # an attempt that dies before any test leaves no older results behind
    assert run().returncode != 0
    assert not any(json.loads(file.read_text()) for file in results.iterdir())


def _combine(tmp_path, parts: list[dict], needs: dict[str, str], **options) -> tuple[dict, str]:
    for number, part in enumerate(parts):
        folder = tmp_path / "parts" / f"test-results-{number}"
        folder.mkdir(parents=True)
        (folder / "job.json").write_text(json.dumps(part))
    module = _load("combine_test_results")
    tests = module.combine(tmp_path / "parts")
    jobs = {name: {"result": result} for name, result in needs.items()}
    return tests, module.report(tests, jobs, "abc1234def", "https://run", **options)


def test_combined_report_shows_counts_failures_and_the_full_list(tmp_path):
    parts = [
        {"tests/a.py::test_ok": "passed", "tests/a.py::test_kafka": "skipped"},
        {"tests/b.py::test_bad": "failed"},
    ]
    tests, report = _combine(tmp_path, parts, {"unit-contract": "success", "test-behavior": "failure"})
    assert tests == parts[0] | parts[1]
    summary, full_list = report.split("<details>")
    for text in ("abc1234", "CI failed", "1 passed, 1 failed, 1 skipped", "https://run"):
        assert text in summary
    assert "test-behavior: failure" in summary
    assert "tests/b.py::test_bad" in summary and "tests/a.py::test_kafka" in summary
    assert "test_ok" not in summary
    assert "passed tests/a.py::test_ok" in full_list


def test_a_test_run_by_two_jobs_keeps_a_failure_and_prefers_a_pass_over_a_skip(tmp_path):
    parts = [{"a": "failed", "b": "skipped"}, {"a": "passed", "b": "passed"}]
    tests, _ = _combine(tmp_path, parts, {})
    assert tests == {"a": "failed", "b": "passed"}


def test_report_is_cut_to_fit_a_comment_and_says_so(tmp_path):
    part = {f"tests/a.py::test_{n}@x": "failed" for n in range(3000)}
    _, report = _combine(tmp_path, [part], {"unit-contract": "failure"}, limit=60_000)
    assert len(report) <= 60_000
    assert "more on the CI run page" in report
    assert report.rstrip().endswith("</details>")
    assert "@x" not in report  # cannot notify people


def test_no_results_are_reported_without_an_error(tmp_path):
    tests, report = _combine(tmp_path, [], {"unit-contract": "failure"})
    assert tests == {}
    assert "0 passed, 0 failed, 0 skipped" in report


def test_every_ci_test_job_saves_its_results_and_the_last_job_combines_them():
    jobs = yaml.safe_load((REPO / ".github/workflows/ci.yml").read_text())["jobs"]
    test_jobs = {n for n, j in jobs.items() if "run_selected_tests.py" in str(j["steps"])}
    assert len(test_jobs) == 4
    names = set()
    for name in test_jobs:
        steps = jobs[name]["steps"]
        upload = next(s for s in steps if "upload-artifact" in s.get("uses", ""))
        assert upload["if"] == "always()"
        assert upload["with"]["overwrite"] is True
        assert upload["with"]["name"].startswith("test-results-")
        names.add(upload["with"]["name"])
    assert len(names) == 4
    combine = jobs["test-results"]
    assert set(combine["needs"]) == set(jobs) - {"test-results", "test-results-comment"}
    assert "!cancelled()" in combine["if"]


def test_only_the_comment_job_can_write_and_it_runs_no_repository_code():
    workflow = yaml.safe_load((REPO / ".github/workflows/ci.yml").read_text())
    assert workflow["permissions"] == {"contents": "read"}
    writers = [n for n, j in workflow["jobs"].items() if "write" in str(j.get("permissions"))]
    assert writers == ["test-results-comment"]
    job = workflow["jobs"]["test-results-comment"]
    assert job["permissions"] == {"pull-requests": "write"}
    assert job["continue-on-error"] is True
    assert not any("checkout" in step.get("uses", "") for step in job["steps"])


TESTS = {"tests/a.py::test_ok": "passed", "tests/a.py::test_live[a b]": "skipped"}


class _GitHub:
    """Stands in for the GitHub API: each list of runs is one answer over time."""

    def __init__(self, polls: list[list[dict]], jobs=()):
        self.polls, self._jobs = polls, list(jobs)

    def runs(self, commit: str) -> list[dict]:
        assert commit == "abc1234def"
        return self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]

    def jobs(self, run_id: int) -> list[dict]:
        return self._jobs

    def tests(self, run_id: int) -> dict[str, str]:
        return TESTS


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


def test_waits_for_ci_then_lists_each_test():
    state, tests, report = _collect(_GitHub([[], [RUNNING], [PASSED]], [JOB]))
    assert (state, tests) == ("passed", TESTS)
    assert "abc1234def" in report
    assert "passed tests/a.py::test_ok" in report
    assert "skipped tests/a.py::test_live[a b]" in report


@pytest.mark.parametrize("conclusion", ["failure", "timed_out", "startup_failure"])
def test_failed_job_is_named(conclusion):
    job = JOB | {"conclusion": "failure"}
    run = PASSED | {"conclusion": conclusion}
    state, _, report = _collect(_GitHub([[run]], [job]))
    assert state == "failed"
    assert "unit-contract: failure" in report


@pytest.mark.parametrize(
    ("polls", "state"), [([[]], "not started"), ([[RUNNING]], "still running")]
)
def test_gives_up_waiting_at_the_limit_and_says_so(polls, state):
    found, tests, report = _collect(_GitHub(polls, [JOB | {"status": "in_progress", "conclusion": None}]))
    assert (found, tests) == (state, {})
    assert state in report


def test_no_wait_reports_what_is_there_now():
    assert _collect(_GitHub([[RUNNING], [PASSED]], [JOB]), wait_minutes=0)[0] == "still running"


def test_unreadable_results_are_reported_not_raised():
    class Broken(_GitHub):
        def jobs(self, run_id):
            raise OSError("HTTP 502")

    state, tests, report = _collect(Broken([[PASSED]]))
    assert (state, tests) == ("could not be read", {})
    assert "HTTP 502" in report


def test_missing_results_file_keeps_the_ci_state_and_says_so():
    class NoFile(_GitHub):
        def tests(self, run_id):
            raise OSError("no artifact")

    state, tests, report = _collect(NoFile([[PASSED]], [JOB]))
    assert (state, tests) == ("passed", {})
    assert "unit-contract: success" in report
    assert "test results could not be read: no artifact" in report


def test_brief_api_error_while_waiting_does_not_end_the_wait():
    class Flaky(_GitHub):
        failed = False

        def runs(self, commit):
            if not self.failed:
                self.failed = True
                raise OSError("HTTP 502")
            return super().runs(commit)

    assert _collect(Flaky([[RUNNING], [PASSED]], [JOB]))[0] == "passed"
