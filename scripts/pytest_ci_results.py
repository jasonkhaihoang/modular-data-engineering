"""Pytest plugin: save `{test: outcome}` as JSON to the file in `CI_TEST_RESULTS`."""

import json
import os
from pathlib import Path

_outcomes: dict[str, str] = {}


def pytest_runtest_logreport(report) -> None:
    # Setup, call and teardown each report; the worst outcome counts.
    rank = ("passed", "skipped", "failed")
    previous = _outcomes.get(report.nodeid, "passed")
    _outcomes[report.nodeid] = max(previous, report.outcome, key=rank.index)


def pytest_terminal_summary() -> None:
    Path(os.environ["CI_TEST_RESULTS"]).write_text(json.dumps(_outcomes))
