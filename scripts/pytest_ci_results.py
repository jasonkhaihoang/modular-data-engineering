"""Pytest plugin: print one `CI_TEST <outcome> <test>` line per test.

The AI review reads these lines as evidence (`scripts/ci_results.py`). The start
line marks a new attempt, so a retried job reports only its last one.
"""

START = "CI_TEST_START"
LINE = "CI_TEST"
_outcomes: dict[str, str] = {}


def pytest_runtest_logreport(report) -> None:
    # Setup, call and teardown each report; the worst outcome counts.
    rank = ("passed", "skipped", "failed")
    previous = _outcomes.get(report.nodeid, "passed")
    _outcomes[report.nodeid] = max(previous, report.outcome, key=rank.index)


def pytest_terminal_summary(terminalreporter) -> None:
    terminalreporter.write_line("")
    terminalreporter.write_line(START)
    for test, outcome in _outcomes.items():
        terminalreporter.write_line(f"{LINE} {outcome} {test}")
