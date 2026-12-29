"""Retry CI commands only on transient dependency/network failures."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "retry_transient.py"


def _load_retry_module():
    spec = importlib.util.spec_from_file_location("retry_transient", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    )


def _write_script(path: Path, body: str) -> Path:
    path.write_text(body)
    return path


def test_retries_transient_maven_failure_then_succeeds(tmp_path: Path):
    counter = tmp_path / "attempts"
    script = _write_script(
        tmp_path / "flaky.py",
        """
import pathlib
import sys

counter = pathlib.Path(sys.argv[1])
attempt = int(counter.read_text()) if counter.exists() else 0
attempt += 1
counter.write_text(str(attempt))
if attempt == 1:
    print("java.lang.RuntimeException: [unresolved dependency: io.delta#delta-spark_4.0_2.13;4.4.1: not found]", file=sys.stderr)
    raise SystemExit(1)
print("ok")
""",
    )
    result = _run(
        "--attempts", "3", "--delay", "0", "--", sys.executable, str(script), str(counter)
    )
    assert result.returncode == 0
    assert counter.read_text() == "2"
    assert "retrying" in result.stderr.lower()
    assert "ok" in result.stdout


def test_does_not_retry_real_test_failure(tmp_path: Path):
    counter = tmp_path / "attempts"
    script = _write_script(
        tmp_path / "fail.py",
        """
import pathlib
import sys

counter = pathlib.Path(sys.argv[1])
attempt = int(counter.read_text()) if counter.exists() else 0
counter.write_text(str(attempt + 1))
print("AssertionError: expected 2, got 1", file=sys.stderr)
raise SystemExit(2)
""",
    )
    result = _run(
        "--attempts", "3", "--delay", "0", "--", sys.executable, str(script), str(counter)
    )
    assert result.returncode == 2
    assert counter.read_text() == "1"
    assert "retrying" not in result.stderr.lower()


def test_gives_up_after_retry_budget(tmp_path: Path):
    counter = tmp_path / "attempts"
    script = _write_script(
        tmp_path / "always_transient.py",
        """
import pathlib
import sys

counter = pathlib.Path(sys.argv[1])
attempt = int(counter.read_text()) if counter.exists() else 0
counter.write_text(str(attempt + 1))
print("module not found: io.delta#delta-spark_4.0_2.13;4.4.1", file=sys.stderr)
raise SystemExit(1)
""",
    )
    result = _run(
        "--attempts", "2", "--delay", "0", "--", sys.executable, str(script), str(counter)
    )
    assert result.returncode == 1
    assert counter.read_text() == "2"
    assert "giving up after 2 attempts" in result.stderr


def test_retry_delay_uses_capped_exponential_backoff():
    retry = _load_retry_module()
    assert retry.retry_delay(0, 1) == 0.0
    first = retry.retry_delay(5, 1)
    second = retry.retry_delay(5, 2)
    assert 5.0 <= first <= 6.25
    assert 10.0 <= second <= 12.5
    assert retry.retry_delay(5, 10) <= 75.0


def test_ci_wraps_spark_seed_and_test_steps_with_retry():
    workflow = (REPO / ".github" / "workflows" / "ci.yml").read_text()
    for command in (
        "python scripts/retry_transient.py -- make demo-shipping",
        "python scripts/retry_transient.py -- make demo-finance",
        "python scripts/retry_transient.py -- make streaming-rt DOMAIN=shipping PRODUCT=gold_port_performance_rt",
        "python scripts/retry_transient.py -- make streaming-rt DOMAIN=finance PRODUCT=gold_document_late_presentation_ops_rt",
        "python scripts/retry_transient.py -- python scripts/run_selected_tests.py unit-contract",
    ):
        assert command in workflow, command
    assert workflow.count('python scripts/retry_transient.py -- python scripts/run_selected_tests.py "$JOB_NAME"') == 2
