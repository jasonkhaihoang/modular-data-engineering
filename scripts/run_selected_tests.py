#!/usr/bin/env python3
"""Run the selected pytest targets for one CI job from TEST_TARGETS JSON.

Saves the outcome of each test in `test-results/`, or in TEST_RESULTS_DIR.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
MAP_PATH = REPO / "test-map.json"


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print("usage: run_selected_tests.py <job>", file=sys.stderr)
        return 2
    job = args[0]
    map_data = json.loads(MAP_PATH.read_text())
    job_def = map_data["jobs"].get(job, {})
    raw_targets = json.loads(os.environ.get("TEST_TARGETS", "{}"))
    tests = raw_targets.get(job, []) if isinstance(raw_targets, dict) else raw_targets
    if not tests:
        print(f"No tests selected for {job}")
        return 0
    raw_extra = os.environ.get("EXTRA_ARGS")
    extra_args = json.loads(raw_extra) if raw_extra else job_def.get("extra_args", [])
    command = [
        sys.executable,
        "-m",
        "pytest",
        *tests,
        *extra_args,
        "-q",
        "-p",
        "pytest_ci_results",
    ]
    print("Running:", " ".join(command), flush=True)
    plugins = os.pathsep.join(filter(None, [str(REPO / "scripts"), os.environ.get("PYTHONPATH")]))
    folder = Path(os.environ.get("TEST_RESULTS_DIR") or REPO / "test-results")
    folder.mkdir(parents=True, exist_ok=True)
    results = folder / (re.sub(r"\W+", "_", job) + ".json")
    results.unlink(missing_ok=True)  # from an earlier attempt
    environment = {"PYTHONPATH": plugins, "CI_TEST_RESULTS": str(results)}
    return subprocess.call(command, cwd=REPO, env=os.environ | environment)


if __name__ == "__main__":
    sys.exit(main())
