#!/usr/bin/env python3
"""Run the selected pytest targets for one CI job from TEST_TARGETS JSON."""

from __future__ import annotations

import json
import os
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
    if job not in map_data["jobs"]:
        print(f"unknown job: {job}", file=sys.stderr)
        return 2
    targets = json.loads(os.environ.get("TEST_TARGETS", "{}"))
    tests = targets.get(job, [])
    if not tests:
        print(f"No tests selected for {job}")
        return 0
    command = [
        sys.executable,
        "-m",
        "pytest",
        *tests,
        *map_data["jobs"][job].get("extra_args", []),
        "-q",
    ]
    print("Running:", " ".join(command), flush=True)
    return subprocess.call(command, cwd=REPO)


if __name__ == "__main__":
    sys.exit(main())
