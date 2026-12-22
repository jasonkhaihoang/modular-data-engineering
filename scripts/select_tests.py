#!/usr/bin/env python3
"""Resolve changed paths to targeted CI jobs and pytest targets via test-map.json."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DEFAULT_MAP = REPO / "test-map.json"


def _glob_regex(pattern: str) -> re.Pattern[str]:
    out = ["^"]
    i = 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pattern[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def _matches(path: str, pattern: str) -> bool:
    return _glob_regex(pattern).match(path) is not None


def _dedupe(items: list[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            result.append(item)
    return result


def _add_targets(
    targets_by_job: dict[str, list[str]],
    jobs: dict[str, dict],
    spec: object,
    changed_file: str,
    map_path: Path,
) -> None:
    if spec == "all":
        for job, job_def in jobs.items():
            targets_by_job.setdefault(job, []).extend(job_def["tests"])
        return
    if not isinstance(spec, dict):
        raise ValueError(f"invalid targets in {map_path}: {spec!r}")
    for job, job_spec in spec.items():
        if job not in jobs:
            raise ValueError(f"unknown job {job!r} in {map_path}")
        if job_spec == "default":
            targets_by_job.setdefault(job, []).extend(jobs[job]["tests"])
            continue
        if not isinstance(job_spec, list):
            raise ValueError(f"invalid targets for job {job!r} in {map_path}: {job_spec!r}")
        for target in job_spec:
            if target == "$file":
                path = Path(changed_file)
                if (
                    changed_file.startswith("tests/")
                    and path.name.startswith("test_")
                    and path.suffix == ".py"
                    and (REPO / changed_file).exists()
                ):
                    targets_by_job.setdefault(job, []).append(changed_file)
                else:
                    targets_by_job.setdefault(job, []).extend(jobs[job]["tests"])
            else:
                targets_by_job.setdefault(job, []).append(target)


def _prune_covered(targets: list[str]) -> list[str]:
    deduped = _dedupe(targets)
    directories = [target for target in deduped if (REPO / target).is_dir()]
    return [
        target
        for target in deduped
        if not any(
            target != directory and target.startswith(directory.rstrip("/") + "/")
            for directory in directories
        )
    ]


def resolve_changes(files: list[str], map_data: dict, map_path: Path) -> dict:
    jobs = map_data["jobs"]
    job_order = list(jobs)
    raw_targets: dict[str, list[str]] = {}
    matched_rules: list[str] = []

    for changed_file in files:
        normalized = changed_file.replace("\\", "/")
        rule = next(
            (
                r
                for r in map_data["rules"]
                if any(_matches(normalized, pattern) for pattern in r["match"])
            ),
            None,
        )
        if rule is None:
            rule = {"id": "fallback", **map_data["fallback"]}
        if rule["id"] not in matched_rules:
            matched_rules.append(rule["id"])
        _add_targets(raw_targets, jobs, rule["targets"], normalized, map_path)

    selected_jobs = [job for job in job_order if raw_targets.get(job)]
    return {
        "changed_files": files,
        "matched_rules": matched_rules,
        "jobs": selected_jobs,
        "targets": {job: _prune_covered(raw_targets[job]) for job in selected_jobs},
    }


def resolve_all(map_data: dict) -> dict:
    jobs = map_data["jobs"]
    return {
        "changed_files": [],
        "matched_rules": ["all"],
        "jobs": list(jobs),
        "targets": {job: list(job_def["tests"]) for job, job_def in jobs.items()},
    }


def _git_files(base: str, head: str) -> list[str]:
    result = subprocess.run(
        ["git", "-C", str(REPO), "diff", "--name-only", f"{base}...{head}"],
        check=True,
        capture_output=True,
        text=True,
    )
    return [line for line in result.stdout.splitlines() if line.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", nargs="*", help="Explicit changed file paths")
    parser.add_argument("--base", help="Base git ref for diff")
    parser.add_argument("--head", default="HEAD", help="Head git ref for diff")
    parser.add_argument("--all", action="store_true", help="Select every job and default test set")
    parser.add_argument("--map", default=str(DEFAULT_MAP), help="Path to test-map.json")
    parser.add_argument("--format", choices=("json", "text"), default="json")
    parser.add_argument("--github-output", action="store_true", help="Write GitHub Actions outputs")
    args = parser.parse_args(argv)

    map_path = Path(args.map)
    map_data = json.loads(map_path.read_text())
    if args.all:
        result = resolve_all(map_data)
    else:
        if args.files is not None:
            files = args.files
        elif args.base:
            files = _git_files(args.base, args.head)
        else:
            parser.error("provide --files, --base, --all")
        result = resolve_changes(files, map_data, map_path)

    if args.github_output:
        jobs_json = json.dumps(result["jobs"], separators=(",", ":"))
        targets_json = json.dumps(result["targets"], separators=(",", ":"))
        print(f"jobs={jobs_json}")
        print(f"targets={targets_json}")
        return 0

    if args.format == "text":
        print("jobs:", ", ".join(result["jobs"]) or "(none)")
        for job in result["jobs"]:
            print(f"  {job}: {' '.join(result['targets'][job])}")
        return 0
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
