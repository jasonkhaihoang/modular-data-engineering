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


MATRIX_EXEMPT_JOBS = {"unit-contract", "behavior-service-serving", "behavior-service-streaming"}


def _dynamic_job_name(changed_file: str) -> str:
    path = Path(changed_file)
    if changed_file.startswith("tests/behavior/"):
        relative = path.relative_to("tests/behavior")
        area = relative.parts[0] if len(relative.parts) > 1 else "tests"
        return f"behavior-{area}-{path.stem.replace('_', '-')}"
    if changed_file.startswith("tests/pipeline/"):
        return f"behavior-pipeline-e2e-{path.stem.replace('_', '-')}"
    return f"behavior-{path.stem.replace('_', '-')}"


def _suite_fallback_jobs(changed_file: str, jobs: dict[str, dict]) -> dict[str, str]:
    parent = str(Path(changed_file).parent)
    selected: dict[str, str] = {}
    for job, job_def in jobs.items():
        for target in job_def["tests"]:
            if (
                target == parent
                or target.startswith(parent + "/")
                or changed_file.startswith(target.rstrip("/") + "/")
            ):
                selected[job] = "default"
                break
    return selected


def _add_targets(
    targets_by_job: dict[str, list[str]],
    jobs: dict[str, dict],
    spec: object,
    changed_file: str,
    map_path: Path,
    dynamic_jobs: set[str],
) -> None:
    if spec == "all":
        for job, job_def in jobs.items():
            targets_by_job.setdefault(job, []).extend(job_def["tests"])
        return
    if spec == "dynamic":
        if (
            changed_file.startswith(("tests/behavior/", "tests/pipeline/"))
            and (REPO / changed_file).exists()
        ):
            job = _dynamic_job_name(changed_file)
            dynamic_jobs.add(job)
            targets_by_job.setdefault(job, []).append(changed_file)
        else:
            for job in _suite_fallback_jobs(changed_file, jobs):
                targets_by_job.setdefault(job, []).extend(jobs[job]["tests"])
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
    dynamic_jobs: set[str] = set()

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
        _add_targets(raw_targets, jobs, rule["targets"], normalized, map_path, dynamic_jobs)

    selected_jobs = [job for job in job_order if raw_targets.get(job)]
    selected_jobs += [job for job in raw_targets if job not in jobs]
    targets = {job: _prune_covered(raw_targets[job]) for job in selected_jobs}
    matrix = [
        {"name": job, "tests": targets[job]}
        for job in selected_jobs
        if job not in MATRIX_EXEMPT_JOBS
    ]
    return {
        "changed_files": files,
        "matched_rules": matched_rules,
        "jobs": selected_jobs,
        "targets": targets,
        "matrix": matrix,
    }


def _discover_dynamic_jobs(jobs: dict[str, dict]) -> dict[str, list[str]]:
    covered: set[str] = set()
    for job_def in jobs.values():
        for target in job_def["tests"]:
            path = REPO / target
            if path.is_file():
                covered.add(target)
            elif path.is_dir():
                for test_file in path.rglob("test_*.py"):
                    covered.add(str(test_file.relative_to(REPO)))
    discovered: dict[str, list[str]] = {}
    for base in ("tests/behavior", "tests/pipeline"):
        base_path = REPO / base
        if not base_path.is_dir():
            continue
        for test_file in sorted(base_path.rglob("test_*.py")):
            relative = str(test_file.relative_to(REPO))
            if relative.startswith("tests/behavior/service/"):
                continue
            if relative not in covered:
                discovered[_dynamic_job_name(relative)] = [relative]
    return discovered


def resolve_all(map_data: dict) -> dict:
    jobs = map_data["jobs"]
    targets = {job: list(job_def["tests"]) for job, job_def in jobs.items()}
    targets.update(_discover_dynamic_jobs(jobs))
    matrix = [
        {"name": job, "tests": targets[job]}
        for job in list(jobs) + [job for job in targets if job not in jobs]
        if job not in MATRIX_EXEMPT_JOBS
    ]
    return {
        "changed_files": [],
        "matched_rules": ["all"],
        "jobs": list(targets),
        "targets": targets,
        "matrix": matrix,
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
        matrix_json = json.dumps(result.get("matrix", []), separators=(",", ":"))
        print(f"jobs={jobs_json}")
        print(f"targets={targets_json}")
        print(f"matrix={matrix_json}")
        print(f"has_matrix={'true' if result.get('matrix') else 'false'}")
        return 0

    if args.format == "text":
        print("jobs:", ", ".join(result["jobs"]) or "(none)")
        for job in result["jobs"]:
            print(f"  {job}: {' '.join(result['targets'][job])}")
        print("matrix:", ", ".join(entry["name"] for entry in result.get("matrix", [])) or "(none)")
        return 0
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
