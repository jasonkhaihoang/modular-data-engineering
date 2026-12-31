#!/usr/bin/env python3
"""Resolve changed paths to targeted CI jobs and pytest matrices via test-map.json."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DEFAULT_MAP = REPO / "test-map.json"
BEHAVIOR_PREFIX = "tests/behavior/"
PIPELINE_PREFIX = "tests/pipeline/"
UNIT_JOB = "unit-contract"
SERVICE_PROFILE_JOBS = {
    "serving": "behavior-service-serving",
    "streaming": "behavior-service-streaming",
    "silo-streaming": "behavior-service-silo-streaming",
    "airflow-silo": "behavior-service-airflow-silo",
    "semantic": "behavior-service-semantic",
    "governance": "test-governance-service",
}
BEHAVIOR_SERVICE_PROFILES = (
    "serving",
    "streaming",
    "silo-streaming",
    "airflow-silo",
    "semantic",
)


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


def _dynamic_job_name(changed_file: str) -> str:
    path = Path(changed_file)
    if changed_file.startswith(BEHAVIOR_PREFIX):
        relative = path.relative_to("tests/behavior")
        area = relative.parts[0] if len(relative.parts) > 1 else "tests"
        return f"behavior-{area}-{path.stem.replace('_', '-')}"
    if changed_file.startswith(PIPELINE_PREFIX):
        return f"pipeline-{path.stem.replace('_', '-')}"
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
) -> None:
    if spec == "all":
        for job, job_def in jobs.items():
            targets_by_job.setdefault(job, []).extend(job_def["tests"])
        return
    if spec == "dynamic":
        if (
            changed_file.startswith((BEHAVIOR_PREFIX, PIPELINE_PREFIX))
            and (REPO / changed_file).exists()
        ):
            targets_by_job.setdefault(_dynamic_job_name(changed_file), []).append(changed_file)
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


def _expand_test_files(targets: list[str]) -> set[str]:
    files: set[str] = set()
    for target in targets:
        path = REPO / target
        if path.is_file():
            if path.name.startswith("test_") and path.suffix == ".py":
                files.add(target)
        elif path.is_dir():
            for test_file in path.rglob("test_*.py"):
                files.add(str(test_file.relative_to(REPO)))
    return files


def _service_profile(test_file: str, jobs: dict[str, dict]) -> str | None:
    for profile, job_name in SERVICE_PROFILE_JOBS.items():
        files = _expand_test_files(jobs.get(job_name, {}).get("tests", []))
        if test_file in files:
            return profile
    if test_file.startswith("tests/behavior/service/"):
        raise ValueError(
            f"service test file {test_file} is not mapped to a service profile "
            "in test-map.json"
        )
    return None


def _matrix_entry(test_file: str) -> dict:
    return {
        "name": test_file.removeprefix("tests/"),
        "tests": [test_file],
        "services": "none",
        "extra_args": [],
    }


def _service_matrix_entry(profile: str, test_files: list[str]) -> dict:
    return {
        "name": f"behavior-service-{profile}",
        "tests": sorted(test_files),
        "services": profile,
        "extra_args": ["-m", "service"],
    }


def _build_matrices(test_files: set[str], jobs: dict[str, dict]) -> tuple[list[dict], list[dict]]:
    behavior: list[dict] = []
    pipeline: list[dict] = []
    grouped_service: dict[str, list[str]] = {}
    for test_file in sorted(test_files):
        if test_file.startswith(BEHAVIOR_PREFIX):
            profile = _service_profile(test_file, jobs)
            if profile is None:
                behavior.append(_matrix_entry(test_file))
            elif profile in BEHAVIOR_SERVICE_PROFILES:
                grouped_service.setdefault(profile, []).append(test_file)
            # Governance tests are run only by the dedicated governance job.
        elif test_file.startswith(PIPELINE_PREFIX):
            pipeline.append(_matrix_entry(test_file))
    for profile in BEHAVIOR_SERVICE_PROFILES:
        files = grouped_service.get(profile)
        if files:
            behavior.append(_service_matrix_entry(profile, files))
    behavior.sort(key=lambda entry: entry["name"])
    return behavior, pipeline


def _selected_jobs(raw_targets: dict[str, list[str]], jobs: dict[str, dict]) -> list[str]:
    ordered = [job for job in jobs if raw_targets.get(job)]
    ordered += [job for job in raw_targets if job not in jobs]
    return ordered


def resolve_changes(files: list[str], map_data: dict, map_path: Path) -> dict:
    jobs = map_data["jobs"]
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

    selected_jobs = _selected_jobs(raw_targets, jobs)
    targets = {job: _prune_covered(raw_targets[job]) for job in selected_jobs}
    matrix_files: set[str] = set()
    for job in selected_jobs:
        matrix_files |= _expand_test_files(targets[job])
    for changed_file in files:
        normalized = changed_file.replace("\\", "/")
        if (
            normalized.startswith((BEHAVIOR_PREFIX, PIPELINE_PREFIX))
            and Path(normalized).name.startswith("test_")
            and normalized.endswith(".py")
            and (REPO / normalized).exists()
        ):
            matrix_files.add(normalized)
    behavior_matrix, pipeline_matrix = _build_matrices(matrix_files, jobs)
    return {
        "changed_files": files,
        "matched_rules": matched_rules,
        "jobs": selected_jobs,
        "targets": targets,
        "behavior_matrix": behavior_matrix,
        "pipeline_matrix": pipeline_matrix,
    }


def _all_test_files() -> set[str]:
    files: set[str] = set()
    for base in (BEHAVIOR_PREFIX, PIPELINE_PREFIX):
        path = REPO / base.rstrip("/")
        if path.is_dir():
            for test_file in path.rglob("test_*.py"):
                files.add(str(test_file.relative_to(REPO)))
    return files


def resolve_all(map_data: dict) -> dict:
    jobs = map_data["jobs"]
    targets = {job: list(job_def["tests"]) for job, job_def in jobs.items()}
    behavior_matrix, pipeline_matrix = _build_matrices(_all_test_files(), jobs)
    return {
        "changed_files": [],
        "matched_rules": ["all"],
        "jobs": list(jobs),
        "targets": targets,
        "behavior_matrix": behavior_matrix,
        "pipeline_matrix": pipeline_matrix,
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

    map_data = json.loads(Path(args.map).read_text())
    if args.all:
        result = resolve_all(map_data)
    else:
        if args.files is not None:
            files = args.files
        elif args.base:
            files = _git_files(args.base, args.head)
        else:
            parser.error("provide --files, --base, --all")
        result = resolve_changes(files, map_data, Path(args.map))

    if args.github_output:
        print("jobs=" + json.dumps(result["jobs"], separators=(",", ":")))
        print("targets=" + json.dumps(result["targets"], separators=(",", ":")))
        print("behavior_matrix=" + json.dumps(result["behavior_matrix"], separators=(",", ":")))
        print("pipeline_matrix=" + json.dumps(result["pipeline_matrix"], separators=(",", ":")))
        print(f"has_behavior_matrix={'true' if result['behavior_matrix'] else 'false'}")
        print(f"has_pipeline_matrix={'true' if result['pipeline_matrix'] else 'false'}")
        return 0

    if args.format == "text":
        print("jobs:", ", ".join(result["jobs"]) or "(none)")
        print("behavior matrix:", ", ".join(e["name"] for e in result["behavior_matrix"]) or "(none)")
        print("pipeline matrix:", ", ".join(e["name"] for e in result["pipeline_matrix"]) or "(none)")
        return 0
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
