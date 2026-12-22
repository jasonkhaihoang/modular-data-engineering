from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "select_tests.py"
MAP = json.loads((REPO / "test-map.json").read_text())


def _select(*files: str, extra: list[str] | None = None) -> dict:
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--files", *files, *(extra or [])],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout)


def test_map_jobs_and_targets_exist():
    jobs = MAP["jobs"]
    assert "behavior-pipeline-e2e" in jobs
    assert "pipeline" not in jobs
    for job, definition in jobs.items():
        assert definition["tests"], job
        for target in definition["tests"]:
            assert (REPO / target).exists(), f"{job}: {target}"
    seen_ids: set[str] = set()
    for rule in MAP["rules"]:
        assert rule["id"] not in seen_ids, rule["id"]
        seen_ids.add(rule["id"])
        assert rule["match"], rule["id"]
        targets = rule["targets"]
        if targets == "all":
            continue
        assert isinstance(targets, dict), rule["id"]
        for job, spec in targets.items():
            assert job in jobs, f"{rule['id']}: {job}"
            if spec in ("default",):
                continue
            assert isinstance(spec, list), f"{rule['id']}: {job}"
            for target in spec:
                assert target == "$file" or (REPO / target).exists(), (
                    f"{rule['id']}: {target}"
                )


def test_plans_and_roadmap_require_no_tests():
    result = _select(
        "docs/plans/2026-12-21-test-suite-layout-and-boundary-plan.md",
        "docs/roadmap/roadmap.md",
    )
    assert result["jobs"] == []
    assert result["targets"] == {}
    assert result["matched_rules"] == ["no-test-docs"]


def test_functional_docs_run_docs_guardrails_only():
    result = _select("docs/functional/platform/serving.md")
    assert result["jobs"] == ["unit-contract"]
    assert result["targets"] == {
        "unit-contract": [
            "tests/unit/test_traceability.py",
            "tests/unit/test_docs_references.py",
        ]
    }


def test_shipping_generate_selects_targeted_jobs_and_tests():
    result = _select("src/shipping/generate/generator.py")
    assert result["jobs"] == [
        "unit-contract",
        "behavior-shell-streaming",
        "behavior-pipeline-e2e",
    ]
    assert "tests/unit/test_generate.py" in result["targets"]["unit-contract"]
    assert (
        "tests/behavior/shell/test_generate.py"
        in result["targets"]["behavior-shell-streaming"]
    )
    assert result["targets"]["behavior-pipeline-e2e"] == [
        "tests/pipeline/test_shipping_pipeline.py"
    ]


def test_changed_test_file_targets_itself():
    result = _select("tests/behavior/service/test_uc.py")
    assert result["jobs"] == ["behavior-service-serving"]
    assert result["targets"] == {
        "behavior-service-serving": ["tests/behavior/service/test_uc.py"]
    }

    result = _select("tests/pipeline/test_shipping_pipeline.py")
    assert result["jobs"] == ["behavior-pipeline-e2e"]
    assert result["targets"] == {
        "behavior-pipeline-e2e": ["tests/pipeline/test_shipping_pipeline.py"]
    }


def test_unknown_path_falls_back_to_all_jobs():
    result = _select("unmapped/new-file.txt")
    assert result["matched_rules"] == ["fallback"]
    assert result["jobs"] == list(MAP["jobs"])
    assert result["targets"] == {
        job: definition["tests"] for job, definition in MAP["jobs"].items()
    }


def test_github_output_is_compact_json_lines():
    result = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--files",
            "docs/plans/example.md",
            "--github-output",
        ],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    values = dict(line.split("=", 1) for line in result.stdout.splitlines())
    assert json.loads(values["jobs"]) == []
    assert json.loads(values["targets"]) == {}
