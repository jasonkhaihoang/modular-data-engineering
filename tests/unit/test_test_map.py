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
    assert "behavior-pipeline-e2e-shipping" in jobs
    assert "behavior-pipeline-e2e-finance" in jobs
    assert "behavior-pipeline-e2e-streaming" in jobs
    assert "pipeline" not in jobs
    assert "behavior-shell-streaming" not in jobs
    assert "behavior-dbt" not in jobs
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
        if targets in ("all", "dynamic"):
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
    result = _select("docs/functional/platform/serving/README.md")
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
        "behavior-shell",
        "behavior-pipeline-e2e-shipping",
    ]
    assert "tests/unit/test_generate.py" in result["targets"]["unit-contract"]
    assert result["targets"]["behavior-shell"] == [
        "tests/behavior/shell/test_generate.py"
    ]
    assert result["targets"]["behavior-pipeline-e2e-shipping"] == [
        "tests/pipeline/test_shipping_pipeline.py",
        "tests/behavior/shell/test_verify.py",
    ]


def test_changed_test_file_targets_itself():
    result = _select("tests/behavior/service/test_uc.py")
    assert result["jobs"] == ["behavior-service-serving"]
    assert result["targets"] == {
        "behavior-service-serving": ["tests/behavior/service/test_uc.py"]
    }

    result = _select("tests/pipeline/test_shipping_pipeline.py")
    assert result["jobs"] == ["behavior-pipeline-e2e-shipping"]
    assert result["targets"] == {
        "behavior-pipeline-e2e-shipping": ["tests/pipeline/test_shipping_pipeline.py"]
    }
    assert result["pipeline_matrix"] == [
        {
            "name": "pipeline/test_shipping_pipeline.py",
            "tests": ["tests/pipeline/test_shipping_pipeline.py"],
            "services": "none",
            "extra_args": [],
        }
    ]


def test_dynamic_behavior_test_file_gets_matrix_entry():
    new_file = REPO / "tests/behavior/dbt/test_dynamic_probe.py"
    new_file.write_text("def test_probe():\n    assert True\n")
    try:
        result = _select("tests/behavior/dbt/test_dynamic_probe.py")
    finally:
        new_file.unlink(missing_ok=True)
    entry = {
        "name": "behavior/dbt/test_dynamic_probe.py",
        "tests": ["tests/behavior/dbt/test_dynamic_probe.py"],
        "services": "none",
        "extra_args": [],
    }
    assert result["jobs"] == ["behavior-dbt-test-dynamic-probe"]
    assert result["targets"] == {
        "behavior-dbt-test-dynamic-probe": ["tests/behavior/dbt/test_dynamic_probe.py"]
    }
    assert result["behavior_matrix"] == [entry]
    assert result["pipeline_matrix"] == []


def test_dynamic_pipeline_test_file_gets_matrix_entry():
    new_file = REPO / "tests/pipeline/test_dynamic_probe.py"
    new_file.write_text("def test_probe():\n    assert True\n")
    try:
        result = _select("tests/pipeline/test_dynamic_probe.py")
    finally:
        new_file.unlink(missing_ok=True)
    entry = {
        "name": "pipeline/test_dynamic_probe.py",
        "tests": ["tests/pipeline/test_dynamic_probe.py"],
        "services": "none",
        "extra_args": [],
    }
    assert result["pipeline_matrix"] == [entry]
    assert result["behavior_matrix"] == []


def test_matrices_split_behavior_and_pipeline_files():
    result = _select("src/shipping/generate/generator.py")
    assert [entry["name"] for entry in result["behavior_matrix"]] == [
        "behavior/shell/test_generate.py",
        "behavior/shell/test_verify.py",
    ]
    assert [entry["name"] for entry in result["pipeline_matrix"]] == [
        "pipeline/test_shipping_pipeline.py"
    ]


def test_service_test_files_get_service_matrix_metadata():
    result = _select("tests/behavior/service/test_uc.py")
    assert result["behavior_matrix"] == [
        {
            "name": "behavior/service/test_uc.py",
            "tests": ["tests/behavior/service/test_uc.py"],
            "services": "serving",
            "extra_args": ["-m", "service"],
        }
    ]
    result = _select("tests/behavior/service/test_kafka_cdc.py")
    assert result["behavior_matrix"] == [
        {
            "name": "behavior/service/test_kafka_cdc.py",
            "tests": ["tests/behavior/service/test_kafka_cdc.py"],
            "services": "streaming",
            "extra_args": ["-m", "service"],
        }
    ]


def test_semantic_service_test_files_get_semantic_matrix_metadata():
    test_file = "tests/behavior/service/test_cube_semantic.py"
    result = _select(test_file)
    assert "behavior-service-semantic" in result["jobs"]
    assert result["targets"]["behavior-service-semantic"] == [test_file]
    assert result["behavior_matrix"] == [
        {
            "name": "behavior/service/test_cube_semantic.py",
            "tests": [test_file],
            "services": "semantic",
            "extra_args": ["-m", "service"],
        }
    ]


def test_split_behavior_test_files_select_their_own_jobs():
    result = _select("tests/behavior/shell/test_verify.py")
    assert result["jobs"] == ["behavior-pipeline-e2e-shipping"]

    result = _select("tests/behavior/dbt/test_shipping_gold.py")
    assert result["jobs"] == ["behavior-dbt-shipping-gold"]
    assert result["targets"] == {
        "behavior-dbt-shipping-gold": ["tests/behavior/dbt/test_shipping_gold.py"]
    }


def test_deleted_test_path_falls_back_to_job_defaults():
    result = _select("tests/pipeline/test_fake_world.py")
    assert result["jobs"] == [
        "behavior-pipeline-e2e-shipping",
        "behavior-pipeline-e2e-finance",
        "behavior-pipeline-e2e-streaming",
    ]
    for entry in result["behavior_matrix"] + result["pipeline_matrix"]:
        assert all((REPO / target).exists() for target in entry["tests"])
    assert [entry["name"] for entry in result["pipeline_matrix"]] == [
        "pipeline/test_finance_pipeline.py",
        "pipeline/test_shipping_pipeline.py",
        "pipeline/test_streaming_pipeline.py",
    ]


def test_targets_covered_by_directory_are_pruned():
    result = _select(
        "tests/unit/__init__.py",
        "tests/unit/test_test_map.py",
    )
    assert result["targets"] == {"unit-contract": ["tests/unit", "tests/contract"]}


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
    assert json.loads(values["behavior_matrix"]) == []
    assert json.loads(values["pipeline_matrix"]) == []
    assert values["has_behavior_matrix"] == "false"
    assert values["has_pipeline_matrix"] == "false"
