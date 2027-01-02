"""AI review: verdict and comment rendering, plus the workflow's safety settings."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "ai_review.py"
WORKFLOWS = REPO / ".github" / "workflows"
GUIDE = REPO / ".github" / "ai-review.md"
VERDICTS = ("Ready to merge", "Changes recommended", "Could not review")

FINDING = {
    "location": "src/a.py:10",
    "title": "Null rows are lost",
    "reason": "The filter drops nulls.",
    "suggestion": "Coalesce the condition to true.",
}

CRITERION = {"id": "#7 AC-1", "status": "met", "evidence": "code", "tests": [], "note": ""}
OUTCOMES = {
    "tests/a.py::test_ok": "passed",
    "tests/a.py::test_bad": "failed",
    "tests/a.py::test_later": "skipped",
    "tests/a.py::test_all[1]": "passed",
    "tests/a.py::test_all[2]": "passed",
    "tests/a.py::test_some[1]": "passed",
    "tests/a.py::test_some[2]": "failed",
}


def _module():
    spec = importlib.util.spec_from_file_location("ai_review", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _render(raw: str, **context) -> str:
    return _module().render_review(raw, **context)


def _review(**overrides: object) -> str:
    review = {
        "completed": True,
        "incomplete_reason": "",
        "summary": "Adds a rule.",
        "problems": [],
        "improvements": [],
        "linked_issues": [],
        "criteria": [],
    }
    return json.dumps(review | overrides)


def _verdicts(comment: str) -> list[str]:
    return [v for v in VERDICTS if f"AI review: {v}" in comment]


def test_clean_review_is_ready_to_merge_and_says_there_is_nothing_to_fix():
    comment = _render(_review())
    assert _verdicts(comment) == ["Ready to merge"]
    assert "No problems found." in comment
    assert "No improvements suggested." in comment


def test_improvements_alone_do_not_change_the_verdict():
    comment = _render(_review(improvements=[FINDING]))
    assert _verdicts(comment) == ["Ready to merge"]
    assert comment.index("Suggested improvements") < comment.index("Null rows are lost")


def test_problem_recommends_changes_with_location_reason_and_suggestion():
    comment = _render(_review(problems=[FINDING]))
    assert _verdicts(comment) == ["Changes recommended"]
    assert comment.index("Null rows are lost") < comment.index("Suggested improvements")
    for text in ("src/a.py:10", "The filter drops nulls.", "Coalesce the condition to true."):
        assert text in comment


@pytest.mark.parametrize(
    ("status", "verdict"),
    [
        ("met", "Ready to merge"),
        ("not verifiable", "Ready to merge"),
        ("not met", "Changes recommended"),
    ],
)
def test_linked_issue_criteria_are_listed_and_an_unmet_one_recommends_changes(status, verdict):
    criterion = CRITERION | {"status": status, "note": "See | the diff"}
    comment = _render(_review(criteria=[criterion]))
    assert _verdicts(comment) == [verdict]
    assert f"| #7 AC-1 | {status} | See \\| the diff |" in comment


@pytest.mark.parametrize(
    ("claimed", "evidence", "tests", "status"),
    [
        ("met", "test", ["test_ok"], "met"),
        ("met", "test", ["test_all"], "met"),
        ("met", "test", ["test_all[2]"], "met"),
        ("met", "test", ["test_some"], "not met"),
        ("met", "test", ["test_ok", "test_bad"], "not met"),
        ("met", "test", ["test_ok", "test_later"], "not verifiable"),
        ("met", "test", ["test_invented"], "not verifiable"),
        ("met", "test", ["test_o"], "not verifiable"),
        ("met", "test", [], "not verifiable"),
        ("met", "code", [], "met"),
        ("met", "code", ["test_bad"], "not met"),
        ("met", "manual", ["test_ok"], "not verifiable"),
        ("not met", "manual", [], "not verifiable"),
        ("not met", "test", ["test_ok"], "not met"),
        ("not verifiable", "test", ["test_ok"], "not verifiable"),
        ("not verifiable", "test", ["test_bad"], "not met"),
    ],
)
def test_criterion_status_is_corrected_from_the_ci_results(claimed, evidence, tests, status):
    names = [f"tests/a.py::{name}" for name in tests]
    criterion = CRITERION | {"status": claimed, "evidence": evidence, "tests": names}
    comment = _render(_review(criteria=[criterion]), outcomes=OUTCOMES)
    assert f"| #7 AC-1 | {status} |" in comment
    assert ("Corrected from" in comment) is (claimed != status)
    assert _verdicts(comment) == [
        "Changes recommended" if status == "not met" else "Ready to merge"
    ]


def test_comment_lists_the_tests_behind_a_criterion():
    criterion = CRITERION | {"evidence": "test", "tests": ["tests/a.py::test_ok"], "note": "Covered."}
    comment = _render(_review(criteria=[criterion]), outcomes=OUTCOMES)
    assert "| met | Covered. Tests: `tests/a.py::test_ok`. |" in comment


def test_correction_names_the_test_and_its_outcome():
    names = ["tests/a.py::test_later", "tests/a.py::test_invented"]
    criterion = CRITERION | {"evidence": "test", "tests": names}
    comment = _render(_review(criteria=[criterion]), outcomes=OUTCOMES)
    assert 'Corrected from "met"' in comment
    assert "tests/a.py::test_later: skipped" in comment
    assert "tests/a.py::test_invented: not in the CI results" in comment


def test_incomplete_review_reports_its_reason_even_with_findings():
    comment = _render(
        _review(completed=False, incomplete_reason="The diff was too large.", problems=[FINDING])
    )
    assert _verdicts(comment) == ["Could not review"]
    assert "The diff was too large." in comment
    assert "Null rows are lost" in comment


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "not json",
        "[]",
        "{}",
        _review(problems=[{"title": "no location"}]),
        _review(problems=[FINDING | {"suggestion": " "}]),
        _review(criteria=[CRITERION | {"status": "probably"}]),
        _review(criteria=[CRITERION | {"evidence": "a feeling"}]),
    ],
)
def test_missing_or_malformed_output_could_not_review(raw):
    assert _verdicts(_render(raw)) == ["Could not review"]


def test_comment_cannot_notify_people_and_fits_the_github_limit():
    comment = _render(_review(summary="@someone " + "x" * 90_000))
    assert "@someone" not in comment
    assert len(comment) <= 65_000
    assert "This review was cut" in comment


def test_linked_issue_without_criteria_is_stated_not_hidden():
    comment = _render(_review(linked_issues=[7]))
    assert "No acceptance criteria reported for #7." in comment


def test_command_renders_the_review_from_the_environment():
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        env=os.environ | {"REVIEW_JSON": _review()},
        capture_output=True,
        text=True,
        check=True,
    )
    assert _verdicts(result.stdout) == ["Ready to merge"]


def test_command_reports_why_claude_failed_when_there_is_no_review():
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        env=os.environ | {"REVIEW_JSON": "", "REVIEW_ERROR": "Usage limit reached"},
        capture_output=True,
        text=True,
        check=True,
    )
    assert _verdicts(result.stdout) == ["Could not review"]
    assert "Usage limit reached" in result.stdout


@pytest.mark.parametrize(
    ("content", "status"),
    [(json.dumps(OUTCOMES), "met"), ("not json", "not verifiable"), (None, "not verifiable")],
)
def test_command_checks_named_tests_against_the_results_file(tmp_path, content, status):
    file = tmp_path / "tests.json"
    if content is not None:
        file.write_text(content)
    criterion = CRITERION | {"evidence": "test", "tests": ["tests/a.py::test_ok"]}
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        env=os.environ | {"REVIEW_JSON": _review(criteria=[criterion]), "CI_TESTS": str(file)},
        capture_output=True,
        text=True,
        check=True,
    )
    assert f"| #7 AC-1 | {status} |" in result.stdout


def _workflow(name: str) -> dict:
    return yaml.safe_load((WORKFLOWS / name).read_text())


def test_comment_names_the_reviewed_commit_and_how_ci_ended():
    comment = _render(_review(), commit="abc1234def5678", ci_state="passed")
    assert _verdicts(comment) == ["Ready to merge"]
    assert "Reviewed commit abc1234. CI: passed." in comment


def test_failed_ci_recommends_changes_even_if_the_review_lists_no_problem():
    comment = _render(_review(), commit="abc1234def5678", ci_state="failed")
    assert _verdicts(comment) == ["Changes recommended"]
    assert "CI failed for this commit." in comment


def test_both_review_paths_give_claude_the_ci_results():
    review = _workflow("ai-review.yml")["jobs"]["review"]
    mention = _workflow("claude.yml")["jobs"]["claude"]
    for job, waits in ((review, True), (mention, False)):
        steps = job["steps"]
        collect = next(s for s in steps if "scripts/ci_results.py" in s.get("run", ""))
        assert steps.index(collect) < steps.index(_claude_step(job))
        assert collect["continue-on-error"] is True
        assert ("--wait-minutes" in collect["run"]) is waits
        assert job["permissions"]["actions"] == "read"
        assert "--add-dir ${{ runner.temp }}/ai-review" in _claude_step(job)["with"]["claude_args"]
    wait = int(re.search(r"--wait-minutes (\d+)", str(review["steps"])).group(1))
    assert wait + _claude_step(review)["timeout-minutes"] < review["timeout-minutes"]


def _claude_step(job: dict) -> dict:
    return next(s for s in job["steps"] if "claude-code-action" in s.get("uses", ""))


def test_workflow_runs_for_ready_same_repo_prs_only():
    workflow = _workflow("ai-review.yml")
    # YAML 1.1 reads the bare key `on` as True.
    assert workflow[True] == {"pull_request": {"types": ["opened", "ready_for_review"]}}
    condition = workflow["jobs"]["review"]["if"]
    assert "!github.event.pull_request.draft" in condition
    assert "github.event.pull_request.head.repo.full_name == github.repository" in condition


def test_claude_job_is_read_only_and_only_the_comment_job_can_write_to_the_pr():
    workflow = _workflow("ai-review.yml")
    review, comment = workflow["jobs"]["review"], workflow["jobs"]["comment"]
    assert set(review["permissions"].values()) == {"read"}
    assert comment["permissions"] == {"contents": "read", "pull-requests": "write"}
    assert review["timeout-minutes"] and comment["timeout-minutes"]
    action = _claude_step(review)
    # Without an explicit token the action uses the Claude App token, which can push.
    assert action["with"]["github_token"] == "${{ github.token }}"
    # The action's default mode may approve tools that are not on the allowed list.
    assert "--permission-mode default" in action["with"]["claude_args"]
    assert '--disallowedTools "Edit,Write,NotebookEdit"' in action["with"]["claude_args"]
    assert not any("claude-code-action" in s.get("uses", "") for s in comment["steps"])


def test_branches_older_than_the_workflow_still_get_its_guide_and_script():
    # The default ref is the PR merged into its base; the head alone may lack both files.
    for job in _workflow("ai-review.yml")["jobs"].values():
        checkout = next(s for s in job["steps"] if "checkout" in s.get("uses", ""))
        assert "ref" not in checkout["with"]


def test_claude_times_out_before_the_job_so_the_reason_can_be_reported():
    review = _workflow("ai-review.yml")["jobs"]["review"]
    assert _claude_step(review)["timeout-minutes"] < review["timeout-minutes"]


def test_output_schema_matches_what_the_renderer_accepts():
    review = _workflow("ai-review.yml")["jobs"]["review"]
    action = _claude_step(review)
    match = re.search(r"--json-schema '(.+?)'", action["with"]["claude_args"], re.S)
    assert match is not None
    schema = json.loads(match.group(1))
    assert set(schema["required"]) == set(json.loads(_review()))
    module = _module()
    for field in ("problems", "improvements"):
        assert schema["properties"][field]["items"]["required"] == list(module.FINDING_FIELDS)
    criterion = schema["properties"]["criteria"]["items"]
    assert set(criterion["required"]) == set(CRITERION)
    assert criterion["properties"]["evidence"]["enum"] == list(module.EVIDENCE)
    statuses = criterion["properties"]["status"]["enum"]
    assert statuses == list(module.CRITERION_STATUSES) == ["met", "not met", "not verifiable"]


def test_requested_reviews_follow_the_same_guide_and_verdicts():
    job = _workflow("claude.yml")["jobs"]["claude"]
    # Copied before the action switches to the PR branch, which may lack the guide.
    copy = next(i for i, step in enumerate(job["steps"]) if "ai-review.md" in step.get("run", ""))
    assert copy < job["steps"].index(_claude_step(job))
    checkout = next(s for s in job["steps"] if "checkout" in s.get("uses", ""))
    assert checkout["with"]["fetch-depth"] == 0  # a shallow clone cannot diff against the base
    args = _claude_step(job)["with"]["claude_args"]
    assert "--append-system-prompt-file ${{ runner.temp }}/ai-review.md" in args
    assert ".github/ai-review.md" in (WORKFLOWS / "ai-review.yml").read_text()
    for verdict in VERDICTS:
        assert verdict in GUIDE.read_text()
