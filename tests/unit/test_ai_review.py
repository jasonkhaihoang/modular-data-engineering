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


def _module():
    spec = importlib.util.spec_from_file_location("ai_review", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _render(raw: str) -> str:
    return _module().render_review(raw)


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
    criterion = {"id": "#7 AC-1", "status": status, "note": "See | the diff"}
    comment = _render(_review(criteria=[criterion]))
    assert _verdicts(comment) == [verdict]
    assert f"| #7 AC-1 | {status} | See \\| the diff |" in comment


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
        _review(criteria=[{"id": "AC-1", "status": "probably", "note": ""}]),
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


def _workflow(name: str) -> dict:
    return yaml.safe_load((WORKFLOWS / name).read_text())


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


def test_automatic_review_diffs_the_merge_commit_against_its_own_base():
    # The event's base SHA can be older than the base that GitHub merged into, which
    # would put other people's merged changes in the review.
    prompt = _claude_step(_workflow("ai-review.yml")["jobs"]["review"])["with"]["prompt"]
    assert "git diff HEAD^1 HEAD" in prompt
    assert "base.sha" not in prompt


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
    statuses = schema["properties"]["criteria"]["items"]["properties"]["status"]["enum"]
    assert statuses == list(module.CRITERION_STATUSES) == ["met", "not met", "not verifiable"]


def test_requested_reviews_follow_the_same_guide_and_verdicts():
    action = _claude_step(_workflow("claude.yml")["jobs"]["claude"])
    # A fork's branch could carry a changed guide, so it is read from main.
    assert "git show origin/main:.github/ai-review.md" in action["with"]["claude_args"]
    assert "Bash(gh issue view:*)" in action["with"]["claude_args"]
    assert ".github/ai-review.md" in (WORKFLOWS / "ai-review.yml").read_text()
    for verdict in VERDICTS:
        assert verdict in GUIDE.read_text()
