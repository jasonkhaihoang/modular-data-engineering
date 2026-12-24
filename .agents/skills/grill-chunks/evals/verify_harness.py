#!/usr/bin/env python3
"""Prove the grill-chunks eval harness can fail when the skill regresses.

Steps:
  1. Static artifact checks: metadata file, `.commandcode/skills` symlink, and no
     answer-key material in the live generation template or test vars.
  2. Run the deterministic promptfoo contract suite (`contract.yaml`) against the
     real `../SKILL.md` — every test must pass.
  3. Mutate the skill (drop the pause, drop carry-forward, drop terms, duplicate
     grilling instead of delegating, drop chunk bounds, break frontmatter, drop
     the session-complete ending) and run the same suite on each mutant — each
     mutant must fail the contract test that defends the removed behaviour.

No LLM credentials are needed. promptfoo is resolved from PATH, `npx`, or set
`PROMPTFOO_BIN=/path/to/promptfoo` (or a command with arguments).
"""
from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Callable

EVALS_DIR = Path(__file__).resolve().parent
SKILL_DIR = EVALS_DIR.parent
SKILL_MD = SKILL_DIR / "SKILL.md"
REPO_ROOT = Path(__file__).resolve().parents[4]

CONTRACT = EVALS_DIR / "contract.yaml"
PROMPT_TXT = EVALS_DIR / "prompt.txt"
LIVE_CONFIG = EVALS_DIR / "promptfooconfig.yaml"
TRIGGER_EVAL = EVALS_DIR / "trigger-eval.json"
OPENAI_META = SKILL_DIR / "agents" / "openai.yaml"
COMMAND_CODE_LINK = REPO_ROOT / ".commandcode" / "skills" / "grill-chunks"

ALLOWED_GENERATION_VARS = {"mode", "query", "skill_body", "question", "session"}
FORBIDDEN_GENERATION_PHRASES = (
    "acceptance criteria",
    "answer key",
    "expected output",
    "llm-rubric",
    "docs/functional",
    "rubric",
)
FORBIDDEN_VAR_KEYS = {
    "rubric",
    "expected",
    "expected_output",
    "answer",
    "answer_key",
    "spec",
    "functional_spec",
    "acceptance",
    "criteria",
}
FORBIDDEN_VAR_VALUE_PHRASES = (
    "acceptance criteria",
    "answer key",
    "expected output",
    "llm-rubric",
    "docs/functional",
    "pass if",
    "fail if",
)

_PROMPTFOO_COMMAND: list[str] = []


def _promptfoo_command() -> list[str]:
    override = os.environ.get("PROMPTFOO_BIN")
    if override:
        return shlex.split(override)
    candidates = [
        ["promptfoo"],
        ["npx", "--no-install", "promptfoo"],
        ["npx", "--yes", "promptfoo@latest"],
    ]
    for candidate in candidates:
        try:
            result = subprocess.run(
                candidate + ["--version"],
                cwd=EVALS_DIR,
                capture_output=True,
                text=True,
                timeout=180,
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        if result.returncode == 0:
            return candidate
    raise RuntimeError(
        "promptfoo not available; install it, or set PROMPTFOO_BIN to a working promptfoo command"
    )


def _vars_blocks(yaml_text: str) -> list[tuple[list[str], str]]:
    """Extract key names and raw text of every `vars:` block in the live config."""
    lines = yaml_text.splitlines()
    blocks: list[tuple[list[str], str]] = []
    i = 0
    while i < len(lines):
        match = re.match(r"^(\s*)vars:\s*(?:\{(.*)\})?\s*$", lines[i])
        if not match:
            i += 1
            continue
        indent = len(match.group(1))
        inline = match.group(2)
        found: list[str] = []
        if inline is not None:
            found = re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*:", inline)
            blocks.append((found, inline))
            i += 1
            continue
        collected: list[str] = []
        i += 1
        while i < len(lines):
            nxt = lines[i]
            if not nxt.strip():
                i += 1
                continue
            nxt_indent = len(nxt) - len(nxt.lstrip())
            if nxt_indent <= indent:
                break
            key_match = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*:", nxt)
            if key_match:
                found.append(key_match.group(1))
            collected.append(nxt)
            i += 1
        blocks.append((found, "\n".join(collected)))
    return blocks


def _static_checks() -> list[tuple[str, bool, str]]:
    checks: list[tuple[str, bool, str]] = []

    checks.append(("skill file", SKILL_MD.is_file(), str(SKILL_MD.relative_to(REPO_ROOT))))

    skill_text = SKILL_MD.read_text(encoding="utf-8") if SKILL_MD.is_file() else ""
    frontmatter = (re.match(r"^---\s*(.*?)\s*---", skill_text, re.S) or [None, ""])[1]
    step_count = len(re.findall(r"^\d+\. \*\*", skill_text, flags=re.M))
    done_when_count = len(re.findall(r"Done when", skill_text))
    body_len = len(skill_text.split("---", 2)[-1].strip())
    structure_ok = (
        "name: grill-chunks" in frontmatter
        and "description:" in frontmatter
        and "## Process" in skill_text
        and "grill-with-docs" in skill_text
        and step_count >= 4
        and done_when_count >= step_count
        and body_len < 2400
    )
    checks.append(
        (
            "writing-for-agents structure",
            structure_ok,
            f"steps={step_count} done_when={done_when_count} body_chars={body_len}",
        )
    )

    meta_text = OPENAI_META.read_text(encoding="utf-8") if OPENAI_META.is_file() else ""
    meta_ok = (
        OPENAI_META.is_file()
        and "display_name:" in meta_text
        and "short_description:" in meta_text
        and "allow_implicit_invocation: false" in meta_text
    )
    checks.append(("openai.yaml metadata", meta_ok, str(OPENAI_META.relative_to(REPO_ROOT))))

    link_ok = COMMAND_CODE_LINK.is_symlink() and COMMAND_CODE_LINK.resolve() == SKILL_DIR.resolve()
    detail = (
        f"{COMMAND_CODE_LINK.relative_to(REPO_ROOT)} -> {os.readlink(COMMAND_CODE_LINK)}"
        if COMMAND_CODE_LINK.is_symlink()
        else f"missing {COMMAND_CODE_LINK.relative_to(REPO_ROOT)}"
    )
    checks.append((".commandcode/skills symlink", link_ok, detail))

    prompt_text = PROMPT_TXT.read_text(encoding="utf-8")
    lowered = prompt_text.lower()
    leaked = [phrase for phrase in FORBIDDEN_GENERATION_PHRASES if phrase in lowered]
    placeholders_ok = all(
        token in prompt_text for token in ("{{query}}", "{{skill_body}}", "{{question}}", "{{session}}")
    )
    checks.append(
        (
            "prompt.txt carries no answer-key material",
            not leaked and placeholders_ok,
            f"leaked={leaked or 'none'} placeholders={placeholders_ok}",
        )
    )

    live_yaml = LIVE_CONFIG.read_text(encoding="utf-8")
    blocks = _vars_blocks(live_yaml)
    bad_keys: list[str] = []
    leaked_values: list[str] = []
    missing_mode = 0
    for keys, block_text in blocks:
        bad_keys.extend(key for key in keys if key not in ALLOWED_GENERATION_VARS or key in FORBIDDEN_VAR_KEYS)
        if "mode" not in keys:
            missing_mode += 1
        lowered_block = block_text.lower()
        leaked_values.extend(phrase for phrase in FORBIDDEN_VAR_VALUE_PHRASES if phrase in lowered_block)
    test_count = len(re.findall(r"^\s{2}- description:", live_yaml, flags=re.M))
    vars_ok = (
        bool(blocks)
        and not bad_keys
        and not leaked_values
        and missing_mode == 0
        and len(blocks) == test_count
    )
    checks.append(
        (
            "live test vars are generation inputs only",
            vars_ok,
            f"tests={test_count} vars_blocks={len(blocks)} bad_keys={bad_keys or 'none'} "
            f"leaked_values={leaked_values or 'none'} missing_mode={missing_mode}",
        )
    )
    suite_counts = {
        suite: len(re.findall(rf"suite:\s*{suite}\b", live_yaml))
        for suite in ("routing", "conformance", "turn")
    }
    suite_ok = test_count >= 6 and all(count > 0 for count in suite_counts.values())
    checks.append(
        (
            "live eval config covers routing/conformance/turn suites",
            suite_ok,
            f"cases={test_count} suites={suite_counts}",
        )
    )

    trigger_ok = False
    trigger_detail = "missing"
    if TRIGGER_EVAL.is_file():
        try:
            entries = json.loads(TRIGGER_EVAL.read_text(encoding="utf-8"))
            labels = {bool(entry.get("should_trigger")) for entry in entries}
            queries_ok = all(isinstance(entry.get("query"), str) and entry["query"] for entry in entries)
            trigger_ok = bool(entries) and labels == {True, False} and queries_ok
            trigger_detail = f"cases={len(entries)} labels={sorted(labels)}"
        except (json.JSONDecodeError, TypeError, KeyError) as exc:
            trigger_detail = f"invalid: {exc}"
    checks.append(("trigger-eval.json covers trigger and non-trigger", trigger_ok, trigger_detail))

    return checks


def _run_contract(skill_path: Path | None) -> dict:
    env = os.environ.copy()
    if skill_path is not None:
        env["GRILL_CHUNKS_SKILL_PATH"] = str(skill_path)
    else:
        env.pop("GRILL_CHUNKS_SKILL_PATH", None)

    with tempfile.TemporaryDirectory(prefix="grill-chunks-eval-") as tmp:
        out_file = Path(tmp) / "contract.json"
        command = _PROMPTFOO_COMMAND + [
            "eval",
            "-c",
            str(CONTRACT),
            "--no-cache",
            "--no-progress-bar",
            "--no-table",
            "--no-write",
            "-o",
            str(out_file),
        ]
        proc = subprocess.run(
            command,
            cwd=EVALS_DIR,
            env=env,
            capture_output=True,
            text=True,
            timeout=600,
        )
        if not out_file.is_file():
            raise RuntimeError(
                "promptfoo produced no JSON output.\n"
                f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            )
        raw = json.loads(out_file.read_text(encoding="utf-8"))
    results = raw["results"]
    rows = results["results"]
    passes: list[str] = []
    failures: list[str] = []
    for row in rows:
        description = (row.get("testCase") or {}).get("description") or ""
        if row.get("success"):
            passes.append(description)
        else:
            failures.append(description)
    return {
        "stats": results["stats"],
        "passes": passes,
        "failures": failures,
    }


def _mutate_no_pause(text: str) -> str:
    mutated, count = re.subn(r"\n4\. \*\*Pause\.\*\*[\s\S]*?(?=\nRepeat steps)", "\n", text)
    if count != 1:
        raise ValueError("no_pause mutation did not match the pause step")
    return mutated


def _mutate_no_carry_forward(text: str) -> str:
    mutated, count = re.subn(r"\n3\. \*\*Carry forward\.\*\*[\s\S]*?(?=\n4\. \*\*Pause)", "\n", text)
    if count != 1:
        raise ValueError("no_carry_forward mutation did not match the carry-forward step")
    mutated, count = re.subn(
        r"scoped to this chunk's topic and carrying the previous\s+chunk's carry-forward",
        "scoped to this chunk's topic",
        mutated,
    )
    if count != 1:
        raise ValueError("no_carry_forward mutation did not match the carry-forward handoff")
    return mutated


def _mutate_no_terms(text: str) -> str:
    mutated, count = re.subn(r"\n\s*- \*\*Terms\*\*[^\n]*", "", text)
    if count != 1:
        raise ValueError("no_terms mutation did not match the Terms bullet")
    return mutated


def _mutate_duplicate_grilling(text: str) -> str:
    replacement = (
        "\n2. **Run the interview yourself.** Ask the user one question at a time and "
        "push relentlessly on every answer. Challenge the glossary terminology, "
        "update CONTEXT.md inline, and offer ADRs sparingly. Done when the design is "
        "sharp.\n"
    )
    mutated, count = re.subn(
        r"\n2\. \*\*Grill one chunk\.\*\*[\s\S]*?(?=\n3\. \*\*Carry forward)",
        replacement,
        text,
    )
    if count != 1:
        raise ValueError("duplicate_grilling mutation did not match the delegation step")
    return mutated


def _mutate_no_chunk_bounds(text: str) -> str:
    replacement = (
        "\n1. **Start grilling.** Jump straight into the design and grill the whole "
        "thing in one go. Done when the user has had enough.\n"
    )
    mutated, count = re.subn(
        r"\n1\. \*\*Plan the chunks\.\*\*[\s\S]*?(?=\n2\. \*\*Grill one chunk)",
        replacement,
        text,
    )
    if count != 1:
        raise ValueError("no_chunk_bounds mutation did not match the chunk-planning step")
    return mutated


def _mutate_missing_name(text: str) -> str:
    mutated, count = re.subn(r"^name: grill-chunks\n", "", text, count=1, flags=re.M)
    if count != 1:
        raise ValueError("missing_name mutation did not match the frontmatter name")
    return mutated


def _mutate_no_final_complete(text: str) -> str:
    mutated, count = re.subn(
        r"After the final chunk, end with its\s+carry-forward and tell the human the session is complete\.",
        "After the final chunk, stop.",
        text,
    )
    if count != 1:
        raise ValueError("no_final_complete mutation did not match the ending sentence")
    return mutated


MUTANTS: list[tuple[str, str, Callable[[str], str]]] = [
    ("no_pause", "C5", _mutate_no_pause),
    ("no_carry_forward", "C4", _mutate_no_carry_forward),
    ("no_terms", "C4", _mutate_no_terms),
    ("duplicate_grilling", "C2", _mutate_duplicate_grilling),
    ("no_chunk_bounds", "C3", _mutate_no_chunk_bounds),
    ("missing_frontmatter_name", "C1", _mutate_missing_name),
    ("no_final_complete", "C7", _mutate_no_final_complete),
]


def main() -> int:
    global _PROMPTFOO_COMMAND

    failures: list[str] = []

    print("== static checks ==")
    for name, ok, detail in _static_checks():
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
        if not ok:
            failures.append(f"static:{name}")

    try:
        _PROMPTFOO_COMMAND = _promptfoo_command()
    except RuntimeError as exc:
        print(f"\nFAIL  promptfoo unavailable: {exc}")
        return 1
    print(f"\npromptfoo command: {' '.join(_PROMPTFOO_COMMAND)}")

    print("\n== contract suite on the real skill ==")
    baseline = _run_contract(None)
    stats = baseline["stats"]
    print(
        f"passes={len(baseline['passes'])} failures={len(baseline['failures'])} "
        f"errors={stats.get('errors', 0)}"
    )
    for description in baseline["failures"]:
        print(f"FAIL  {description}")
    if stats.get("failures", 0) != 0 or stats.get("errors", 0) != 0:
        failures.append("baseline contract failed")

    original = SKILL_MD.read_text(encoding="utf-8")
    print("\n== mutation checks (each regressed skill must fail its contract check) ==")
    for name, expected_prefix, mutate in MUTANTS:
        try:
            mutated = mutate(original)
        except ValueError as exc:
            print(f"FAIL  {name}: {exc}")
            failures.append(f"mutant:{name}:mutation-error")
            continue
        if mutated == original:
            print(f"FAIL  {name}: mutation produced no change")
            failures.append(f"mutant:{name}:no-change")
            continue
        with tempfile.TemporaryDirectory(prefix=f"grill-chunks-{name}-") as tmp:
            mutant_path = Path(tmp) / "SKILL.md"
            mutant_path.write_text(mutated, encoding="utf-8")
            result = _run_contract(mutant_path)
        caught = [description for description in result["failures"] if description.startswith(expected_prefix)]
        ok = bool(caught)
        print(
            f"{'PASS' if ok else 'FAIL'}  {name}: expected {expected_prefix} failure; "
            f"failed={len(result['failures'])} [{'; '.join(result['failures'])}]"
        )
        if not ok:
            failures.append(f"mutant:{name}")

    print()
    if failures:
        print("FAILED: " + ", ".join(failures))
        return 1
    print("All harness checks passed: contract green on the real skill and red on every regression mutant.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
