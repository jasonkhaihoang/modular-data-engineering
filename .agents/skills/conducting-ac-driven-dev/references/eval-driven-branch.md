# Eval-Driven Branch

Not every rung-4 artifact is a deterministic script TDD can red-green. A skill
or prompt artifact's correctness is a distribution over how well it steers a
model — so a promptfoo eval suite is the instrument, not TDD. Tagging happens
at rung 3, per artifact (an issue may mix tags): `TDD` for deterministic
functions, `eval-driven` for skill/prompt artifacts. If the issue is silent on
an artifact's discipline, infer from type and confirm with the human.

For `eval-driven` artifacts, rung 4 is a create→eval loop: a skill-creator
subagent (invoking `skill-creator` via the skill mechanism, never a paraphrase)
plus an eval subagent (promptfoo suite under `skills/<skill>/evals/` per the
`evals/README.md` convention). `TDD` artifacts in the same issue proceed
normally in the same worktree.

- **Generation prompts are spec-free.** Eval generation prompts carry only the
  skill body plus a user query — never spec or AC-N text. The spec is the answer
  key; a key that leaks into the question stops testing anything. Reserve AC-N
  text for `llm-rubric` grading baselines.
- **AC-N citation per eval case.** Every eval case cites its AC-N in the case
  `description`, mirroring the code-test requirement — a failing case names its
  regressed criterion.
- **Gate (no pytest yet).** The invariant does not scan `skills/**/evals/`, so
  hold this procedurally at rung 5: every eval case passes, or a persistently
  failing case is explicitly accepted by the human as a known limitation, the
  acceptance recorded in the issue or PR body.
