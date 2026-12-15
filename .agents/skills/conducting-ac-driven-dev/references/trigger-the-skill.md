# Trigger the Skill

At rung 4, invoke the required implementation skill from the conversation after
the worktree exists — never hand-write a prompt that imitates it. A dispatched
subagent given a bespoke implementation prompt is not a substitute, even when it
looks faster or parallel dispatch tempts:

- **The subagent must load the instrument.** A dispatched agent that never loads
  the skill carries at best a paraphrase of its discipline — a guess at what the
  skill would have enforced.
- **The guardrails live inside the instrument.** AC citation in test names, the
  two-altitude rule, the issue-orientation step, the completion gate — a
  paraphrased prompt silently drops whichever ones were forgotten in
  transcription.
- **Passing tests don't prove the chain held.** A subagent may incidentally write
  tests first; that is luck, not discipline. The rung-5 gate asks whether the
  skill was invoked, not whether the output looks TDD-shaped.

Implement issues **sequentially**, one worktree at a time — parallel
implementation is a spec change (a new AC), not an on-the-fly call. Bypassing an
available instrument is the same violation as improvising an unavailable one.

Across create→eval iterations (see
[eval-driven-branch.md](eval-driven-branch.md)), resume the *same* subagents —
never respawn fresh ones — so round N builds on what round N-1 tried. Cap the
loop at 3 rounds; non-convergence needs a human, not a fourth attempt.
