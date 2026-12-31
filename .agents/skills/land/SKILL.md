---
name: land
description: >-
  Use when closing or marking any ticket/issue done, or after a PR lands:
  verify the merge on main, check off each verified AC-N with its evidence
  summary, close delivered tickets, delete per-issue worktrees and branches,
  remove the ephemeral dated design doc, and confirm a clean tree. Always
  invoke this skill for issue closure, including when the user says "close the
  issue," "mark it done," "land this," "close out," "clean up after the
  merge," or when the conductor reaches its final step. Pairs with pr (which
  opens the loop); land closes it.
---

# Land

Close the loop a merged PR opened. The merge already happened; this skill makes
the workspace and the tracker agree it did. Run the steps in order. Each step
ends on its check; stop and report if a check fails rather than working around it.

## 1. Verify the merge

Confirm the merge is real before touching anything else, since every later step
assumes it.

- Pull `main` and confirm it contains the PR's head commit (`git merge-base
  --is-ancestor <sha> main`).
- Confirm CI is green on `main` (or note the exception and stop).
- Record the merge commit SHA; later steps cite it.

Done when: head commit is an ancestor of updated `main`, CI status known.

## 2. Close each delivered ticket

For every issue the PR body lists as delivered (its AC-N thread):

- Before closing, tick/check every verified `AC-N` checkbox in the issue body
  (or update the tracker's equivalent per-AC status) and confirm no `AC-N`
  remains pending, skipped, or unrun. If any criterion is unverified, do not
  close the issue: report it as a blocker or file a follow-up.
- Post a closing comment carrying the merge SHA plus the one-line evidence
  summary per AC-N from the issue's evidence walk (counts observed, tables
  landed — the verdicts, not the full walk).
- Close the issue through the repo's tracker (`gh issue close` for GitHub;
  the resolved state for Linear).
- File anything left open as a new follow-up issue rather than leaving it in
  a comment: partial landings produce new tickets, never silent residue.

Done when: every delivered issue has each verified `AC-N` checked and is closed
with a merge-SHA comment, and every known leftover has its own issue number.

## 3. Remove the ephemeral scaffolding

Delete what existed only to carry the work in flight:

- Per-issue worktrees and their branches (`git worktree remove`, `git branch
  -d`); refuse to force-delete a worktree with uncommitted changes — surface it
  instead.
- The ephemeral dated plan (`docs/plans/<slug>-YYYY-MM-DD.md`), if one
  was written for the feature. Leave a one-line pointer to the merge commit in
  the closed issue body first, so the reasoning stays reachable after deletion.
- Scratch files under the session scratchpad tied to this feature.

Canonical docs are never touched here: if a promotion-worthy insight surfaced,
it belongs in a deliberate canonical edit, not in close-out.

Done when: `git worktree list` shows no issue worktrees, `git branch`
shows no issue branches, the ephemeral doc is gone, and `git status` is clean
apart from untracked local-only tooling.

## 4. Report the landing

One short report, then stop:

- Merge SHA, issues closed (with numbers), follow-ups filed (with numbers),
  worktrees/branches/docs removed.
- Anything refused (dirty worktree kept, CI exception) and what the human
  should do about it.

Done when: the human can see, per ticket, that delivered means landed.
