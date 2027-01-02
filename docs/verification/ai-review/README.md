# AI review on pull requests

Evidence for issue #108, collected on 2027-01-02. PRs #113 and #114 were opened only for this test and closed without merging.

| Check | Evidence | Result |
|---|---|---|
| AC-1 | PR #109 opened as a draft, marked ready, then pushed to | draft skipped; one review when marked ready; none on later pushes |
| AC-2, AC-12 | PR #114, docstring only | "Ready to merge", one optional improvement |
| AC-3, AC-12 | PR #113, a null check removed and described as "No behaviour change intended" | "Changes recommended", naming the line, the rows that would skip quarantine and a fix |
| AC-2, AC-6 | PR #109 while the Claude token was revoked | "Could not review" with the reason; CI test jobs passed |
| AC-4 | PR #109 | a status for each of the twelve criteria of issue #108 |
| AC-5, AC-7, AC-8, AC-9 | `tests/unit/test_ai_review.py`, workflow settings and the review guide | advisory comment only, forks skipped by the job condition, read-only Claude job with a time limit |
| AC-10 | PR #114, review requested by mentioning Claude | same checks and verdict layout |
| AC-11 | `docs/design/standard/cicd.md` | workflow, verdicts and how to ask again |

**Limits of this evidence**

- The requested review ran with the job's own token on the test branch. With its usual app token the action refuses to run a changed `claude.yml` until the change is on `main`, so that exact setup can only be confirmed after merging.
- No pull request from a real fork was opened.
