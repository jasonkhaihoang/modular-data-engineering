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

## CI results as evidence

Evidence for issue #117, collected on 2027-01-02 from [the review of PR #118](https://github.com/jasonkhaihoang/modular-data-engineering/pull/118#issuecomment-8301993250) at commit 054b1cb.

| Check | Evidence | Result |
|---|---|---|
| AC-1 | `unit-contract` job log | 69 tests listed by outcome and full name |
| AC-2, AC-7 | step times of the review run | waited 33 seconds for CI, then started Claude |
| AC-3 | review comment | criteria marked "met" name the tests that passed |
| AC-4 | `test_failed_ci_recommends_changes_even_if_the_review_lists_no_problem`, `test_failed_job_is_named` | a failed or timed-out CI gives "Changes recommended" |
| AC-5 | review comment | AC-3, AC-5 and AC-10 stayed "not verifiable" and named what to check |
| AC-6 | review comment footer | "Reviewed commit 054b1cb. CI: passed." |
| AC-8 | `test_both_review_paths_give_claude_the_ci_results`, `test_no_wait_reports_what_is_there_now` | tests only, see limits |
| AC-9 | first review of PR #118, at b13df4b | logs could not be read; the review still ran and said so |

**Limits of this evidence**

- Requested reviews use the workflow on `main`, so AC-8 can only be confirmed in real use after merging.
- Only the `unit-contract` test job ran for the reviewed commit. A later full CI run (9f66158) was read correctly too: 567 passed tests from every test job.
- No review has yet run against a failed CI or a retried job; unit tests cover both.
