# conducting-ac-driven-dev eval suite

Evaluates the `conducting-ac-driven-dev` skill against the acceptance criteria in
[`docs/functional/skill/conducting-ac-driven-dev/README.md`](../../../../docs/functional/skill/conducting-ac-driven-dev/README.md).

The skill is a multi-turn conductor; promptfoo cannot run the live pipeline (real
instrument skills, Linear, git, the pytest gate). So the suite targets the two
single-turn decision layers the AC pin down:

| Suite | Tests | AC |
|---|---|---|
| **A — routing** | Does the conductor fire for create/modify requests and stay silent for observational / mechanical-no-AC ones? | AC-17 |
| **B — conformance** | Given the skill body (only), does the model's account of the conducting contract match each criterion? | AC-1 … AC-16, AC-18 … AC-26 |

Every test carries `metadata.ac`, so a failure names the criterion it defends.

This suite was unified from two previously separate suites — a general
routing + AC-1..19 conformance suite that lived at `evals/conducting-ac-driven-dev/`,
and a narrower AC-20..26 skill-authoring-branch suite that lived here — into this
single co-located `skills/conducting-ac-driven-dev/evals/` suite, using the shared
`skills/provider.py`.

## Coverage

All 26 AC are covered: AC-17 by Suite A (13 routing cases, 8 trigger / 1 boundary / 4
skip); AC-1…AC-16 one-to-one, AC-18 by three worktree cases (B18/B18b/B18c), AC-19 by
three instrument-invocation cases (B19/B19b/B19c), and AC-20…AC-26 (the skill-authoring
rung: discipline tagging, the create→eval loop, spec-free generation, AC-N citation,
subagent resumption, the 3-round cap, and the eval-driven completion gate) via
B20…B26 (AC-21 gets two cases, B21 and B21b) — in Suite B (30 conformance cases).

AC-19 exists because of a live failure (2026-06-10): at rung 4 the conductor dispatched
generic subagents with hand-written implementation prompts instead of invoking
`implementing-linear-issue` + `test-driven-development`. B19 covers the positive
contract, B19b the parallel-subagent temptation, and B19c the incidental-TDD case
(test-first output from a paraphrased prompt is still non-conforming).

AC-20…AC-26 cover the skill-authoring branch added to rung 4/5: an `eval-driven`
artifact (a Claude Code skill/prompt) is implemented through a resumed
skill-creator + eval subagent loop instead of `implementing-linear-issue` +
`test-driven-development`, bounded to 3 rounds, with its own AC-N-cited,
spec-free eval suite and a completion gate that accepts either a fully green
suite or a human-accepted known limitation.

## Provider — the `.env` endpoint

`../../provider.py` (`skills/provider.py`) is a shared promptfoo `exec:` provider that
calls the OpenAI-compatible endpoint in the **repo-root `.env`**. The same provider
serves generation and `llm-rubric` grading, so no Anthropic/OpenAI key is needed.

`.env` (repo root) must define:

```
LLM_API_KEY=...     # bearer token
LLM_API_URL=...     # chat-completions URL (or a /v1 base; /chat/completions is appended)
LLM_MODEL=...       # model id
```

> **Verified:** the endpoint speaks the OpenAI `/chat/completions` contract
> (`{choices:[{message:{content}}]}`) — confirmed with a live smoke call. The endpoint
> sits behind Cloudflare, which 403s the default `Python-urllib` User-Agent (error 1010);
> the provider sends a normal `User-Agent` to clear it.

**Local SSL note:** on a python.org macOS build with no system CA bundle installed,
HTTPS calls from the provider fail with `CERTIFICATE_VERIFY_FAILED`. Fix by pointing
Python at `certifi`'s bundle before running:
`export SSL_CERT_FILE=$(python3 -m certifi)`.

## Run history

**Baseline (v1 description): 25–27/30.** Two real routing findings surfaced — in
single-turn routing the conductor lost to the more-specific siblings: *"just write the
spec"* → `authoring-functional-spec` (non-deterministic) and *"create a bug-tracking
Linear issue"* → `creating-linear-issue` (stable). The rest were endpoint
empty-response flakes.

**After description tuning + harness hardening: routing 14/14, stable at 42/42
(`--repeat 3`).** Three changes closed the gap:

1. **Pushier conductor description** (`SKILL.md` frontmatter) that explicitly claims
   single-stage spec/issue work and names the sibling skills it supersedes, with the
   *why* (it mints the AC-N IDs and starts the traceability thread the narrower skills
   never create).
2. **Faithful rival descriptions** in `prompt.txt` — the routing prompt lists each
   competing skill's *real* triggering description (not a paraphrase), so the test
   reflects the actual runtime contest.
3. **Decision-aware skip assertions.** The negative cases use an `llm-rubric` that checks
   the *final decision*, because the model legitimately names the conductor while
   reasoning about why to skip it (e.g. quoting its skip clause for a no-op refactor) —
   a literal substring guard false-fails on that mention.

**Conformance (B1–B16)** is unaffected by description tuning (driven by the skill *body*,
not the frontmatter).

**Known endpoint flakiness — graded cases only.** The `.env` endpoint intermittently
returns an empty body on `llm-rubric` *grader* calls (seen as "empty content"). When this
hits, a case false-fails even though its generated content is correct — it shifts
run-to-run. The generation calls themselves are reliable (the provider retries 4×); it's
the grader that's brittle. Mitigations: keep `-j ≤ 2` for a stable/reproducible run
(higher concurrency, e.g. `-j 8`–`40`, works but slightly raises the flake rate), and
re-run a flagged case in isolation to confirm it's a flake rather than a content error,
e.g. `npx promptfoo eval --filter-metadata ac=AC-2 -j 1`, or `--filter-pattern "^B23 "`
to target one description prefix. (Substring match: `ac=AC-1` also catches AC-10–17.)

**AC-19 additions (2026-06-10): 33/33.** Three conformance cases added (B19 positive,
B19b parallel-subagent temptation, B19c incidental-TDD) after a live rung-4 bypass;
full suite re-run against the amended skill body — 33/33 pass (`-j 2`), no regression
in the existing 30 cases.

**B14 fix.** B14 failed *consistently* (not randomly) with "Could not extract JSON from
llm-rubric response" — root cause was the provider capping `max_tokens` at 1024. Verbose
reasoning models emit a long think-then-JSON response; B14's multi-clause rubric (new +
changed + dropped behaviour) reliably pushed the grader past 1024 tokens, truncating it
mid-sentence before the closing JSON object. Fix: raised `max_tokens` to 4096 in the
provider — B14 now passes cleanly (`finish_reason: stop`, `pass: true`).

**Rubric-strictness fixes (B5, B23, B26).** Three rubrics were loosened after live runs
showed the model's *content* was correct but phrased more tersely, or scoped more
narrowly to the exact question asked, than the original rubric demanded verbatim:
- **B5** no longer requires the literal words "none" / "adoption is lazy".
- **B23** accepts a terse "its AC-N" answer without also restating "citation" or
  "description field", since the question already scopes the field.
- **B26** no longer penalizes omitting the inapplicable "every case passes" branch or
  the sibling TDD-artifact note when the question only asks about the already-failing
  case scenario.

None of these were skill-body regressions — they were cases where the rubric demanded
more restatement of its own framing than the question actually invited.

## Run

```bash
cd skills/conducting-ac-driven-dev/evals
uv pip install -r requirements.txt      # python-dotenv
npx promptfoo@latest eval
npx promptfoo@latest view                # browse results
```

Filter to one suite:

```bash
npx promptfoo@latest eval --filter-metadata suite=routing
npx promptfoo@latest eval --filter-metadata suite=conformance
```

## Source of truth

`skill_body` is referenced by an **in-repo, repo-relative path**:

- `skill_body`: `../SKILL.md`

The functional spec (`docs/functional/skill/conducting-ac-driven-dev/README.md`) is **not**
injected into Suite B — it is the answer key. Injecting it lets the model copy answers
from it, masking regressions in the skill body (the only artifact loaded at runtime).
With body-only context, a regression in the skill body surfaces as a red case.

The skill is version-controlled in the repo at `skills/conducting-ac-driven-dev/`, so the
eval tests the same `SKILL.md` that merges to `main`. A deployed copy is symlinked into
`~/.claude/skills/` (→ `~/.agents/skills/`) for the live Claude Code runtime; keep that
copy in sync with the repo source after merge.

## Relationship to `trigger-eval.json`

The skill also ships a lightweight `trigger-eval.json` (label-only trigger cases, no
grading harness) in this same directory. Suite A here is the executable version of that
intent, kept in sync with **AC-17**.
