# grill-chunks eval suite

Verifies the `grill-chunks` skill: bounded chunk planning, carry-forward, the
pause, and delegation to `grill-with-docs`, plus its triggering boundary against
the sibling grilling instruments.

## Files

| File | Purpose |
|---|---|
| `prompt.txt` | Generation prompt template for the `routing`, `conformance`, and `turn` modes. Contains only prompt inputs plus the user query/question/session. |
| `promptfooconfig.yaml` | Live LLM suite: Suite R routing/triggering, Suite B contract conformance, Suite T turn simulation. Expected outcomes live only in `assert:` blocks. |
| `contract.yaml` | Deterministic offline contract suite over `../SKILL.md` (7 checks: frontmatter, delegation to `grill-with-docs`, bounded chunks, carry-forward, pause, thinness, final-chunk ending). |
| `echo_skill.py` | promptfoo `file://` provider for `contract.yaml`; honours `GRILL_CHUNKS_SKILL_PATH` so `verify_harness.py` can evaluate mutants. |
| `provider.py` | OpenAI-compatible `exec:` provider for the live suite. Reads repo-root `.env` or environment: `LLM_API_KEY`, `LLM_API_URL` (chat-completions URL or `/v1` base), `LLM_MODEL`, optional `LLM_MAX_TOKENS`. Standard library only. |
| `trigger-eval.json` | Label-only triggering cases (12 queries: true/false) mirroring Suite R. |
| `verify_harness.py` | Harness self-test: static artifact checks, no-answer-leak checks, contract run on the real skill, and contract runs on 7 mutants that must fail their defending checks. |

## Coverage

| Required behaviour | Where it is checked |
|---|---|
| Triggering | Suite R (R1–R7), `trigger-eval.json`, contract C1 (frontmatter description) |
| Bounded chunks / sequencing | B1, B2, T1, contract C3 |
| Carry-forward (decisions, open questions, terms) | B4, B6, B7, T2, contract C4 |
| Explicit pause before the next chunk | B5, B9, T2, contract C5 |
| Delegation to `grill-with-docs` | B3, B8, B10, T3, contract C2 and C6 |
| Negative / regression cases | R4–R7, B10, and every mutant in `verify_harness.py` |

The mutants prove the harness is able to fail: `no_pause`, `no_carry_forward`,
`no_terms`, `duplicate_grilling`, `no_chunk_bounds`,
`missing_frontmatter_name`, and `no_final_complete` each must make their
defending contract check red.

## Expected answers never reach the skill under test

- `prompt.txt` renders only the skill body under test (`file://../SKILL.md`) plus
  the user query, question, or session state. It never receives a functional
  spec, acceptance criteria, expected output, rubric, or answer key.
- Expected outcomes live only in `promptfooconfig.yaml` `assert:` blocks (and
  `contract.yaml` JavaScript checks), which promptfoo uses for grading, not as
  generation input.
- Test `vars` are limited to `mode`, `query`, `skill_body`, `question`, and
  `session`. `verify_harness.py` statically checks `prompt.txt` and every live
  `vars` block for answer-key phrases and forbidden keys.
- `provider.py` sends only the rendered prompt (`argv[1]`) to the model and
  ignores promptfoo's options/context argv, so grader metadata never reaches the
  model under test.
- `../SKILL.md` is the only skill artifact loaded; no spec file is injected.

## Invocation convention

`grill-chunks` is a user-invoked skill like `grill-me` and `grill-with-docs`
(`disable-model-invocation: true`, `agents/openai.yaml` sets
`allow_implicit_invocation: false`). Suite R therefore tests instrument
selection against the user-facing skill descriptions rather than autonomous
model invocation.

## Run

```bash
cd .agents/skills/grill-chunks/evals

# Offline harness: static checks + contract suite + mutation proof (no credentials)
python3 verify_harness.py

# Offline contract suite only
npx promptfoo@latest eval -c contract.yaml

# Live routing + conformance + turn suite (requires repo-root .env)
npx promptfoo@latest eval
npx promptfoo@latest view
```

Filter the live suite by metadata or description prefix:

```bash
npx promptfoo@latest eval --filter-metadata suite=conformance -j 2
npx promptfoo@latest eval --filter-metadata suite=routing -j 2
npx promptfoo@latest eval --filter-pattern '^T2 '
```

`verify_harness.py` resolves promptfoo from `PROMPTFOO_BIN`, `PATH`, or
`npx promptfoo@latest`. If Python cannot verify TLS certificates on macOS, set
`SSL_CERT_FILE` to `python3 -m certifi` before running the live suite.
The contract suite and mutation harness were verified with promptfoo 0.121.17
(promptfoo 0.128 currently asks for Node `^22.22.2 || ^24.15.0 || >=26`).

## Verification status

- `contract.yaml`: 7/7 pass on the real skill.
- `verify_harness.py`: all static checks pass; 7/7 regression mutants are caught
  by their defending contract checks.
- Live suite: prompt rendering validated for all three modes with no answer-key
  leakage; execution requires `LLM_API_KEY`, `LLM_API_URL`, and `LLM_MODEL`.

## Issue #54 test-case evidence

| Test case | Evidence |
|---|---|
| TC-1 delegation | `contract.yaml` C2/C6 pass; `duplicate_grilling` mutant fails C2/C6 |
| TC-2 bounded chunks, carry-forward, pause | `contract.yaml` C3/C4/C5/C7 pass; `no_pause`, `no_carry_forward`, `no_terms`, `no_chunk_bounds`, `no_final_complete` mutants fail |
| TC-3 writing-for-agents quality | `verify_harness.py` static writing-for-agents structure check + C1/C6 |
| TC-4 promptfoo eval coverage | `verify_harness.py` live config suite-coverage and trigger-label checks + `contract.yaml` 7/7 pass |
| TC-5 blind eval prompts | `verify_harness.py` prompt.txt and vars-block leak checks; `provider.py` sends only `argv[1]` |
| TC-6 regression sensitivity | `verify_harness.py` catches all 7 regression mutants with their defending contract checks |
