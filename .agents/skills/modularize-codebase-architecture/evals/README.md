# modularize-codebase-architecture eval suite

Promptfoo evals for the `modularize-codebase-architecture` skill. The functional
contract is
[`docs/functional/skill/modularize-codebase-architecture/README.md`](../../../../docs/functional/skill/modularize-codebase-architecture/README.md);
coverage is [`coverage/README.md`](../../../../docs/functional/skill/modularize-codebase-architecture/coverage/README.md).

## Files

| File | Purpose |
|---|---|
| `prompt.txt` | Trigger-routing generation prompt containing only the real skill descriptions + user query. No spec, AC, rubric or answer key. |
| `promptfooconfig.yaml` | Live promptfoo routing suite (R1–R13): positive triggers for existing-code modularization and boundary/negative cases against `to-design`, `codebase-design`, `conducting-ac-driven-dev`, `improve-codebase-architecture`, and `none`. |
| `contract.yaml` | Deterministic offline contract suite over `../SKILL.md` (C1–C8): invocation metadata, roles/locality, invariants, failure ownership, approval gate, slices, boundary tests, working agreement. |
| `echo_skill.py` | promptfoo `file://` provider for `contract.yaml`; honours `MODULARIZE_SKILL_PATH`. |
| `trigger-eval.json` | Label-only triggering cases (13 queries: 5 positive, 8 boundary/negative) mirroring Suite R. |

## Coverage

| Required behaviour | Where it is checked |
|---|---|
| Automatic trigger boundary | `promptfooconfig.yaml` R1–R13; `trigger-eval.json`; `contract.yaml` C1; `agents/openai.yaml` implicit invocation |
| Host grounding, explicit roles, dependency direction | `contract.yaml` C2–C3 |
| Locality mental model and deletion test | `contract.yaml` C2 |
| Refined seam rule and failure-mode ownership | `contract.yaml` C3–C4 |
| HTML report and approval gate before edits | `contract.yaml` C5 |
| Vertical slice, spec/coverage gate, post-slice evaluation | `contract.yaml` C6 |
| Boundary tests, test altitudes and service boundaries | `contract.yaml` C7 |
| Efficient human/agent working agreement | `contract.yaml` C8 |

## Blind eval rule

- `prompt.txt` contains only the real skill descriptions and the user query; no
  functional spec, acceptance criteria, expected output, rubric or answer key.
- Expected outcomes live only in `promptfooconfig.yaml` `assert:` blocks and
  `contract.yaml` JavaScript checks.
- `../SKILL.md` is the only skill artifact loaded by the contract suite; no spec
  file is injected.

## Run

```bash
cd .agents/skills/modularize-codebase-architecture/evals

# Offline deterministic contract suite (no credentials)
npx promptfoo@latest eval -c contract.yaml

# Live routing/trigger suite (requires repo-root .env)
npx promptfoo@latest eval

# Filter routing tests
npx promptfoo@latest eval --filter-metadata suite=routing -j 2
```

The live suite uses the existing OpenAI-compatible endpoint provider at
`../../grill-chunks/evals/provider.py` (repo-root `.env`: `LLM_API_KEY`,
`LLM_API_URL`, `LLM_MODEL`). If Python cannot verify TLS certificates on macOS,
set `SSL_CERT_FILE` to `python3 -m certifi` before running.

## Verification status

- `contract.yaml`: **8/8 pass** on the real skill.
- Live routing suite: **13/13 pass** with the configured OpenAI-compatible endpoint (`LLM_API_KEY` / `LLM_API_URL` / `LLM_MODEL`); answer-key isolation verified (prompt and vars carry only skill descriptions + query).
- Promptfoo version used: `0.121.17` (latest `0.128` requires Node `^22.22.2 || ^24.15.0 || >=26`; this environment has Node 25.9.0).
- Agent-runtime scenario suite: not yet implemented.

## Known promptfoo limitation and next eval layer

These promptfoo suites are single-turn: a routing case sends one prompt and
judges the selected skill; a contract case checks the skill artifact. They do
not execute a tool-using agent, run a real refactor, edit a fixture repo or
verify a slice end to end.

The next layer is a real agent-runtime scenario suite using Pi or OpenHands SDK
against small fixture repositories. It should let the agent trigger/load the
skill itself, produce the HTML report, stop at the approval gate when the
harness withholds approval, then implement and verify a vertical slice with
boundary tests and recorded evidence.
