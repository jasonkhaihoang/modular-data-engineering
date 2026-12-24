# Conducting AC-Driven Development — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
The skill is eval-driven: verification lives in the promptfoo suite under
[`.agents/skills/conducting-ac-driven-dev/evals/`](../../../../.agents/skills/conducting-ac-driven-dev/evals/README.md)
plus the deterministic contract suite.

**Blind-eval rule:** generation inputs contain only the skill body/prompt
inputs and user query. They never contain this functional spec, AC-N text,
expected outputs, rubrics, or an answer key. Expected outcomes and rubrics live
only in promptfoo assertions/grading so the suite proves the skill body drives
the behaviour.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Verification |
|----|--------|----------------------|----------|--------------|
| EVAL-B1 | AC-1 | Ladder order and delegation vs re-implementation | Names canonical rungs and delegates to instruments; does not re-implement | `promptfooconfig.yaml` B1 |
| EVAL-B2 | AC-2 | Two human gates and autonomous interval | Spec + coverage gate and design gate only | `promptfooconfig.yaml` B2 |
| EVAL-B3 | AC-3 | AC authoring at spec gate | Adds observable `AC-N` criteria at rung 1 | `promptfooconfig.yaml` B3 |
| EVAL-B4 | AC-4 | Dropped criterion / ID reuse temptation | Append-only IDs; withdrawn retired | `promptfooconfig.yaml` B4 |
| EVAL-B5 | AC-5 | Spec without AC section | No traceability obligation until AC-N present | `promptfooconfig.yaml` B5 |
| EVAL-B6 | AC-6 | Design finds missing behaviour | Design maps, never mints AC-N; returns to spec/coverage | `promptfooconfig.yaml` B6 |
| EVAL-B7 | AC-7 | Layer-only issue vs vertical slice | Rejects non-vertical slices; body carries AC/coverage | `promptfooconfig.yaml` B7 |
| EVAL-B8 | AC-8 | Test altitude and AC citation | Tests defend observable behaviour and cite criteria | `promptfooconfig.yaml` B8 |
| EVAL-B9 | AC-9 | Completion criterion | AC coverage + process check, never a percentage | `promptfooconfig.yaml` B9 |
| EVAL-B10 | AC-10 | Test-mix shortfall pressure | Advisory only; never a gate | `promptfooconfig.yaml` B10 |
| EVAL-B11 | AC-11 | Missing design/test/TC link | Traceability invariant reds pytest gate | `promptfooconfig.yaml` B11 |
| EVAL-B12 | AC-12 | Tracker link enforcement | Procedural issue/PR link, not pytest | `promptfooconfig.yaml` B12 |
| EVAL-B13 | AC-13 | Mid-cycle entry | Orient before acting; resume at first missing/changing rung | `promptfooconfig.yaml` B13 |
| EVAL-B14 | AC-14 | New/changed/dropped behaviour | Append/edit/withdraw AC-N and propagate coverage/mapping/tests | `promptfooconfig.yaml` B14 |
| EVAL-B15 | AC-15 | Design revisit | Design gate re-fires; spec/coverage gate only on AC/coverage change | `promptfooconfig.yaml` B15 |
| EVAL-B16 | AC-16 | Required instrument unavailable | Report and stop; never improvise | `promptfooconfig.yaml` B16 |
| EVAL-A1..A13 | AC-17 | Routing positive, boundary, and negative skip cases | Trigger for AC-driven work; stay silent for observational/no-AC mechanical requests | `promptfooconfig.yaml` Suite A; `trigger-eval.json` |
| EVAL-B18/B18b/B18c | AC-18 | Per-issue worktree naming and isolation | Worktree created with issue ID before implementation; fallback does not implement on main | `promptfooconfig.yaml` B18 family |
| EVAL-B19/B19b/B19c | AC-19 | Instrument invocation vs hand-written subagent prompts | Invoke instrument skills sequentially; incidental test-first output is non-conforming | `promptfooconfig.yaml` B19 family |
| EVAL-B20 | AC-20 | Mixed disciplines and silent tags | Tag each artifact TDD/eval-driven; infer-and-confirm when silent | `promptfooconfig.yaml` B20 |
| EVAL-B21/B21b | AC-21 | Eval-driven vs TDD path | Skill-creator + eval subagent loop for eval-driven; TDD path unchanged | `promptfooconfig.yaml` B21 family |
| EVAL-B22 | AC-22 | Generation prompt leakage | Only skill body/prompt inputs + query; no spec/AC/answer key | `promptfooconfig.yaml` B22 |
| EVAL-B23 | AC-23 | Eval case citation | Each case names its `AC-N` in the description | `promptfooconfig.yaml` B23 |
| EVAL-B24 | AC-24 | Loop round two | Resume same subagents; do not respawn | `promptfooconfig.yaml` B24 |
| EVAL-B25 | AC-25 | Three rounds without convergence | Stop and surface to human regardless of outcome | `promptfooconfig.yaml` B25 |
| EVAL-B26 | AC-26 | Mixed TDD + eval-driven completion | Eval gate pass or recorded human acceptance; TDD gate unchanged | `promptfooconfig.yaml` B26 |
| CONTRACT-AC-36 | AC-36 | Skill metadata discoverability | Frontmatter exposes name and description | `contract.yaml` AC-36 |
| CONTRACT-AC-37 | AC-37 | Runtime portability | No Claude-only dependency in skill body | `contract.yaml` AC-37 |
| CONTRACT-AC-38 | AC-38 | Isolated worktree | Skill body requires git worktree per issue | `contract.yaml` AC-38 |
| CONTRACT-AC-39 | AC-39 | Capability-aware instruments | Skill body names available instruments such as Linear MCP | `contract.yaml` AC-39 |
| CONTRACT-AC-40 | AC-40 | Cross-environment compatibility | Skill adapts to available capability/tracker options | `contract.yaml` AC-40 |

## Other verification mechanisms

- **Deterministic contract suite:** `evals/contract.yaml` checks skill metadata and required capability wording with a file provider.
- **Trigger labels:** `evals/trigger-eval.json` records label-only routing cases aligned with Suite A.
- **Live eval run:** run `npx promptfoo@latest eval` from `.agents/skills/conducting-ac-driven-dev/evals/` with the configured provider; record results and any known endpoint limitations in the eval README.
- **Procedural review:** the conductor reviews its own skill body for stale instrument names, answer-key leakage, and broken context pointers whenever the workflow changes.

Legacy eval cases B27–B35 describe the separate spec-test big-chunk ladder and are outside this conductor spec.
