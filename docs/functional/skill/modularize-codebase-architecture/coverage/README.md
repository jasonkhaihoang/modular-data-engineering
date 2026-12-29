# Modularize Codebase Architecture — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
The skill is eval-driven: verification lives in the promptfoo suite under
[`.agents/skills/modularize-codebase-architecture/evals/`](../../../../.agents/skills/modularize-codebase-architecture/evals/README.md)
plus deterministic contract checks.

**Blind-eval rule:** generation inputs contain only the skill body/prompt inputs and user query. They never contain this functional spec, AC-N text, expected outputs, rubrics or answer keys; expected outcomes live only in promptfoo assertions/grading.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Verification |
|----|--------|----------------------|----------|--------------|
| EVAL-R1 | AC-11 | Existing services with scattered pricing rules; refactor for locality | Chooses `modularize-codebase-architecture` | `promptfooconfig.yaml` R1 |
| EVAL-R2 | AC-11 | Legacy ingestion module mixes writes, parsing, eligibility decisions | Chooses `modularize-codebase-architecture` | `promptfooconfig.yaml` R2 |
| EVAL-R3 | AC-11 | Brownfield repo with shallow modules/monolithic shells; incremental refactor plan | Chooses `modularize-codebase-architecture` | `promptfooconfig.yaml` R3 |
| EVAL-R4 | AC-11 | Seam extraction plus retry/error handling and temp-db behavior test | Chooses `modularize-codebase-architecture` | `promptfooconfig.yaml` R4 |
| EVAL-R5 | AC-11 | User explicitly invokes skill and asks for one verified slice | Chooses `modularize-codebase-architecture` | `promptfooconfig.yaml` R5 |
| EVAL-R6 | AC-11 | Boundary — write canonical master architecture design and map ACs | Does not choose modularize; `to-design` is ideal | `promptfooconfig.yaml` R6 |
| EVAL-R7 | AC-11 | Boundary — generic deep-module vocabulary / seam placement for a new interface | Does not choose modularize; `codebase-design` is ideal | `promptfooconfig.yaml` R7 |
| EVAL-R8 | AC-11 | Boundary — take a feature end to end from spec to PR | Does not choose modularize; `conducting-ac-driven-dev` is ideal | `promptfooconfig.yaml` R8 |
| EVAL-R9 | AC-11 | Boundary — refactor existing module as an end-to-end AC-driven change | Does not choose modularize; `conducting-ac-driven-dev` is ideal | `promptfooconfig.yaml` R9 |
| EVAL-R10 | AC-11 | Boundary — scan codebase for architecture weaknesses and grill a visual report | Does not choose modularize; `improve-codebase-architecture` is ideal | `promptfooconfig.yaml` R10 |
| EVAL-R11 | AC-11 | Boundary — update master architecture doc for a new KPI in an existing mart | Does not choose modularize; `to-design` is ideal | `promptfooconfig.yaml` R11 |
| EVAL-R12 | AC-11 | Negative — mechanical typo/tool bump | Does not choose modularize; `none` is ideal | `promptfooconfig.yaml` R12 |
| EVAL-R13 | AC-11 | Negative — observational "how does X work?" question | Does not choose modularize; `none` is ideal | `promptfooconfig.yaml` R13 |
| CONTRACT-C1 | AC-11 | Invocation metadata: model-invocable, implicit invocation enabled, trigger description present | Frontmatter has name/description and no `disable-model-invocation`; `agents/openai.yaml` allows implicit invocation | `contract.yaml` C1; `agents/openai.yaml` |
| CONTRACT-C2 | AC-2, AC-4 | Roles, locality mental model and deletion test present | Skill body names every role and states the files-to-open locality test and deletion test | `contract.yaml` C2 |
| CONTRACT-C3 | AC-1, AC-3, AC-5 | Host grounding, dependency direction and seam rule present | Skill body requires host docs, dependency direction and refined seam rule | `contract.yaml` C3 |
| CONTRACT-C4 | AC-6 | Failure-mode ownership present | Skill body assigns calculation/adapter/shell-orchestrator responsibilities | `contract.yaml` C4 |
| CONTRACT-C5 | AC-7 | Approval-gate HTML report before edits | Skill body requires temp-dir HTML report, candidate cards, dependency categories, recommendation strength and stop for approval | `contract.yaml` C5 |
| CONTRACT-C6 | AC-8 | Vertical slice, behavior-change gate and post-slice evaluation present | Skill body requires spec/coverage update first, vertical slices and six post-slice checks | `contract.yaml` C6 |
| CONTRACT-C7 | AC-9 | Boundary tests, test altitude and service boundaries present | Skill body requires executable boundary tests, cheapest-altitude table and owned/third-party service guidance | `contract.yaml` C7 |
| CONTRACT-C8 | AC-10 | Efficient human/agent working agreement present | Skill body states agent owns mechanical legwork, defaults to one slice and asks only decision-critical questions | `contract.yaml` C8 |

## Other verification mechanisms

- **Deterministic contract suite:** `evals/contract.yaml` checks skill metadata and required safety/spec wording with a file provider.
- **Trigger labels:** `evals/trigger-eval.json` records label-only routing cases aligned with Suite R.
- **Live promptfoo run:** run `npx promptfoo@latest eval` from `.agents/skills/modularize-codebase-architecture/evals/` with the configured provider; record results and known endpoint limitations in the eval README.
- **Future agent-runtime scenario suite (not yet implemented):** run the skill inside a fixture repo via Pi or OpenHands SDK so the agent must trigger/load the skill, produce the report, stop at the gate, then implement and verify a slice. Promptfoo's single-turn provider cannot prove this end-to-end behavior.
- **Procedural review:** review skill body for stale instrument names, answer-key leakage and broken context pointers whenever workflow or sibling skills change.
