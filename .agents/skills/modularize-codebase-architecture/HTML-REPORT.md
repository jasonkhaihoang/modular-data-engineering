# HTML Report Format

Render the design/refactor proposal as a single self-contained HTML file in the OS temp directory so nothing lands in the repo by default. Resolve the temp dir from `$TMPDIR`, fall back to `/tmp` (or `%TEMP%` on Windows), and write to `<tmpdir>/architecture-refactor-<timestamp>.html` so each run gets a fresh file. Open it for the user with `xdg-open <path>` (Linux), `open <path>` (macOS), or `start <path>` (Windows), and tell them the absolute path. Keep the report ephemeral unless the user asks to promote parts into durable docs.

Use **Tailwind via CDN** for layout and **Mermaid via CDN** for graph-shaped diagrams (role/dependency maps, call flows, sequences). Mix in hand-built CSS/SVG visuals where Mermaid's layout fights the point: mass diagrams, cross-sections, and boxes-and-arrows for seam/adapter separation. Each candidate gets a **before / after** visualization.

## Scaffold

```html
<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <title>Architecture refactor review — {{repo or scope}}</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <script type="module">
      import mermaid from "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs";
      mermaid.initialize({ startOnLoad: true, theme: "neutral", securityLevel: "loose" });
    </script>
    <style>
      .seam { stroke-dasharray: 4 4; }
      .leak { stroke: #dc2626; }
      .deep { background: linear-gradient(135deg, #0f172a, #1e293b); }
    </style>
  </head>
  <body class="bg-stone-50 text-slate-900 font-sans">
    <main class="max-w-5xl mx-auto px-6 py-12 space-y-12">
      <header>...</header>
      <section id="candidates" class="space-y-10">...</section>
      <section id="top-recommendation">...</section>
    </main>
  </body>
</html>
```

## Header

Repo/scope name, date, and a compact legend. Include the scope sentence and the spec/ADR constraints that bound the proposal. No introduction paragraph — straight into candidates.

**Legend:** solid box = module/role · dashed line = seam interface · red arrow = boundary violation or leakage (shell constructs adapter, calculation does I/O, platform hardcodes one domain/tenant, duplicated lifecycle/binding) · dark box = deep module/adapter · role labels = Data, Calculation, Shell, Orchestrator, Entrypoint, Seam, Adapter.

Keep role labels schematic (`text-xs uppercase tracking-wider`), not UI chrome.

## Candidate card

The diagrams carry the weight. Prose is sparse, plain, and uses the skill vocabulary precisely without ceremony.

Each candidate is one `<article>`:

- **Title**: short, names the slice or deepening (e.g. "Extract the selection calculation from the ingestion shell", "Split the RecordStore seam from its adapters").
- **Badge row**: recommendation strength (`Strong` = emerald, `Worth exploring` = amber, `Speculative` = slate), plus dependency category (`in-process`, `local-substitutable`, `remote-owned ports & adapters`, `true external`).
- **Files**: monospaced list (`font-mono text-sm`) of modules/files involved.
- **Before / After diagram**: the centrepiece, side by side. Show the current role map and the target role map, with seams/adapters separated and injection pinned at the entrypoint/test harness.
- **Problem**: one sentence. What hurts.
- **Solution**: one sentence. What changes.
- **Target roles / interface**: short bullets naming only the candidate role, seam shape, injection point, failure-mode ownership (calculation/policy vs adapter vs shell/orchestrator), and any declarative binding shape. Do **not** settle final interfaces before the user picks a candidate.
- **Test plan**: one short line — unit/contract for calculations, behavior—seam for adapters, behavior—shell/job for shells, pipeline e2e for orchestrator, boundary AST test; delete obsolete shallow-module tests.
- **Wins**: bullets, ≤6 words each, in glossary terms: locality, leverage, tests, readability (e.g. "Locality: retry rule lives once", "Tests hit one interface", "Shell no longer wires adapters").
- **ADR callout** (if applicable): one line in an amber-tinted box — "Contradicts ADR-XXXX, worth reopening because…" (only when friction is real; never list every theoretical refactor an ADR forbids).

No paragraphs of explanation. If a diagram needs a paragraph to be understood, redraw the diagram.

## Diagram patterns

Pick the pattern that fits each candidate; mix them so the report does not look repetitive.

### Mermaid graph — role map / dependency flow

Use for dependency/role violations and target flow. Colour role nodes and leakage edges with `classDef`:

```html
<div class="rounded-lg border border-slate-200 bg-white p-4">
  <pre class="mermaid">
    flowchart LR
      E[Entrypoint] --> S[Shell: ingest]
      S --> C[Calculation: validate]
      S --> R[Seam: RecordStore]
      S -.leak.-> A[Concrete adapter constructed inside shell]
      A --> DB[(Database)]
      classDef leak stroke:#dc2626,stroke-width:2px;
      class A leak
  </pre>
</div>
```

Show **before** (shell constructs/imports adapter, calculation does I/O, duplicated lifecycle/binding, hardcoded domain default) and **after** (entrypoint wires adapter, shell depends on seam + calculation, calculation pure).

### Entrypoint wiring — hand-built boxes and arrows

The "after" often needs an editorial shape Mermaid will not show: an outer **entrypoint/test harness** box that constructs the **adapter** and injects it as a **seam** into the **orchestrator → shells**, with **calculations** below. Use bordered `<div>`s and inline SVG arrows over a relative container; grey the internals of a deep module while keeping its small interface visible.

### Cross-section — layered shallowness

Stack horizontal bands (`h-12 border-l-4`) to show a call passing through too many thin layers. Before: many thin shells/adapters doing setup and forwarding. After: one thick band labelled with the consolidated responsibility (one orchestrator/shared shell owning lifecycle, one seam + adapters).

### Mass diagram — interface vs implementation

Two rectangles per module: one for interface surface, one for implementation. Before: interface nearly as tall as implementation (shallow). After: interface short, implementation tall (deep) — or show the calculation deep module with one small public function and internal helpers faded below.

### Call-graph collapse

Before: a tree of function calls rendered as nested boxes with logic scattered through shells/adapters. After: the same tree collapsed into one deep module/calculation with now-internal calls faded inside it.

### Seam extraction / injection

Split wells/aquariums: before, one box contains interface + concrete I/O + shell; after, three boxes: **Seam** (interface only), **Adapter** (concrete I/O), **Shell** (receives seam). Draw the **Entrypoint/Test harness** outside them choosing the adapter; mark the old combined box red/leaky. Show "production adapter + injected test/local adapter = two adapters = real seam".

## Style guidance

- Lean editorial, not corporate-dashboard. Generous whitespace; serif optional for headings (`font-serif` pairs well with stone/slate).
- Colour sparingly: one accent (emerald or indigo), red for leakage/violations, amber for warnings/ADR callouts.
- Keep diagrams ~320px tall so before/after sits comfortably side by side without scrolling.
- Use shared role labels (`Data`, `Calculation`, `Shell`, `Orchestrator`, `Entrypoint`, `Seam`, `Adapter`) and schematic typography inside diagrams.
- The only scripts are the Tailwind CDN and Mermaid ESM import. The report is otherwise static: no app code, no interactivity beyond Mermaid's own rendering.
- Do not put final interface signatures in the report; map roles, seams, injection points, candidate solutions, and slice order.

## Top recommendation section

One larger card: candidate name, one sentence on why it should be tackled first, and an anchor link to its card. Include the recommended vertical-slice order when several candidates are interdependent.

## Tone

Plain English, concise, but the architectural nouns and verbs come straight from the skill: **Data, Calculation, Shell, Orchestrator, Entrypoint, Seam, Adapter**, plus module, interface, implementation, depth, deep, shallow, deletion test, locality, leverage.

**Use exactly:** data, calculation, shell, orchestrator, entrypoint, seam, adapter, module, interface, implementation, depth, deep, shallow, deletion test, locality, leverage.

**Never substitute:** component, service, unit (for module) · API, signature (for interface) · boundary (for seam) · layer, wrapper (for module when you mean module).

**Phrasings that fit the style:**

- "Ingestion shell is shallow: interface nearly matches the implementation."
- "The shell constructs the adapter — entrypoint wiring leaks inward."
- "Extract the selection calculation; shell keeps only ordering and writes."
- "Two adapters justify the seam: production + injected test/local adapter."
- "Deletion test: complexity reappears across three callers — keep the deep module."

**Wins bullets** name the gain in glossary terms: *"locality: comparison rule lives once"*, *"leverage: one interface, N call sites"*, *"readability: entrypoint is the only wiring point"*, *"tests: calculations hit unit altitude"*. Avoid vague *"cleaner code"* or *"easier to maintain"*.

No hedging, no throat-clearing, no "it's worth noting that…". If a sentence could be a bullet, make it a bullet. If a bullet could be cut, cut it. If a term isn't in the skill vocabulary, reach for one that is before inventing a new one.
