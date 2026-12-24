---
name: grill-chunks
description: Break a long grilling session into bounded chunks, pausing for human thinking between them.
disable-model-invocation: true
---

# Grill in Chunks

Run a long grilling session as a sequence of **bounded chunks**. A chunk is one
decision area a person can hold in their head at once. You own chunk scope,
sequencing, the **carry-forward**, and the **pause**; the grilling itself belongs
to `grill-with-docs`.

## Process

1. **Plan the chunks.** Restate the effort in one sentence, then split it into
   numbered chunks — `Chunk 1 — <topic>`, `Chunk 2 — <topic>`, … — one coherent
   decision area each. Show the list and ask the user to confirm or reorder it
   before chunk 1 starts. Done when every area the user wants to sharpen sits in
   exactly one chunk and the user has approved the sequence.

2. **Grill one chunk.** Hand the chunk to `grill-with-docs`: call the Skill tool
   for `grill-with-docs`, scoped to this chunk's topic and carrying the previous
   chunk's carry-forward. The questions, glossary entries, and ADRs come from
   that skill. Done when this chunk's topic is grilled to the user's
   satisfaction, or the user stops it.

3. **Carry forward.** End the chunk with a short carry-forward:
   - **Decisions** — what this chunk settled.
   - **Open questions** — what remains unresolved, and where it belongs.
   - **Terms** — glossary terms resolved or changed in this chunk.

   Keep it to a few lines and point to the docs `grill-with-docs` wrote for
   detail. Done when all three headings are present and every decision, open
   question, and term from this chunk is listed.

4. **Pause.** Stop after the carry-forward and hand the turn back to the human.
   Say plainly that you are pausing before the next chunk and name it, then wait
   for the human to continue. Done when the turn ends at the pause — no question
   from the next chunk and no new `grill-with-docs` call until the human says to
   go on.

Repeat steps 2–4 for each remaining chunk. After the final chunk, end with its
carry-forward and tell the human the session is complete.
