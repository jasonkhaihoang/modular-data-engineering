---
name: implement
description: "Implement a piece of work based on a spec or set of tickets."
disable-model-invocation: true
---

Implement the work described by the user in the spec or tickets.

If the user passes a ticket reference, fetch it (and its spec, if any) from the issue tracker and state its title before starting. If the reference is ambiguous, ask. Read the spec's `coverage/` verification plan — its `TC-N` test cases and other verification items are the agreed expectations.

Call the Skill tool with "tdd" where possible, at pre-agreed seams, to write tests from the agreed `TC-N`. Run the non-test verification items in coverage too; if a gap appears, return to the spec/coverage gate rather than inventing an expectation.

Run typechecking regularly, single test files regularly, and the full test suite once at the end.

Once done, commit your work to the current branch.

Then call the Skill tool with "code-review" to review the work. Commit any fixes on top.
