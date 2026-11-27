# Documented

Is the change documented in docstrings and/or the manual, as appropriate?

## Establish

1. **New public names.** Every new exported, `public` or manual-listed function, type and macro needs a
   docstring that states what it does, its arguments and its return value.
2. **New extension hooks.** Every new abstract type or generic function meant to be extended needs its
   contract written down: who calls it, with what, what it must return, what the fallback does.
3. **Changed behavior.** If *Semantics* found an observable change, the docstring and the manual page
   that describe the old behavior must now describe the new one. Find the old text and check it.
4. **New user-facing features.** A feature a user must know about to use (a new option, a new backend
   capability, a new `DArray` operation) belongs in `docs/src/`, on the relevant page, with an example.
5. **Non-obvious internals.** Invariants, lifecycle rules and performance cliffs discovered while making
   the change belong in a comment at the code and, when hard-won, as a lesson in `AGENTS.md`.
6. **Accuracy.** Read the docstrings and manual text the change adds. Do they match what the code does?
   A wrong docstring is worse than none.

## Read the evidence

- `/docs/new_public_without_docstring`: the primary list. The scan is lexical; a docstring attached in an
  unusual way can be missed, so confirm each entry.
- `/docs/new_public_not_in_manual`: public names that appear nowhere under `docs/`.
- `/docs/docstrings_changed`, `/docs/manual_pages_changed`: what the author did document.
- `/docs/new_internal_without_docstring`: informational; internal helpers do not all need docstrings.
- `/api/extension_points_added`: each carries `has_doc`.

## Verdicts

- **pass**: no new public names or hooks lack a docstring (cite `/docs`), changed behavior is reflected
  where it was described, and the text you read is accurate.
- **concern**: docstrings present but thin or missing an example; a user-facing feature documented only in
  a docstring; an internal invariant left unexplained.
- **fail**: a new public name or hook with no docstring; changed behavior with stale documentation left in
  place; documentation that contradicts the code.
- **na**: nothing user-visible or structurally new (pure internal fix, CI, tests).

## Dagger-specific

- The API reference is assembled from `@docs` blocks in `docs/src/api-dagger/functions.md` and
  `types.md`; a new public function with a docstring still does not appear in the manual until it is
  listed there.
- Topic pages live in `docs/src/` (`datadeps.md`, `darray.md`, `gpu.md`, `mpi.md`, `processors.md`,
  `scopes.md`, `streaming.md`, …). New behavior in one of these areas should update its page.
- AGENTS.md lesson 1 asks that hard-won truths be recorded there. If the PR description or commits
  describe a subtle discovery that is not in a comment or a lesson, say so.

## Not this category

Commit-message quality is *Necessity*. Whether the documented behavior is *good* is *Semantics*.
