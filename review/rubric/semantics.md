# Semantics

Does the change break from user-facing semantics, and if so, are the new semantics self-consistent and an
improvement over the old ones?

"Semantics" is what a user can observe and rely on: what a call returns, what it mutates, when work runs,
where data lives afterwards, what order effects happen in, what errors surface and where, and what the
defaults are. A change can keep every signature intact (see *Compatible*) and still change all of these.

## Establish

1. **Every observable change, as before → after.** One line each. Include changed defaults, changed return
   types or containers, laziness or eagerness, copy versus alias, ordering and determinism guarantees,
   error type and timing, and anything that now depends on processor, scope or acceleration when it did
   not before.
2. **For each: intended or accidental?** Intended changes are described in the PR, docs or tests.
   Accidental ones are the dangerous kind; say so.
3. **Self-consistency.** Does the new rule hold everywhere the old one did? Check the same operation
   across: `Dagger.@spawn` / `spawn_datadeps` / `DArray` / streaming; local threads / Distributed workers /
   MPI; CPU / GPU. A rule that holds on one path and not its siblings is inconsistent.
4. **Improvement.** Is the new behavior easier to state, less surprising, or more general than the old?
   Write both rules out. If the new one needs more words or more exceptions, it is not an improvement.

## Read the evidence

- `/tests/assertions/removed_lines`: each removed or rewritten assertion is behavior that used to be
  guaranteed. Account for every one.
- `/api/changed`: a changed default value shows up as a changed signature.
- `/api/struct_fields_changed`: new fields on `Options` and friends usually mean new user-visible knobs.
- `/docs/docstrings_changed`, `/docs/manual_pages_changed`: where the author documented new behavior. A
  semantic change with neither is undocumented by definition.
- `test-weakened` / `test-commented-out` flags: behavior that stopped holding.

## Verdicts

- **pass**: no observable change (trace why: internal only, behind unchanged tests); or every change is
  intended, consistent across the paths in (3), an improvement, and written down.
- **concern**: an intended change that is inconsistent on some path, or undocumented, or whose improvement
  is arguable. Cite the path where it differs.
- **fail**: an accidental observable change; or new semantics that contradict themselves or the manual;
  or semantics strictly worse than before.
- **na**: the change touches no code a user can reach (CI, benchmarks, comments).

## Dagger-specific

- Datadeps aliasing and `In` / `Out` / `InOut` / `Deps` determine what users may assume about ordering and
  mutation. Any change to which accesses are considered overlapping is a semantic change even when all
  tests pass.
- Option propagation is explicit. A change that makes an option leak into, or stop reaching, child tasks
  changes semantics for every nested `Dagger.with_options` user (AGENTS.md lesson 7).
- `fetch`, `collect` and `similar` on a `DArray` have expectations about when tiles are fetched and where
  the result lives (AGENTS.md lesson 24). Moving work from lazy to eager or host to device is observable.
- Scope semantics: `scope`, `compute_scope`, `result_scope` each mean something distinct; a change that
  conflates two of them is a semantic break.

## Not this category

Whether *existing code keeps working* is *Compatible*. Here the question is whether the new meaning is
right. Report a change under both when both apply.
