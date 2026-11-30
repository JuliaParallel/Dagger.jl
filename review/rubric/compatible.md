# Compatible

Do the changes break existing users or applications?

## Establish

1. **Public surface removed or changed.** "Public" here is wider than `export`: most of Dagger's API is
   used qualified (`Dagger.@spawn`, `Dagger.with_options`), so treat as public anything exported, listed in
   a manual `@docs` block, shown in `docs/src`, or used by `lib/` and the extensions.
2. **For each removal or signature change:** is the old call still accepted (extra method, default
   argument, deprecation)? If not, what does a user see: `MethodError`, a different result, a hang?
3. **Extension-author surface.** Users extend Dagger by adding methods (`move`, `iscompatible`,
   `default_enabled`, `execute!`, `memory_space`, aliasing hooks, scheduler and queue types). A changed
   arity or argument type on a function that outside code *adds methods to* silently orphans those
   methods. Check every changed generic for this, public or not.
4. **Layout and serialization.** Changed struct fields matter when instances cross process boundaries,
   are checkpointed or cached to disk, or are constructed positionally by users.
5. **Environment.** Compat bounds, Julia version support, new hard dependencies, weakdep and extension
   trigger changes.

## Read the evidence

- `/api/removed`, `/api/changed` with `public: true` are the primary list; `/api/exports_removed`,
  `/api/manual_api_removed` likewise. The scan is static and lexical: confirm each entry in the code, and
  search for callers before calling something unused.
- `/api/struct_fields_changed`.
- `/project`: compat and dependency changes.
- `/tests/assertions/removed_lines`: a removed assertion on a public call often marks a break.

## Verdicts

- **pass**: no public or extension-author surface removed or changed (cite `/api`), or every such change
  keeps old call sites working and you traced how.
- **concern**: a break that is deliberate, narrow and announced (deprecation, changelog, version bump per
  `/project/version`), or a break in surface that is public only by habit.
- **fail**: an unannounced break of exported or documented API; a silently orphaned extension method; a
  compat narrowing that excludes currently supported versions without need.
- **na**: nothing under `src/`, `ext/`, `lib/` or `Project.toml` changed.

## Dagger-specific

- CI covers Julia 1.10, 1.11, 1.12, current, pre and nightly. Code that uses a newer-only feature must be
  version-gated (AGENTS.md lesson 7 has an example: `task.scope` exists on 1.11+ only).
- Do not widen a compat bound to satisfy a downstream pin when the code needs the newer version
  (AGENTS.md lesson 18, DataStructures 0.19).
- Extensions must not reach into each other, and adding a package to an extension's trigger list makes
  that extension refuse to load without it (AGENTS.md lesson 17). Both are compatibility breaks for users
  who load one backend and not the other.
- `lib/DaggerWebDash` and `lib/TimespanLogging` are in-repo dependents; a change to anything they call is
  a break you can verify here.

## Not this category

Whether new behavior is *better* is *Semantics*. Whether a new API can be extended is *Extensible*.
