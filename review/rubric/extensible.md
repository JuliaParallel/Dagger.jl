# Extensible

Can the behavior of the code or system be modified by users from outside Dagger's codebase, via multiple
dispatch?

## Establish

1. **The decisions this change makes.** Every place new code chooses between behaviors: which processor,
   which algorithm, which block size, which transfer method, which scheduling policy, which fallback.
2. **How each decision is made.** By dispatch on a type a user can subtype or a function a user can add a
   method to? Or by `if x isa Concrete`, a hard-coded list, a `Symbol` compared in a chain of `if`s, a
   closure, a `const` table, or a private function called by name?
3. **Could an outside package change it?** Concretely: write the two or three lines a third-party package
   would need to add its own processor, array type, memory space, scheduler or preconditioner to this new
   code path. If that requires editing Dagger or committing type piracy, it is not extensible.
4. **Is the hook well-defined?** A function others extend needs a stated contract (arguments, return,
   when it is called) and a fallback method that says what happens by default.

## Read the evidence

- `/api/extension_points_added`: new abstract types and zero-method generic declarations; the hooks this
  change adds. Check each has a docstring stating its contract.
- `/api/added`: new methods on existing hooks (`move`, `move!`, `iscompatible`, `default_enabled`,
  `execute!`, `memory_space`, `aliasing`, …) are extension *use*; new standalone functions with `_`
  prefixes are internals.
- `/api/changed`: a changed signature on an existing hook orphans outside methods (also *Compatible*).
- Flags `concrete-processor-check`, `extension-reaches-into-extension`.

## Verdicts

- **pass**: every behavior a user could reasonably want to alter is reachable by dispatch, and you cite
  the hook for each; or the change adds no decisions at all (pure fix inside one method).
- **concern**: a decision is hard-coded but narrow, or a hook exists without a documented contract.
- **fail**: new behavior that outside code will predictably need to alter (new backend, new array type,
  new policy) is closed: concrete-type branches, private tables, or logic only an in-repo extension can
  reach.
- **na**: no decisions in changed code (docs, tests, CI).

## Dagger-specific

- The established extension surfaces are subtypes of `Processor`, `MemorySpace`, `AbstractScope`,
  `Acceleration`, `AbstractBlocks`, `AbstractTaskQueue`, `DataDepsScheduler`, `AbstractAliasing` and
  `AbstractDaggerPreconditioner`, plus the documented processor functions (`execute!`, `iscompatible`,
  `default_enabled`, `get_processors`, `get_parent`, `move`). New behavior should hang off one of these
  or justify a new one.
- Dagger's own extensions in `ext/` are the test of the surface: if `ext/CUDAExt.jl` needs a private
  Dagger function to do something, a third-party backend cannot do it at all.
- Hooks with ambiguous arities are a trap for extenders: every GPU extension already claims the
  4-argument `move!` for its space, so a new container method there is ambiguous with all of them; the
  5-argument `dep_mod` form is the safe one (AGENTS.md lesson 16).

## Not this category

Whether Dagger's *own* backends share code is *Genericity*. Whether they work is *Heterogeneity*.
