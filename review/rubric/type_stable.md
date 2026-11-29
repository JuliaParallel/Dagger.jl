# Type-stable

Is the code type-stable where that is possible and desirable?

## Establish

1. **Which changed code is meant to be stable.** Dagger deliberately has both kinds of path: typed kernel
   execution and argument moves, and dynamically typed planning. Say which side each changed function is
   on.
2. **Instabilities introduced on stable paths.** Locals reassigned to a different type, containers
   without concrete element types, abstractly typed struct fields read in hot code, return types that
   depend on values, captured-and-reassigned variables (`Core.Box`), `Union`s wider than two or three
   concrete members, dynamic dispatch inside loops.
3. **Specialization forced on dynamic paths.** The opposite error: making the planner specialize per
   signature causes compile-time blowup and tuple re-boxing.
4. **Barriers.** Where the two meet, is there a function barrier so each side stays what it is?

## Read the evidence

- `/external/inference`, when attached: dynamic-dispatch counts or JET reports before and after.
- `/external/benchmarks`: a compile-latency or allocation jump with flat runtime often indicates lost
  inference.
- Flags `untyped-container`, `nospecialize`, `dynamic-eval`.
- Tests: new `@inferred` assertions count as measured evidence for the calls they cover.

## Verdicts

- **pass**: every changed function on a stable path infers concretely, shown by an attached inference
  report, by `@inferred` tests, or by a trace of the types through the changed lines (cite them); and
  nothing dynamic was forced to specialize.
- **concern**: an instability on a warm but not hot path, or an unnecessary `@nospecialize`, or a missing
  barrier.
- **fail**: an instability introduced on a per-task, per-argument or per-element path.
- **na**: no executable code changed.
- **unverified**: the types cannot be established by reading (generated code, heavy macro use) and no
  inference report is attached.

## Dagger-specific

- Check that hot-path locals infer concretely, that captured variables are not boxed, and that containers
  have concrete element types (AGENTS.md lesson 5).
- `@nospecialize` only where the value is stored, passed through, or checked with runtime `isa`; never
  where its type feeds later dispatch or arithmetic (lesson 6).
- Keep type-stable and type-unstable paths at the right stability level, separated by a function barrier
  (lesson 13).
- Reassigning a local to a value of a different type deoptimizes the whole function (lesson 21).
- Tracing types by reading is legitimate here, but be explicit: cite the line where each type is fixed,
  and say `inferred` for anything you did not trace.

## Not this category

The allocation cost of an instability is *Allocations*; the runtime cost is *Performance*.
