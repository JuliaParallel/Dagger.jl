# Allocations

Does the code minimize allocations wherever possible?

## Establish

1. **Where the changed code sits.** Steady-state paths (scheduling, planning, argument moves, task
   teardown, Datadeps bookkeeping) run per task or per argument. One-time setup paths do not matter much.
   Classify every changed function.
2. **New allocation sites on steady-state paths.** Fresh `Vector` / `Dict` / `Set`, `collect`, `map` and
   `filter` producing arrays, closures that capture variables, splatting, string building, boxed
   variables, abstractly typed fields, tuples of non-isbits values that escape.
3. **Measured effect.** Allocation counts and bytes before and after, where a measurement exists.
4. **Whether each new allocation is avoidable**: with an existing pool or scratch buffer, a plain loop, or
   by hoisting.

## Read the evidence

- `/tests/allocation_bounds_changed`: `test/allocations.jl` enforces upper bounds on scheduling overhead.
  If this PR edits those bounds, that is the headline: which bounds moved, by how much, and is the shift
  intentional and explained?
- `/external/benchmarks`: entries whose `metric` is an allocation count or bytes.
- `/external/allocations`, when attached: your own counts, as `{"base": [...], "head": [...]}` (one
  such pair per quantity, nested by name if there are several, e.g.
  `{"spawn": {"base": [51, 51], "head": [173, 173]}}`; each side a number or a non-empty list of numbers);
  no other shape can support a `pass`. README's "Measurements a pass can rest on" has the full rules.
- Flags `hot-path-container`, `untyped-container`, `host-materialization`.

## Verdicts

- **pass**: measured allocations are flat or lower (cite the benchmark or the unchanged, passing
  allocation suite), and you found no avoidable new site on a steady-state path.
- **concern**: an avoidable allocation on a steady-state path that the measurements do not penalize yet;
  or allocation bounds loosened with a plausible but unmeasured explanation.
- **fail**: bounds in `test/allocations.jl` loosened to make a regression pass; or a per-task or
  per-argument allocation added with no need.
- **na**: no steady-state path changed: the changed code runs only once (precompile, a user's startup
  call), or only after a failure has already happened. Say which, with a traced claim.
- **unverified**: steady-state code changed and no allocation measurement is available. (`pass` always
  needs a measurement; when nothing steady-state changed, the answer is `na`, not an unmeasured `pass`.)

## Dagger-specific

- Prefer reuse: `@reusable_vector`, pools, scratch buffers on long-lived state, plain loops over closure
  pipelines (AGENTS.md lesson 3). Reusable scratch macros must return their declared container types
  (lesson 40).
- Measure properly: deep warmup, `GC.gc()`, compare `Base.gc_num()` deltas over several runs, take the
  minimum, and cite the numbers in the commit message (lesson 4).
- `test/allocations.jl` only measures scheduling overhead while every task really is pinned; a scheduler
  change can show up there as a spurious 5x "regression" (lesson 14). Know which you are looking at.
- BenchmarkTools sees only the driver process's allocations (lesson 37); a distributed allocation
  regression can hide on workers.
- Even a typed `findmin(::Dict)` can box its result in a loop (lesson 47); a dynamic candidate scan can box
  an unused argument (lesson 65). Gate diagnostic work at the call site, not inside the logger (lesson 39).

## Not this category

Whether a container's element type is concrete is *Type-stable*; the two often share a root cause, report
it under both.
