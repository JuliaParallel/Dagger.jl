# Applicable

Is the change beneficial for many or all algorithms and data structures within Dagger and the
Dagger-connected ecosystem?

## Establish

1. **Who benefits today.** List the subsystems whose behavior or performance this change improves, by
   tracing callers of the changed code: task spawning, the scheduler, Datadeps, `DArray` and its linear
   algebra, sparse arrays, stencils, streaming, file I/O, checkpointing, logging, the GPU and MPI paths,
   `lib/` packages.
2. **Who could benefit but does not.** The same idea applied in one place when it fits several: an
   optimization wired into Cholesky that LU and QR need too; a Datadeps improvement that plain
   `Dagger.@spawn` users cannot reach; a `DArray` fast path that skips sparse or GPU tiles.
3. **Where the change sits.** A mechanism placed at the framework level (scheduler, Datadeps, memory
   spaces, array partitioning) serves every algorithm built on it. The same mechanism placed inside one
   algorithm serves one. Is this change at the lowest level where it is correct?
4. **Who pays.** Subsystems that gain nothing but take on cost: extra work per task, extra state, extra
   options to understand.

## Read the evidence

- `/diff/by_area` and `/diff/files`: which subsystems the change touches. A change confined to one file
  under `src/array/` that describes itself as general is worth a second look.
- Trace callers yourself (`grep` for the changed functions); this category is mostly traced.

## Verdicts

- **pass**: the change sits at the level where every subsystem that can use it does, and you name them
  with citations to the call sites; or it is a targeted fix whose narrowness is the point.
- **concern**: correct and useful, but special-cased to one algorithm or data structure when a sibling
  needs the same thing; say which sibling and what generalizing would take.
- **fail**: a general problem solved in one place in a way that the other places cannot reuse, so the
  next algorithm will need its own copy; or a change whose cost lands on every user for the benefit of
  one case.
- **na**: no functional change.

## Dagger-specific

- Capabilities belong in the framework when they can live there. Automatic behaviors (tile sizing,
  precision selection, algorithm selection, placement) should be available to any algorithm expressed as
  a task graph, not baked into one factorization.
- The benchmark suites (`array`, `linalg`, `sparse`, `stencil`, `dtable`) are a rough census of what the
  ecosystem runs; a change that claims broad benefit should move more than one of them, or explain why
  not.
- A feature only reachable from the `DArray` API is unavailable to users who build their own task graphs
  with `Dagger.@spawn` and `spawn_datadeps`.

## Not this category

Whether the change was needed at all is *Necessity*. Whether outside packages can extend it is
*Extensible*.
