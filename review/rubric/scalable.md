# Scalable

Will the change work well at both small and large scales, from laptop to supercomputer?

## Establish

For each quantity below, state how the changed code's time, memory and message count grow with it:

- **T**: tasks in the graph. **A**: arguments per task. **C**: chunks or tiles per array.
- **W**: workers or MPI ranks. **P**: processors per worker (threads, GPUs).
- **N**: problem size, where the change touches numerical kernels.

1. **Asymptotics.** Anything worse than linear in T, C or W on a steady-state path needs a reason. Look
   for nested loops over tasks or chunks, linear scans inside per-task code, rebuilding a structure per
   task, sorting per step.
2. **Central bottlenecks.** Work, state or locks that live on one process (the driver, rank 0, the
   scheduler task) and grow with W or T. Round trips to a single process per task. Collections on the
   driver sized by the whole problem.
3. **Communication.** Messages per task and bytes per message. Broadcasts to all workers. Blocking
   remote calls in a loop. Anything that serializes whole arrays where a reference would do.
4. **The small end.** Fixed overhead added to every task or every call matters most when T is small and
   tasks are short: a laptop running a 4-tile problem must not pay for supercomputer machinery.
   Thresholds and heuristics tuned at one scale must not misfire at the other.
5. **Memory.** Peak memory on the driver and per worker; anything retained for the lifetime of the
   session; buffers sized by W or C.

## Read the evidence

- `/external/benchmarks`: when the suite ran at more than one scale or block size, compare how ratios
  change between them. A flat result at one small scale says nothing about the large end.
- Flags `serial-remote-call`, `raw-julia-task`, `yield-wait`, `nworkers-gate`, `myid-is-one`.

## Verdicts

- **pass**: growth in every relevant quantity is linear or better with no new central bottleneck, you cite
  the loops and data structures that show it, and fixed overhead at the small end is negligible or
  measured.
- **concern**: a superlinear term or central structure that is harmless at tested sizes but has no bound;
  or overhead at the small end that is plausible but unmeasured.
- **fail**: a per-task or per-chunk cost that grows with W, T or C; a new driver-side structure
  proportional to the whole problem; a blocking fan-out to all workers on a hot path.
- **na**: no runtime code changed.

## Dagger-specific

- The scheduler's per-task work must stay constant-time: a per-candidate term folded into a shared
  scalar, or a candidate scan per task, changes complexity quietly (AGENTS.md lessons 15, 65).
- Broadcast delivery must wake only its own consumers (lesson 43); one shared wakeup scales with the
  number of waiters.
- Task-pool capacity is not a reason to create every slot upfront (lesson 45).
- Synchronous and asynchronous submission need different batch sizes (lesson 33): batching tuned for one
  mode can stall or flood the other.
- Never wait by spinning on `yield()` (lesson 12): it deadlocks when every thread does it, which is a
  scale-dependent failure.
- CI benchmarks run at N of a few hundred to a thousand on a 4-vCPU runner. They cannot show large-scale
  behavior; say what you traced instead.

## Not this category

Single-configuration speed is *Performance*. Whether it runs at all on MPI or GPU is *Heterogeneity*.
