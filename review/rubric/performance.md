# Performance

How fast do the affected algorithms run on the various processors, before and after?

## Establish

1. **What is on the changed path.** Name the operations whose runtime this change can affect, and how
   often the changed code runs: once per session, per `DArray` operation, per task, per argument, per
   element.
2. **Measured effect.** From `/external/benchmarks`: which benchmarks regressed, improved, stayed within
   noise, or were inconclusive. Report ratios, and say which processor and topology each number is for.
3. **Coverage of the measurement.** Do the benchmarks that ran actually execute the changed lines? A
   clean benchmark table for a suite that never reaches the change is not evidence.
4. **Unmeasured processors.** State which of CPU threads, Distributed, MPI and each GPU vendor have a
   number and which do not.

## Read the evidence

- `/external/benchmarks` is `benchmark/ci.jl`'s `summary.json` when attached: `regressions`,
  `improvements`, `within_noise`, `insufficient`, each a list of `{name, metric, ratio}`, with the
  thresholds used. `insufficient` means too few samples; it is not "no change".
- Your own measurements, when you make them, go under `benchmarks/` as base/head samples, exactly:
  `{"base": [41.2, 40.8, 41.5], "head": [38.9, 39.3, 39.0]}` (each a number or a non-empty list of
  numbers, same unit; other keys such as `"unit": "s"` are ignored), or several such objects under names
  (`{"precompile": {...}, "first_spawn": {...}}`). `R attach benchmarks/<name>=file.json`; README's
  "Measurements a pass can rest on" has the full rules. No other shape can support a `pass`.
- `/tests/benchmark_files_changed`: a change to the benchmark harness in the same PR as a performance
  claim needs its own scrutiny.
- Flags `yield-wait`, `serial-remote-call`, `dynamic-eval`, `allowscalar` mark constructs with known
  performance cliffs.

## Verdicts

- **pass**: benchmarks that exercise the changed path show no regression beyond threshold on any measured
  configuration, and you name the configurations.
- **concern**: a regression within a tolerable band, or in a secondary configuration, or an improvement
  claimed in the PR that the numbers do not show; or a real cliff on a path with no benchmark.
- **fail**: a confirmed regression beyond threshold on a path users run, with no offsetting justification.
- **na**: the change cannot affect run time: docs, comments or tests only, or code that runs only when
  Dagger precompiles, or only after a failure has already happened (say which, with a traced claim). A
  change to precompile workloads or load time is *not* `na`: its cost is precompile time and time to first
  use, so measure those (base and head, several runs each) and attach them under `benchmarks/` as
  `{"base": [seconds, ...], "head": [seconds, ...]}` (`R attach benchmarks/precompile=times.json`), where
  a `pass` can cite them. A measurement of any other shape, or an empty suite, cannot support a `pass`.
  Also `na`: you *measured* that none of the benchmark workloads executes the changed code (for example
  a call counter or instrumented run over each workload the CI suites run), name the workloads you
  instrumented, and attach the result. A benchmark that never runs the change cannot show its cost, so
  its red or green rows are not evidence either way; say so, and flag any user path the change does run
  that no benchmark covers as a `concern` instead.
- **unverified**: no benchmark comparison was attached, or the attached benchmarks were not checked to
  reach the changed code. This is the expected verdict for most local reviews; say which suite would
  settle it.

## Dagger-specific

- Thresholds live in `benchmark/ci.jl` (time, allocation and noise tolerance) and are recorded in the
  summary; use those, do not invent your own.
- A timing verdict needs real sample counts and independent confirmation; a missing spread is not
  evidence of a repeatable change (AGENTS.md lessons 52, 54).
- Tile size matters as much as N: a data-movement change can win at one block size and lose at another.
  Check both regimes when the change touches transfer or halo code (see the comments on
  `BENCHMARK_BLOCKSIZE` in `.github/workflows/CI.yml`).
- An empty benchmark suite is a failure, not a pass (AGENTS.md lesson 32). Benchmark fixtures must be
  fully awaited before timing (lesson 30).
- A BLAS or library method that *accepts* GPU arrays is not necessarily running on the GPU
  (AGENTS.md lesson 48).
- GPU benchmarks only run on request (`benchmarks` label or `[run benchmarks]`); their absence is normal
  and must be reported as unmeasured, not as fine.

## Not this category

Allocation counts are *Allocations*. Behavior as problem size and worker count grow is *Scalable*.
