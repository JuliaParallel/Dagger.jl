# Tuning application allocations

`Dagger.autotune` benchmarks application code repeatedly to learn block sizes
and tile placement for the allocations it encounters. Train on representative
portions of your application, then enable the learned choices for the full run:

```julia
using Dagger

function workload(n)
    A = ones(AutoBlocks(), n, n)
    return A * A
end

if get(ENV, "TUNE_APP", "0") == "1"
    result = Dagger.autotune(workload, 1024;
        strategy=:random, trials=32, samples=3, teardown=n -> GC.gc())
end
Dagger.autotune!(true)
C = workload(1024)
wait(C)
```

Run the script once with `TUNE_APP=1` to train. Later runs restore the saved
choices without repeating the benchmark or editing the application source.

Training awaits Dagger tasks submitted by the benchmark, even when its result
is discarded. Other asynchronous work, including independently created Julia
tasks or backend operations outside Dagger, must be synchronized by the
benchmark. The reported costs are seconds; `result.best_cost` is the best
median runtime and `result.costs` contains one median per configuration.
`result.best_choices` reports the candidate indices of the winning configuration.

Each invocation calls `setup(args...)`, runs and awaits `f(args...)`, and calls
`teardown(args...)`. Setup and teardown are outside the timer. Both also run
for untimed warmups. Reinitialize mutable inputs in setup when the benchmark
updates them in place; training intentionally repeats your code:

```julia
function update!(input)
    scale = Dagger.autotune_decide((1, 2, 4))
    # Your algorithm uses scale here.
    input .*= scale
end

input = ones(100)
Dagger.autotune(update!, input;
    setup=input -> fill!(input, 1), teardown=input -> GC.gc())
```

Ordinary errors terminate training and propagate after submitted work is
drained and teardown runs. Catch an expected error in your benchmark and
throw `Dagger.AutotuneFailure()` to reject the current configuration instead.
It may also be thrown inside a Dagger task that the benchmark fetches. Only
exceptions escaping the benchmark count: a failed Dagger task whose error the
benchmark handles, or never fetches, is awaited but ignored.
A rejected configuration has infinite cost. Training never commits a failed
configuration and does not automatically enable exploitation.

## Search and call paths

`:grid` enumerates the Cartesian product of the choices discovered along the
executed paths. `:random` samples combinations using the supplied `rng`. By default this is
a copy of the task's default RNG: `Random.seed!` makes training reproducible,
but training does not advance the application's own random stream.
Both have a `trials` limit, a `seconds` budget checked between trials,
`samples` timed invocations per trial, and `warmup` untimed invocations per
configuration. Compilation warmups matter when comparing different layouts.
Grid search stops when the known grid is exhausted; its size grows quickly
with the number of allocations. Random search is the default.

Decisions are traced by sampling the Julia call stack at each allocation or
`autotune_decide` call. Identical paths in loops share a decision. An allocation
in a helper called by two different algorithm chains can have separate learned
choices. Replay recognizes the trained entry function even when it is called
from a different outer function in the real application. This traces decision
paths, rather than instrumenting every Julia branch or instruction. Branches
without a decision and iteration numbers do not create separate sites; supply
`key` to `autotune_decide` when additional semantic context matters.

Block-size choices include the usual heuristic, scaled versions of it, square
or cubic tiles, and stripes along each axis. `block_scales` controls the scaled
heuristic candidates. Supplying explicit tuples with
`block_sizes=[(64,64), (128,128)]` replaces all of these automatic candidates:
exploration is then narrowed to those tuples plus the default heuristic.

Automatic candidates are bounded so that no trial is pathological: a
candidate is dropped if its tiles have fewer than `min_tile_elements` elements
(default 16384, e.g. 128×128, below which per-task overhead dominates a
tile's work) or if it needs more than `max_tiles_per_proc` tiles per processor
(default 64). For example, a 100000×100000 array on four processors no longer
tries 64×64 tiles (2.4 million tiles); its candidates are the default
heuristic, its scaled versions and a stripe along the first axis. The default
heuristic is always kept, and explicit `block_sizes` are not filtered.

Placement choices default to `:arbitrary`, `:cyclicrow`, `:cycliccol`,
`:blockrow`, and `:blockcol`; `assignments` can restrict this list and must
begin with `:arbitrary`. Learned block sizes and placements replay without
repeating these session keywords. Explicit `Blocks(...)` and named
assignments such as `assignment=:cyclicrow` remain fixed. `:arbitrary` means
"no preference", so it is tuned whether it is passed explicitly or used as the
default. Every `autotune` keyword except `rng`, `setup` and `teardown` can also
be set for later sessions with `autotune_configure!` or the `autotune_config`
preference.

A slow trial does not have to run to completion. After trial 1, an
evaluation that takes longer than `deadline_factor` (default 10) times the
default configuration's cost is stopped: Dagger tasks it submitted are
cancelled, its configuration is rejected, and teardown runs as usual. If the
benchmark fails because it was waiting for a cancelled task, that failure is
the rejection, not an error. The first evaluation of each configuration, which
includes compiling it, is held instead to `deadline_factor` times the default
configuration's first evaluation, which included compiling the defaults, and
is always allowed at least `compile_allowance` seconds (default 10). The
latter matters when the application ran before training: its defaults are
then already compiled, while a new configuration (for example, a layout that
places tiles on workers that have not run this code yet) still compiles.
A deadline is never shorter than 10 ms; `deadline_factor=Inf`
disables it. Cancellation is cooperative: a Dagger task that is already
running, and work the benchmark does on its own task, continue until they
finish. Training waits for such tasks, outside the timer, before it runs
teardown and the next evaluation, so a cut-off trial's leftover work does not
compete with later measurements. A task that never finishes therefore stalls
training (a warning is logged after a minute).

## Adopting a result

The best of many noisy measurements is biased low, so even when every choice
costs the same, some non-default configuration usually measures fastest.
Training therefore keeps the default configuration unless the evidence
against it is clear. Trial 1 always measures the defaults (every decision at
its first candidate, which is the usual heuristic for built-in decisions).
The best configuration is adopted only if:

1. its training cost is at most `(1 - margin)` times the default's, and
2. in a separate confirmation round, which alternates `confirm_samples`
   evaluations of the default and of the best configuration (each with its
   complete set of choices), its median is again at most `(1 - margin)` times
   the default's median.

The defaults are `margin=0.05` and `confirm_samples=5`; `confirm_samples=0`
skips the second step. The confirmation round counts against a finite
`seconds` budget: exploration stops early enough to leave time for it,
estimated from the measured costs of the default and of the best configuration
so far, plus the time an evaluation spends in setup and teardown. That time is
held back even when no winner has emerged yet, since one still might. The
budget is checked between trials, so a session can still overrun it by about
one trial or a misestimate. If the default configuration itself was rejected,
any configuration that was not rejected is adopted without confirmation. `result.adopted`
reports the outcome, and `result.confirm_default_cost` and
`result.confirm_best_cost` report the confirmation medians (`NaN` when that
round did not run). When nothing is adopted, the call paths this session
trained replay the defaults, rather than an outdated result from an earlier
session or a choice trained on only part of the path (for example, the same
inner function trained on its own). A session in which every configuration
was rejected, the default included, changes no learned choices.

The complete winning configuration is retained together, because choices at
different allocations can interact. Costs include path tracing during training;
measure a separate warmed application run with exploitation enabled to assess
the improvement. The runnable `benchmark/autotune/applications.jl` compares a
matrix product and a product/broadcast/product chain and checks their results.

In a four-thread CPU run with 1024×1024 Float32 matrices, 24 random trials
and seven warmed validation samples reduced the product's median from
39.84 ms to 20.36 ms (1.96×) and the chain's from 78.32 ms to 47.06 ms
(1.66×). A fresh process restored the saved choices and reversed the timing
order: 1.85× and 1.78× respectively. These are application-specific
measurements. On a single NVIDIA RTX 5060, the same
examples measured 0.99× and 0.90×: the default single-device layout was already
competitive, and tracing still adds overhead to short GPU operations. These
measurements predate the adoption margin and confirmation round described
above, which exist to keep the defaults when a trained configuration is not
clearly faster.

## Replay and persistence

`Dagger.autotune!(true)` only exploits learned choices. Unknown paths, changed
candidate lists for custom decisions, and unseen allocation dimensions use the
usual defaults. `Dagger.autotune!(false)` restores the normal `auto_blocks`
heuristic and arbitrary assignment. Training sessions still explore while the
global flag is disabled. `autotune_configure!(; kwargs...)` sets process-wide
defaults for later sessions.

Learned choices are stored in the active environment's `LocalPreferences.toml`
when Julia exits after training, or immediately with `Dagger.autotune_save!()`.
A process that is precompiling, such as a package's precompile workload that
trains, does not save at exit; call `Dagger.autotune_save!()` there if that is
really intended.
Loading Dagger does not read them. They are restored once per process, on first
use: when `Dagger.autotune!(true)` enables exploitation, at the first replayed
decision, or when saving. Choices learned earlier in the same process take
precedence over restored ones. Enable exploitation explicitly in your main
script.

Saved choices record which Dagger produced them: its version and, for a
registered or `add`ed installation, the tree hash of that installation from the
manifest of the environment Dagger is loaded from. Upgrading Dagger, or
installing a different revision, invalidates them. A `develop`ed checkout has
no tree hash, so editing Dagger's own source does **not** invalidate saved
choices; retrain, or remove the `autotune_data` preference, after changing
Dagger in development. If Dagger's version cannot be determined, nothing is
saved or restored, but tuning within a process still works.

Source fingerprints invalidate a saved choice when a source file on its trained
call path changes. Julia version, CPU, available processors, backend, workload
dimensions, source callsites, and custom candidate lists also participate in
decision identity. REPL and other source-less definitions can be trained in
memory but are not saved. Changes outside the observed call path are not a
general dependency analysis; retrain when application behavior changes.

Preferences can also configure defaults or disable automatic restore. With
`autotune_restore = false`, saved choices are not applied, but saving keeps
those that the process did not learn itself, so turning restore off for one
run does not erase earlier results. The configuration is read when Dagger
loads; an invalid entry is ignored with a warning, and the remaining entries
still apply:

```toml
[Dagger]
autotune_restore = false

[Dagger.autotune_config]
strategy = "random"
trials = 32
samples = 3
warmup = 1
assignments = ["arbitrary", "cyclicrow", "cycliccol"]
```

Current exploration supports allocations on the calling task using the
Distributed backend, including GPU scopes. Named tuned placement layouts use
processors in that scope, including devices. Decisions inside remote Dagger
kernels or spawned Julia child tasks do not inherit a replayable caller stack
and fall back to defaults. SPMD/MPI exploration is currently rejected: it needs
a rank-uniform search and collective cost reduction before it can safely use
this API. Nested tuning sessions are also rejected.

## API

```@docs
Dagger.autotune
Dagger.autotune!
Dagger.autotune_decide
Dagger.autotune_configure!
Dagger.autotune_save!
Dagger.AutotuneFailure
Dagger.AutotuneResult
```
