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
Both stop when every combination of the known choices has been measured;
the number of combinations grows quickly with the number of allocations.
Random search is the default. See
[Search strategies](@ref autotune-search-strategies) for the strategies and
how to write one.

Decisions are traced by sampling the Julia call stack at each allocation or
`Dagger.autotune_decide` call. Identical paths in loops share a decision. An allocation
in a helper called by two different algorithm chains can have separate learned
choices. Replay recognizes the trained entry function even when it is called
from a different outer function in the real application. This traces decision
paths, rather than instrumenting every Julia branch or instruction. Branches
without a decision and iteration numbers do not create separate sites; supply
`key` to `Dagger.autotune_decide` when additional semantic context matters.

Block-size choices include the usual heuristic, scaled versions of it, square
or cubic tiles, and stripes along each axis. `block_scales` controls the scaled
heuristic candidates. Supplying explicit tuples with
`block_sizes=[(64,64), (128,128)]` replaces all of these automatic candidates:
exploration is then narrowed to those tuples plus the default heuristic.

Automatic candidates are bounded so that no trial is pathological: a
candidate is dropped if its tiles have fewer than `min_tile_elements` elements
(default 16384, e.g. 128×128, below which per-task overhead dominates a
tile's work), more than `max_tile_elements` elements (default `0`, no upper
bound), or if it needs more than `max_tiles_per_proc` tiles per processor
(default 64). For example, a 100000×100000 array on four processors no longer
tries 64×64 tiles (2.4 million tiles); its candidates are the default
heuristic, its scaled versions and a stripe along the first axis. The default
heuristic is always kept, and explicit `block_sizes` are not filtered.

Placement choices default to `:arbitrary`, `:cyclicrow`, `:cycliccol`,
`:blockrow`, and `:blockcol`; `assignments` can restrict this list and must
begin with `:arbitrary`. See [Layouts](@ref autotune-layouts) for how these
tuned layouts differ from the same names passed as `assignment`, and for
adding block-size generators and placements of your own. Learned block sizes and placements replay without
repeating these session keywords. Explicit `Blocks(...)` and named
assignments such as `assignment=:cyclicrow` remain fixed. `:arbitrary` means
"no preference", so it is tuned whether it is passed explicitly or used as the
default. Every `Dagger.autotune` keyword except `rng`, `setup` and `teardown` can also
be set for later sessions with `Dagger.autotune_configure!` or the `autotune_config`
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

## [Search strategies](@id autotune-search-strategies)

A session's search is split in two. A fixed *driver* runs the trials: trial 1
always measures the default configuration, and the driver also owns warmups
and samples, the per-evaluation deadline, the `trials` and `seconds` budgets
(including the time reserved for confirmation), the adoption rule below, and,
under MPI, the agreement between ranks. A *strategy* only chooses what to
measure next. It never decides whether to adopt anything, so no strategy can
weaken the adoption rule.

`strategy` accepts a name or a strategy object:

- `:random`, `Dagger.RandomSearch(; replace=false)` (the default): random
  combinations, drawn from `rng` without replacement. Each trial measures a
  configuration that no earlier trial reached, and the search stops once
  every configuration of the decisions discovered so far has been measured.
  A decision first reached during a trial is drawn at random. With
  `replace=true`, every decision is drawn independently in each trial, so a
  configuration can be measured repeatedly (the behaviour before this option
  existed).
- `:grid`, `Dagger.GridSearch(; order=:shuffled)`: every combination of the
  decisions discovered so far, once each. Decisions discovered during a trial
  take their default until the grid covers them. `order=:shuffled` measures
  the combinations in a random order from `rng`, so that every decision
  varies even when `trials` stops the grid early; `order=:lexicographic`
  varies the first discovered decision fastest, so later decisions keep their
  defaults until the earlier ones have been exhausted.

- `:halving`, `Dagger.SuccessiveHalving(; eta=3, min_samples=1)`: spends
  samples where they matter, for noisy workloads. A first rung measures
  `floor(trials * (eta - 1) / eta)` random configurations with `min_samples`
  samples each; each later rung keeps the best third (`1/eta`) of the
  previous one, by the median of all their samples so far, and measures them
  again until each has `eta` times as many samples. It ends when one
  configuration is left. Measuring a configuration again skips its warmups.
- `:coordinate`, `Dagger.CoordinateDescent(; sweeps=2)`: improves one
  decision at a time, starting from the defaults: it tries every other
  candidate of one decision with the others held fixed, and moves to the best
  of them only if it beats the current configuration by `margin`. Each axis
  of a multi-dimensional `Dagger.autotune_decide` choice (an `N`-dimensional array
  of candidates) is a separate coordinate, and decisions that the current
  configuration does not reach are skipped until it does. It stops after
  `sweeps` passes over the decisions, or after a pass without a move, and
  costs about the sum of the decisions' candidate counts per pass, rather than
  their product. Its result is the configuration it moved to (or the
  defaults), not the fastest single measurement.

All of them recognize configurations reached through different plans: when a
decision is conditional on another (a branch that only one candidate takes),
plans that differ only at decisions the benchmark did not reach are one
configuration, and it is measured once. Spaces of more than 65536
configurations (or four times the remaining trials) are sampled at random,
with rejection of configurations already measured, instead of enumerated.

Strategy objects can be passed to `Dagger.autotune` and
`Dagger.autotune_configure!`; the `autotune_config` preference accepts the
names only (`"random"`, `"grid"`, `"halving"`, `"coordinate"`), with default
parameters. Whatever the strategy, adoption still requires the margin and the
confirmation round below.

### Writing a strategy

A strategy is a subtype of `Dagger.AutotuneStrategy` that implements an
ask/tell protocol. None of these names are exported; qualify them with
`Dagger.`:

- `autotune_strategy_state(s, config)`: a new mutable state for one session
  (default `nothing`), so that the strategy object itself stays immutable.
- `autotune_propose(s, state, ctx, rng)`: the next configuration to measure,
  as an `AutotuneProposal(plan, samples=0)`, or `nothing` to stop exploring.
  `plan` holds one candidate index per decision site, by the site's position
  in `ctx.space.sites` (sites are numbered in the order the benchmark first
  reached them); `0`, or a plan shorter than the number of sites, leaves a
  site to `autotune_new_site`. `samples` overrides the session's number of
  timed samples (`0` keeps it).
- `autotune_new_site(s, state, ordinal, n, rng)`: the candidate (in `1:n`) for
  a site the proposal left open, typically one discovered during the trial
  (default `1`, the default candidate). It runs inside the timed evaluation,
  so it must be cheap and must not allocate.
- `autotune_observe!(s, state, ctx, trial)`: record a finished trial. It is
  called after every trial, the default configuration's included.
- `autotune_finalist(s, state, ctx)`: the trial (an index into `ctx.history`)
  to consider for adoption, or `0` for none (default: the first trial with
  the least cost).
- `autotune_replicable(s)`: whether the strategy can run on every MPI rank
  (default `true`; see below).
- `autotune_strategy_id(s)`: a description of the strategy and its
  parameters (default `repr(s)`), reported as `result.strategy`.

`ctx` is an `AutotuneSearchContext`: `ctx.space` (the sites, their candidate
counts, their shapes for multi-dimensional `Dagger.autotune_decide` choices, and
their kinds), `ctx.history` (an `AutotuneTrial` per trial so far, with its
`plan`, the `observed` candidate of every site it reached, its `samples` and
their median `cost`, `Inf` if the configuration was rejected), the trials and
seconds left, the session clock, and the default configuration's cost.
`ctx.history` is read-only. A site can be conditional on other choices, so
the same configuration can be reached by different plans: a plan that names
the same candidate as an earlier trial at every site that trial reached is
that trial's configuration. Measuring a configuration again skips its warmups.

Under MPI, every rank runs the strategy itself, and every rank must make the
same proposals, or the session fails with `Dagger.AutotuneRankError`. The
inputs are the same on every rank: `rng` is seeded from rank 0, sites are
discovered in the same order, costs are the slowest rank's, and the clock is
rank 0's. A strategy stays in step if it reads nothing else:

- no `time_ns()` or other clocks: use `ctx.clock`;
- no global random number generator: use `rng`;
- no rank-local facts, files or other I/O;
- no iteration over a `Dict` or `Set` whose order could differ (iterate over
  the vectors in `ctx`);
- decisions from integer arithmetic and exact comparisons of the costs given
  (a statistic computed the same way from the same costs is fine).

Each evaluation begins by checking that every rank is about to measure the
same configuration, so a strategy that breaks these rules fails with
`Dagger.AutotuneRankError` before its first diverging measurement. A strategy
that cannot follow them (for example, one whose model uses floating-point
library code that may round differently on different machines) declares
`Dagger.autotune_replicable(s) = false`. Under MPI it then runs on rank 0
only: rank 0 sends each proposal, and the finalist, to the other ranks (one
message per trial, outside the timer), and sites that a proposal leaves open
take their default candidate rather than calling `autotune_new_site`.

## [Layouts](@id autotune-layouts)

### Block sizes

`AutoBlocks` block-size candidates come from a *generator*: by default
`Dagger.DefaultBlockCandidates(block_scales)` (the default heuristic, its
scaled versions, square or cubic tiles of 64 to 1024 elements per side, and a
stripe along each axis), or `Dagger.ExplicitBlockCandidates(block_sizes)` when
`block_sizes` is given. Pass your own as `block_candidates`; it replaces the
candidates that `block_sizes` and `block_scales` describe. A generator is a
subtype of `Dagger.AutotuneBlockCandidates` with a method

```julia
Dagger.autotune_block_candidates(g::MyCandidates, dims::Dims{N}, np::Int,
                                 bounds::Dagger.AutotuneTileBounds) -> Vector{NTuple{N,Int}}
```

whose first element is the default heuristic's block size for `np`
processors (`Dagger.default_auto_blocks(dims).blocksize` when `np` is the
processor count). `bounds` holds the session's `max_tiles_per_proc`,
`min_tile_elements` and `max_tile_elements` (`0`: no upper bound); applying
them is up to the generator. The generator must be a pure function of its
arguments: it is called once per configuration, dimensions and processor
count, and the list is cached; under MPI every rank builds its own list;
and learned block sizes are saved and replayed by value, not by position in
the list.

### Placements

The tuned placements (`assignments`) are Dagger's built-in one-axis layouts,
but they are not quite the layouts of the same names passed as `assignment`:
a tuned `:cyclicrow` distributes tiles over every processor in the current
scope, GPUs included, in the acceleration's canonical order (grouped by
worker or rank), while `assignment=:cyclicrow` uses only the CPU threads,
ordered by worker and thread. They agree for CPU-only Distributed runs, and
can differ with devices in the scope or under MPI.

Placements of your own are tuned alongside the built-in ones by passing
them as `placements`. A placement is a subtype of `Dagger.AutotunePlacement`
with two methods:

- `Dagger.autotune_place(p, dims, blocksize, procs)` returns where the tiles of
  an array of size `dims`, cut into `blocksize` tiles, are allocated: `nothing`
  for no preference (like `:arbitrary`), or an `AbstractArray{<:Processor,N}`
  with a processor per tile, repeated cyclically when smaller than the tile
  grid (a built-in `Dagger.CyclicProcGrid` or `Dagger.BlockedProcGrid` is
  accepted too). `procs` are the processors of the current scope, in the
  canonical order, and only they may be used. Like a generator, it must be a
  pure function of its arguments.
- `Dagger.autotune_placement_name(p)` returns a name that identifies the
  placement in every process, such as `"MyPackage.Grid2D"`.

Learned placements are saved by name. To restore them in a later process,
register the placement with `Dagger.autotune_register_placement!(p)` in the
`__init__` of the package that defines it, before replay is enabled. A saved
choice naming a placement that is not registered when choices are restored is
ignored with a warning, and its allocation uses the default. A placement that
was never registered is learned and replayed in memory, but not saved.
Nothing is ever evaluated from the preferences file. Replay calls
`autotune_place` once per allocation that uses the placement.

## Adopting a result

The best of many noisy measurements is biased low, so even when every choice
costs the same, some non-default configuration usually measures fastest.
Training therefore keeps the default configuration unless the evidence
against it is clear. Trial 1 always measures the defaults (every decision at
its first candidate, which is the usual heuristic for built-in decisions).
The best configuration is adopted only if:

1. its training cost is at most `(1 - margin)` times the default's, and
2. a separate confirmation round shows that it is that much faster.

The confirmation round evaluates the default and the best configuration (each
with its complete set of choices) in alternating pairs, so that drift in load
or clocks affects both alike, and keeps going until the pairs settle the
question. A pair counts as a win when the best configuration took at most
`(1 - margin)` times the default's time in it. The best configuration is
adopted once the wins are too many to be chance if it were not that much
faster, and rejected once the losses are as conclusive the other way, or once
neither can happen within the pair limit. Equivalently, a distribution-free
confidence interval for the median of the pairs' time ratios lies entirely
below `1 - margin` (adopt) or entirely above it (reject). The test makes no
assumption about the distribution of timings, so an occasional GC pause or
other outlier counts as one lost pair, however large. Its options:

- `confirm_confidence=0.95`: the chance of *not* adopting a configuration
  whose median ratio to the default is exactly `1 - margin`, over the whole
  round (every check after each pair included). Configurations that are no
  faster at all are adopted far less often than that.
- `confirm_samples=5`: the minimum number of pairs. `0` skips the round and
  adopts on the training margin alone.
- `confirm_max_samples=30`: the cap. A round that is still unresolved at the
  cap does not adopt.

A clear, consistent difference resolves in 6 pairs. Noisy measurements take
more: in simulations with 20% timing noise per evaluation, a real 30% speedup
was adopted 99% of the time, after about 11 pairs on average, while equally
fast configurations were adopted in about 1% of sessions (the previous rule,
which compared the medians of a fixed 5 pairs, adopted them in 37%). A small apparent gain
that the noise does not resolve, such as a 6% speedup with 10% noise, is
usually not adopted.

The confirmation round counts against a finite `seconds` budget: exploration
stops early enough to leave time for its first `confirm_samples` pairs,
estimated from the measured costs of the default and of the best configuration
so far, plus the time an evaluation spends in setup and teardown. That time is
held back even when no winner has emerged yet, since one still might. Further
pairs run only while the budget allows another; a round that the budget ends
unresolved does not adopt. The budget is checked between trials and between
pairs, so a session can still overrun it by about one trial or a misestimate.
If the default configuration itself was rejected, any configuration that was
not rejected is adopted without confirmation. `result.adopted` reports the
outcome, `result.confirm_samples` the number of pairs, and
`result.confirm_default_cost` and `result.confirm_best_cost` the medians of
the default's and the best configuration's times in the round (`NaN` when that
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
global flag is disabled. `Dagger.autotune_configure!(; kwargs...)` sets process-wide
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

Callsites are identified by function, line and a *portable* file name, never
an absolute path: a file in a named project (a package, or an application
with a named `Project.toml`) by its path inside that project, a file under the
running script's directory by its path relative to that directory, and any
other file by its base name. Moving the application, or the depot that holds
its packages, therefore keeps its saved choices, as long as the files
themselves are unchanged.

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

Exploration supports allocations on the calling task using the Distributed
backend, including GPU scopes, and with MPI (below). Named tuned placement
layouts use processors in that scope, including devices, in the backend's
canonical order (grouped by worker or rank). Decisions inside remote Dagger
kernels or spawned Julia child tasks do not inherit a replayable caller stack
and fall back to defaults. Nested tuning sessions are rejected.

## MPI

Under MPI (`Dagger.accelerate!(:mpi)`), every rank runs the same program, so
every rank also calls `Dagger.autotune`, `Dagger.autotune!` and `Dagger.autotune_save!` at the same
points. Training is replicated: each rank traces its own decisions and runs the
same search, from one seed that rank 0 shares at the start of the session, so
every rank allocates the same block sizes and layouts in every evaluation and
adopts the same configuration. Only decisions that every rank reaches in the
same order can be tuned: those on the main (root) task, outside any Dagger
task. Decisions inside a Dagger task (which runs on one rank) or a Julia child
task use their defaults, in training and in replay.

Each evaluation's cost is the slowest rank's time. Before an evaluation's
timer starts, every rank waits until all have finished setup, so one rank's
teardown or garbage collection is not charged to the next sample. There is no
cancellation under MPI: an evaluation past its deadline runs to completion and
is then rejected on every rank. `Dagger.AutotuneFailure` on any rank rejects the
configuration on every rank. To reject a configuration without risk, raise it
uniformly (for example from a Dagger task that every rank fetches) or after the
benchmark's Dagger work: a rank that leaves the benchmark early can strand its
peers, which then wait until MPI's deadlock timeout
(`JULIA_DAGGER_MPI_TIMEOUT_PERIOD`) fails them.

Ranks also wait for each other at the start and end of every evaluation, for
as long as the slowest rank's setup, benchmark and teardown take, so a slow
candidate configuration must not be mistaken for a hang. Those waits are
reported as hangs only after the larger of 3 times MPI's deadlock timeout and
`mpi_wait_factor` times the default configuration's first evaluation (an
`Dagger.autotune` keyword, default 20, twice the default `deadline_factor`). Raise it
if candidates can be more than that much slower than the default; it must be
finite, so a rank that really stops still fails its peers.

When the ranks cannot continue uniformly, every rank throws the same
`Dagger.AutotuneRankError` and the session ends without adopting anything:
when some but not all ranks fail with an ordinary error (or they fail with
different errors), when the ranks make different decisions or issue different
Dagger tasks, or when they call `Dagger.autotune` or `Dagger.autotune!` with different
arguments. Treat it as fatal: Dagger's state may no longer be consistent
across ranks. Pass `mpi_abort=true` to `Dagger.autotune` to abort the whole job
instead. If every rank fails with the same ordinary error, each rank rethrows
its own, as without MPI.

Replay is a local lookup on every rank, with no communication per decision.
`Dagger.autotune!` is collective: every rank must pass the same value. The first
`Dagger.autotune!(true)` restores rank 0's saved choices on every rank (other ranks
need no preferences file of their own) and keeps only the entries that every
rank can validate against its own sources, so the ranks' tables stay identical.
Only rank 0 writes `LocalPreferences.toml`. The decision keys contain no
absolute paths, so ranks may run the application from different directories.
The hardware facts in each key (CPU name and architecture) are those of every
rank, gathered at each session and `Dagger.autotune!` call.

With `Dagger.check_uniformity!(true)`, every decision is also compared across
ranks as it is made, and a divergence throws `Dagger.AutotuneRankError` at that
decision; training then warns that the measured costs include the checks'
traffic. Without the checks, decisions cost no communication, and a
divergence is detected when the evaluation ends.

## API

```@docs
Dagger.autotune
Dagger.autotune!
Dagger.autotune_decide
Dagger.autotune_configure!
Dagger.autotune_save!
Dagger.AutotuneFailure
Dagger.AutotuneRankError
Dagger.AutotuneResult
```

### Search strategies

```@docs
Dagger.AutotuneStrategy
Dagger.RandomSearch
Dagger.GridSearch
Dagger.SuccessiveHalving
Dagger.CoordinateDescent
Dagger.AutotuneSpace
Dagger.AutotuneTrial
Dagger.AutotuneSearchContext
Dagger.AutotuneProposal
Dagger.autotune_strategy_state
Dagger.autotune_propose
Dagger.autotune_new_site
Dagger.autotune_observe!
Dagger.autotune_finalist
Dagger.autotune_replicable
Dagger.autotune_strategy_id
```

### Layouts

```@docs
Dagger.AutotuneTileBounds
Dagger.AutotuneBlockCandidates
Dagger.autotune_block_candidates
Dagger.DefaultBlockCandidates
Dagger.ExplicitBlockCandidates
Dagger.AutotunePlacement
Dagger.autotune_place
Dagger.autotune_placement_name
Dagger.autotune_register_placement!
```
