```@meta
CurrentModule = MetricsTracker
```

# Task Metrics

This branch experiments with collecting execution measurements and using them
for Datadeps placement. `MetricsTracker` is a separate bundled package. The
normal environment must be able to resolve that dependency before these examples
or a complete documentation build can run; having its source under `lib/` does
not automatically install it.

## Collect a caller-side interval

`with_metrics` returns the computation's result and writes measurements to the
chosen cache. The function accepts an ordered `MetricsSpec` or a tuple of metric
instances. A module, context Symbol, and arbitrary dictionary key identify the
record; writing the same metric under the same identifiers replaces its value.

```julia
import MetricsTracker as MT

cache = MT.MetricsCache()
spec = MT.MetricsSpec(MT.TimeMetric(), MT.ResultShapeMetric())
result = MT.with_metrics(spec, Main, :example, :matrix, MT.SyncInto(cache)) do
    ones(2, 3)
end

@assert size(result) == (2, 3)
record = cache[(Main, :example)][:matrix]
@assert record[MT.ResultShapeMetric()] == (2, 3)
@assert record[MT.TimeMetric()] isa UInt64  # elapsed nanoseconds
```

The macro has equivalent explicit-module and caller-module forms:

```julia
answer = MT.@with_metrics (MT.TimeMetric(),) :example :answer MT.SyncInto(cache) begin
    6 * 7
end
@assert answer == 42
```

The expression follows Julia's closure scope rules. A `return` inside it returns
from that closure. Newly introduced locals stay in the closure; an existing
captured outer local can still be updated.
Collection cannot nest in the same dynamic scope. Dagger already measures each
task's `execute!` body, so these examples intentionally use ordinary caller-side
Julia computations, rather than placing a second collection inside a task
kernel. They do not promise aggregation of asynchronously launched child tasks.

Metric setup precedes the body. After setup succeeds, interval metrics finish in
reverse order and records are written even if the body throws. Result-dependent
metrics are stored as `nothing` after a body error; a successful `nothing` return
remains a successful result. Setup errors occur before this cleanup guard, and a
finalization or cache error can replace the body's error. The context and key are
cache labels; this wrapper does not bind `METRIC_REGION` or `METRIC_KEY` for custom
metric callbacks.

## Cache destinations and measurements

| Destination | Ownership and synchronization |
| --- | --- |
| `MT.SyncInto(cache)` | Caller-owned cache; no lock is taken. Synchronize concurrent use yourself. |
| `MT.SyncTask()` | Current Julia task's cache; no automatic child-task merge. |
| `MT.SyncGlobal()` | This process's global cache, protected by its lock; no cross-worker gather. |

The built-in metrics currently provide:

| Metric | Recorded value and limitation |
| --- | --- |
| `MT.TimeMetric()` | Elapsed wall-clock nanoseconds, including waits inside the body. |
| `MT.ThreadTimeMetric()` | On Linux, calling-thread CPU nanoseconds; keep the interval on one OS thread. Other platforms use elapsed time. |
| `MT.CompileTimeMetric()` | Difference of Julia's cumulative compilation counters; other concurrent compilation may contribute. |
| `MT.AllocMetric()` | `Base.GC_Diff` from process-wide GC counters, not isolated task allocations. |
| `MT.ResultShapeMetric()` | Array result dimensions, or `nothing` for a non-array result or failed body. |
| `MT.LoadAverageMetric()` | The three system load averages divided by `Sys.CPU_THREADS`, sampled at completion. |

Task execution itself records elapsed time, Dagger's function/argument signature,
and its processor in a local temporary cache, then merges that cache into the
executing process's global cache. Records are keyed by thunk ID. This merge runs
for ordinary task execution too; selecting an optimizing scheduler is not what
enables measurement. Neither completed-task records nor distinct-graph schedules
currently have bounded retention. These metrics do not provide a device-event
GPU timer or a cluster-wide automatically aggregated history.

## Persistence

`Dagger.set_reuse_metrics!(true)` and `Dagger.set_metrics_path!(path)` set
preferences that take effect after restarting Julia. When reuse is enabled, each
process attempts to load its path at initialization and saves its process-local
global cache at exit. The default filename is `metrics.json`, but its contents use
Julia `Serialization`, **not JSON**. `MT.load_metrics!` merges loaded metric values
into existing records; it does not clear the cache first. `MT.save_metrics`
serializes the current global cache while holding its lock.

There is no automatic merge or coordinated writer protocol across workers. Do not
assume several processes writing one shared path produce a combined cache. The
serialized cache contains Julia modules, types and values and is not a portable
interchange format or a versioned schema. Loading old records also does not
invalidate already cached placement plans.

## Experimental scheduler integration

The [Datadeps scheduler interface](datadeps.md#experimental-placement-schedulers)
accepts explicit scheduling objects. The optional JuMP extension looks up prior
signature/processor runtime measurements, falls back to guesses when missing,
and currently uses placeholder transfer costs. Its objective has no processor
capacity/non-overlap constraints, so it does not establish a realizable optimum
or a performance improvement. The scheduler API, retention policy, dependency
packaging and compatibility with historical Datadeps options remain unresolved
parts of this proposal. Documentation of these limits does not accept those
changes or make the optimizer production-ready.

## Metrics API

```@docs
with_metrics
@with_metrics
MetricsSpec
MetricsCache
SyncInto
SyncTask
SyncGlobal
```
