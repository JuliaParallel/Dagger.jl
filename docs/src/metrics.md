# Scheduler metrics

Dagger records task costs and data-movement measurements in
`Dagger.MetricsTracker` (`MT` below). Each process has its own cache. CPU
allocation samples use Julia's process-wide GC counters, so concurrent work
contributes; they are not per-task or whole-cluster allocation totals.

A metric descriptor selects a stored value type and the contexts where it
applies. Samples live under `(module, context, key)`. All keys in one context
must have the same concrete type. A `MetricsSpec` groups descriptors;
`SyncTask`, `SyncGlobal`, or `SyncInto(cache)` chooses the destination.

```julia
using Dagger
const MT = Dagger.MetricsTracker
cache = MT.MetricsCache()
result = MT.with_metrics(MT.MetricsSpec(MT.TimeMetric()), Main, :example,
                         1, MT.SyncInto(cache)) do
    sum(1:100)
end
sample = MT.lookup_value(MT.snapshot(cache), Main, :example, MT.TimeMetric(), 1)
```

## Defining a metric

A normal metric starts before the body and stops in `finally`, including when
the body throws. Its start state may have a different type from its stored
value. Return `nothing` to omit a sample. Hooks run on the collecting Julia
task and should not throw: a hook failure can replace the body's exception.
Synchronize any shared mutable state. Nested collection is rejected.

```julia
struct ElapsedMetric <: MT.AbstractMetric end
MT.metric_type(::Type{ElapsedMetric}) = UInt64
MT.metric_applies(::ElapsedMetric, ::Val{:example}) = true
MT.start_metric(::ElapsedMetric) = time_ns()
MT.stop_metric(::ElapsedMetric, start::UInt64) = time_ns() - start
```

A result metric instead opts into `is_result_metric` and implements
`result_metric(metric, result)`. Its start hook is skipped. A successful,
non-`nothing` result is passed to that hook; on failure or a `nothing` result,
`stop_metric(metric, nothing)` runs instead and defaults to omitting a sample.

Snapshots copy the keyed containers and remain unchanged by later entry
replacement. Sample values are shallowly shared; do not mutate a recorded
mutable value while a snapshot may still reference it.
Treat their exposed dictionaries as read-only when sharing them between tasks.
The typed `values_for_metric` form borrows a snapshot dictionary; the untyped
form makes a copy. Low-level storage writes require caller-owned locking and
do not automatically append journal entries.

## Persistence

`Dagger.set_reuse_metrics!(true)` enables scheduler-metric persistence after a
restart; `Dagger.set_metrics_path!(path)` selects its path. Opening is deferred
until the scheduler/backend is selected. Distributed worker 1 owns the path;
under MPI, only communicator rank 0 owns it. Other ranks do not attach a writer.
Use different paths for independent jobs. Completed task measurements and their
signature/processor identities append to the journal. Automatic compaction
checks its threshold after each task. Closing writes the base snapshot and
detaches the journal; a later session reloads the recorded cache values.
Runtime summaries learn from current-session executions; the persisted cache
provides recorded samples and transfer-rate queries.

For explicit caches, `MT.attach_journal!` journals samples committed by
`with_metrics`. Low-level storage writes and bulk merges require an explicit
`save_metrics!`. `compact_journal!` checks the configured threshold when called;
it is not a background service. Files use Julia serialization and must match
the metric/key types available in the loading session.

## Metric API

```@docs
Dagger.MetricsTracker.AbstractMetric
Dagger.MetricsTracker.MetricsSpec
Dagger.MetricsTracker.metric_type
Dagger.MetricsTracker.metric_applies
Dagger.MetricsTracker.is_result_metric
Dagger.MetricsTracker.start_metric
Dagger.MetricsTracker.stop_metric
Dagger.MetricsTracker.result_metric
Dagger.MetricsTracker.with_metrics
Dagger.MetricsTracker.@with_metrics
Dagger.MetricsTracker.SyncTask
Dagger.MetricsTracker.SyncGlobal
Dagger.MetricsTracker.SyncInto
Dagger.MetricsTracker.TimeMetric
Dagger.MetricsTracker.ThreadTimeMetric
Dagger.MetricsTracker.CompileTimeMetric
Dagger.MetricsTracker.AllocMetric
Dagger.MetricsTracker.ResultShapeMetric
Dagger.MetricsTracker.LoadAverageMetric
Dagger.MetricsTracker.TransferTimeMetric
Dagger.MetricsTracker.TransferSizeMetric
Dagger.MetricsTracker.TransferRateMetric
Dagger.MetricsTracker.MetricsCache
Dagger.MetricsTracker.MetricsSnapshot
Dagger.MetricsTracker.snapshot
Dagger.MetricsTracker.snapshot_stale
Dagger.MetricsTracker.global_metrics_cache
Dagger.MetricsTracker.local_metrics_cache
Dagger.MetricsTracker.reset_global_cache!
Dagger.MetricsTracker.metric_storage
Dagger.MetricsTracker.lookup_value
Dagger.MetricsTracker.cache_lookup
Dagger.MetricsTracker.find_keys
Dagger.MetricsTracker.values_for_metric
Dagger.MetricsTracker.LookupExact
Dagger.MetricsTracker.LookupSubtype
Dagger.MetricsTracker.LookupCustom
Dagger.MetricsTracker.key_type
Dagger.MetricsTracker.value_type
Dagger.MetricsTracker.set_metric_value!
Dagger.MetricsTracker.delete_metric_value!
Dagger.MetricsTracker.merge_into!
Dagger.MetricsTracker.trim!
Dagger.MetricsTracker.attach_journal!
Dagger.MetricsTracker.detach_journal!
Dagger.MetricsTracker.load_metrics!
Dagger.MetricsTracker.save_metrics!
Dagger.MetricsTracker.compact_journal!
```

Task ids may restart after loading saved measurements. Folding a new task replaces
Dagger-owned fields under that id, removing omitted optional measurements while
preserving custom metrics. Journal tombstones preserve these removals on replay.
