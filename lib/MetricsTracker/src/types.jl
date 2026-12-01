abstract type AbstractMetric end

"""
    MetricsSpec(metrics::AbstractMetric...)

An ordered tuple of metric instances used by [`with_metrics`](@ref). Context
applicability decides which metrics run; inapplicable metrics are stored as
`nothing`. Metric instances are the keys in the innermost result dictionary.
"""
struct MetricsSpec{M<:Tuple}
    metrics::M

    function MetricsSpec(m::Vararg{AbstractMetric})
        return new{typeof(m)}(m)
    end
end

# TODO: Should we flip the order so that each metric has its own type-stable cache?
"""
    MetricsCache()

An initially empty dictionary indexed by `(module, context)`, then by the
caller-supplied key, then by metric instance. Repeated writes replace metric
values. The cache does not provide its own lock, aggregation, or eviction.
"""
struct MetricsCache <: AbstractDict{Tuple{Module, Symbol}, Dict{Any, Dict{AbstractMetric, Any}}}
    results::Dict{Tuple{Module, Symbol}, Dict{Any, Dict{AbstractMetric, Any}}}

    MetricsCache() =
        new(Dict{Tuple{Module, Symbol}, Dict{Any, Dict{AbstractMetric, Any}}}())
end

abstract type SyncLocation end
"""
    SyncTask()

Write collection results to the current Julia task's metrics cache. Child tasks
do not automatically merge their results into this cache.
"""
struct SyncTask <: SyncLocation end
"""
    SyncGlobal()

Write collection results to this process's global cache under its lock. This
does not gather results from other workers or impose a retention bound.
"""
struct SyncGlobal <: SyncLocation end
"""
    SyncInto(cache::MetricsCache)

Write results to the supplied cache without locking it. The caller controls
its lifetime and must synchronize concurrent access.
"""
struct SyncInto <: SyncLocation
    cache::MetricsCache
end

struct WithMetrics{MS<:MetricsSpec, C, K, S<:SyncLocation}
    spec::MS
    context::C
    key::K
    sync_loc::S
end

const COLLECTING_METRICS = ScopedValue{Bool}(false)
