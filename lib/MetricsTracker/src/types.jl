"""
Abstract descriptor for a collected metric. Extend `metric_type`,
`metric_applies` and either the start/stop hooks or `result_metric`.
Descriptors identify a storage within a `(Module, Symbol)` context; reuse the
same descriptor identity for mutable metric objects. Hooks should not throw.
They execute on the collecting Julia task and must synchronize any shared state.
See the Metrics manual for the complete lifecycle and exception behavior.
"""
abstract type AbstractMetric end

"""
metric_type(metric_or_type) -> Type

The type stored for this metric's non-`nothing` values. Extend the type method
`metric_type(::Type{MyMetric})`; the default is `Any`. Start-state types may
differ from this type. `nothing` results are omitted from storage.
"""
metric_type(::M) where {M<:AbstractMetric} = metric_type(M)
metric_type(::Type{<:AbstractMetric}) = Any

"""
metric_applies(metric, ::Val{context}) -> Bool

Whether to collect `metric` in the named context. Defaults to `false`.
The module and key additionally identify the destination storage, but are not
passed to this hook. Return a Boolean without mutating collection state.
"""
metric_applies(::AbstractMetric, _) = false
"""
is_result_metric(metric) -> Bool

Select result-derived sampling rather than start/stop sampling. Defaults to
`false`. A result metric skips `start_metric`; after a non-`nothing` body result
it calls `result_metric`. If the body fails or returns `nothing`, it instead
calls `stop_metric(metric, nothing)`, whose default returns `nothing`.
"""
is_result_metric(::AbstractMetric) = false

"""
start_metric(metric) -> state

Capture task-local start state before the measured body. The default returns
`nothing`. Pass no shared mutable state without synchronization. This hook runs
before the body's metric-region scoped values are installed.
"""
start_metric(::AbstractMetric) = nothing
"""
stop_metric(metric, state) -> value_or_nothing

Finish a started sample in the body's `finally` path, even when the body throws.
`state` is the corresponding start result. Return `metric_type(metric)` or
`nothing` to omit the sample. The default returns `nothing`. A throwing hook
can replace the body's exception, so metric hooks should not throw.
"""
stop_metric(::AbstractMetric, _) = nothing
"""
result_metric(metric, result) -> value_or_nothing

Derive a sample from a non-`nothing`, successfully returned body result when
`is_result_metric(metric)` is true. Return the declared metric value type or
`nothing`. The default returns `nothing`; this hook does not run on failure.
"""
result_metric(::AbstractMetric, _) = nothing

"""
MetricsSpec(metrics::AbstractMetric...)

A typed tuple of metric descriptors collected by `with_metrics`. Each applicable
metric starts/stops once per body execution, or derives one value from its result.
Nested collection is rejected. Metric hooks run in tuple order.
"""
struct MetricsSpec{M<:Tuple}
    metrics::M

    function MetricsSpec(m::Vararg{AbstractMetric})
        return new{typeof(m)}(m)
    end
end

const ContextKey = Tuple{Module, Symbol}

abstract type AbstractMetricStorage end

struct MetricStorage{M<:AbstractMetric, K, T} <: AbstractMetricStorage
    metric::M
    data::Dict{K, T}
    insertion_order::Vector{K}
    MetricStorage(metric::M, ::Type{K}=Any) where {M<:AbstractMetric, K} =
        new{M, K, metric_type(M)}(metric, Dict{K, metric_type(M)}(), Vector{K}())
    MetricStorage{M, K, T}(metric::M, data::Dict{K, T}, order::Vector{K}=collect(keys(data))) where {M<:AbstractMetric, K, T} =
        new{M, K, T}(metric, data, order)
end

"""
set_metric_value!(storage, key, value) -> value

Set a metric storage entry and record first insertion order. Key and value must
match the storage's declared types. This low-level mutation does not take a cache
lock or append a journal; callers must provide synchronization and persistence.
"""
function set_metric_value!(s::MetricStorage{M, K, T}, key::K, value::T) where {M, K, T}
    if !haskey(s.data, key)
        push!(s.insertion_order, key)
    end
    s.data[key] = value
    return value
end

"""
delete_metric_value!(storage, key)

Remove an entry and its insertion-order record. Missing keys are ignored.
Like `set_metric_value!`, this is a low-level mutation requiring caller-owned
synchronization; it does not append a journal.
"""
function delete_metric_value!(s::MetricStorage{M, K, T}, key::K) where {M, K, T}
    if haskey(s.data, key)
        delete!(s.data, key)
        idx = findfirst(==(key), s.insertion_order)
        idx !== nothing && deleteat!(s.insertion_order, idx)
    end
    return
end

function delete_metric_values!(s::MetricStorage{M, K, T}, keys::AbstractSet) where {M, K, T}
    for key in keys
        delete!(s.data, key)
    end
    filter!(k -> !(k in keys), s.insertion_order)
    return
end

function sync_insertion_order!(s::MetricStorage{M, K, T}) where {M, K, T}
    if length(s.insertion_order) == length(s.data)
        all_present = true
        for k in s.insertion_order
            if !haskey(s.data, k)
                all_present = false
                break
            end
        end
        if all_present
            return s
        end
    end
    seen = Set{K}()
    new_order = Vector{K}()
    sizehint!(new_order, length(s.data))
    for k in s.insertion_order
        if haskey(s.data, k) && !(k in seen)
            push!(new_order, k)
            push!(seen, k)
        end
    end
    for k in keys(s.data)
        if !(k in seen)
            push!(new_order, k)
            push!(seen, k)
        end
    end
    empty!(s.insertion_order)
    append!(s.insertion_order, new_order)
    return s
end

"""
key_type(storage) -> Type

The key type of a metric or context storage. All metrics within one context use
the same concrete key type, selected when that context is first populated.
"""
key_type(::MetricStorage{M, K, T}) where {M, K, T} = K
"""
value_type(storage) -> Type

The declared stored value type of a metric storage, as given by `metric_type`.
"""
value_type(::MetricStorage{M, K, T}) where {M, K, T} = T

Base.length(s::MetricStorage) = length(s.data)
Base.isempty(s::MetricStorage) = isempty(s.data)
Base.keys(s::MetricStorage) = keys(s.data)
Base.values(s::MetricStorage) = values(s.data)
Base.iterate(s::MetricStorage, args...) = iterate(s.data, args...)
Base.haskey(s::MetricStorage, key) = haskey(s.data, key)
Base.getindex(s::MetricStorage{M, K, T}, key) where {M, K, T} = s.data[key]::T
Base.get(s::MetricStorage{M, K, T}, key, default) where {M, K, T} =
    get(s.data, key, default)::Union{T, typeof(default)}

function copy_storage(s::MetricStorage{M, K, T}) where {M, K, T}
    return MetricStorage{M, K, T}(s.metric, copy(s.data), copy(s.insertion_order))
end

abstract type AbstractContextStorage end

struct ContextStorage{K} <: AbstractContextStorage
    storages::IdDict{AbstractMetric, AbstractMetricStorage}
    ContextStorage(::Type{K}=Any) where K = new{K}(IdDict{AbstractMetric, AbstractMetricStorage}())
end

key_type(::ContextStorage{K}) where K = K

Base.isempty(c::AbstractContextStorage) = isempty(c.storages)
Base.length(c::AbstractContextStorage) = length(c.storages)
Base.keys(c::AbstractContextStorage) = keys(c.storages)
Base.values(c::AbstractContextStorage) = values(c.storages)
Base.iterate(c::AbstractContextStorage, args...) = iterate(c.storages, args...)
Base.haskey(c::AbstractContextStorage, m::AbstractMetric) = haskey(c.storages, m)
Base.getindex(c::AbstractContextStorage, m::AbstractMetric) = c.storages[m]

function copy_context(c::ContextStorage{K}) where K
    new_storage = ContextStorage(K)
    for (m, s) in c.storages
        new_storage.storages[m] = copy_storage(s)
    end
    return new_storage
end

function get_or_create_storage!(c::ContextStorage{K}, m::M) where {M<:AbstractMetric, K}
    storage = get(c.storages, m, nothing)
    if storage === nothing
        new_storage = MetricStorage(m, K)
        c.storages[m] = new_storage
        return new_storage
    end
    return storage::MetricStorage{M, K, metric_type(M)}
end

abstract type SyncLocation end
"""
Commit collected samples to the collecting Julia task's local cache.
"""
struct SyncTask <: SyncLocation end
"""
Commit collected samples to this process's global metrics cache.
"""
struct SyncGlobal <: SyncLocation end
"""
Commit collected samples to the explicit `cache` supplied to `SyncInto(cache)`.
"""
struct SyncInto{C} <: SyncLocation
    cache::C
end

const COLLECTING_METRICS = ScopedValue{Bool}(false)

const METRIC_REGION = ScopedValue{Union{ContextKey, Nothing}}(nothing)
metric_region() = METRIC_REGION[]

const METRIC_KEY = ScopedValue{Union{Some{Any}, Nothing}}(nothing)
metric_key() = something(METRIC_KEY[])
