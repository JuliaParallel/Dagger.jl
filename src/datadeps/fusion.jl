struct DatadepsMap{F} <: Function
    f::F
    fusible::Bool
end

function (op::DatadepsMap)(tile)
    tile .= op.f.(tile)
    return nothing
end

struct DatadepsMapChain{FS<:Tuple} <: Function
    stages::FS
end

struct DatadepsMapElement{T,FS<:Tuple} <: Function
    stages::FS
end

function (chain::DatadepsMapChain{FS})(tile) where {FS}
    apply = DatadepsMapElement{eltype(tile),FS}(chain.stages)
    tile .= apply.(tile)
    return nothing
end

(op::DatadepsMapElement{T})(x) where {T} = apply_datadeps_maps(T, op.stages, x)
apply_datadeps_maps(::Type, stages::Tuple{F}, x) where {F} = only(stages)(x)
function apply_datadeps_maps(::Type{T}, stages::Tuple, x) where {T}
    # Each original task stores into the tile before the next one reads it.
    # Keep those conversions even though the intermediate stores disappear.
    return apply_datadeps_maps(T, Base.tail(stages), convert(T, first(stages)(x)))
end

const DATADEPS_FUSION_QUEUE = ScopedValue{Union{Nothing,DataDepsTaskQueue}}(nothing)

"""
    datadeps_map_queue(queue) -> Bool

Whether a `fusible_map!` submission through `queue` will reach a Datadeps
planner or a Datadeps region capture before it can execute. A forwarding
queue can use its parent's answer. Accepting maps still gives the queue
each submitted task. `may_bypass_task_queue` governs whether a region can
elide submissions to the queue above it.
"""
datadeps_map_queue(::Any) = false
datadeps_map_queue(::DataDepsTaskQueue) = true
datadeps_map_queue(queue::LazyTaskQueue) = queue.accepts_datadeps_maps
datadeps_map_queue(queue::InOrderTaskQueue) = datadeps_map_queue(queue.upper_queue)
datadeps_map_queue(queue::WaitAllQueue) = datadeps_map_queue(queue.upper_queue)

"""
    Dagger.fusible_map!(f, tile::Dagger.Chunk) -> nothing

Submit an in-place unary broadcast over `tile` inside a Datadeps region. `f`
must be pure and nonthrowing for the supplied elements, and each result must
be convertible to the element type of the tile. Inside
[`Dagger.spawn_datadeps_fused`](@ref), consecutive calls on the same tile can
share one task and one traversal. Fusion supports singleton scalar functions
and whole dense CPU or GPU array chunks with bitstype elements.
"""
function fusible_map!(f, tile::Chunk)
    # The private handle can only be dropped if no intervening task queue saw it.
    queue = get_options(:task_queue, nothing)
    datadeps_map_queue(queue) || throw(ArgumentError("fusible_map! requires a Datadeps region"))
    fusible = queue === DATADEPS_FUSION_QUEUE[] && Base.issingletontype(typeof(f))
    _spawn_owned(DatadepsMap(f, fusible), Options(; return_type=Nothing), (InOut(tile),), (;))
    return nothing
end

"""
    Dagger.spawn_datadeps_fused(f; scheduler=nothing, launch_wait=nothing, hierarchical=nothing)

Run a Datadeps region with experimental fusion for consecutive
[`Dagger.fusible_map!`](@ref) calls on the same tile. The calls must form a
dependency chain with matching execution options. Datadeps schedules the
resulting tasks and manages data transfers and writeback. Reactant's `:inner`
mode can compile the resulting task and `:full` mode uses whole-region tracing.
"""
function spawn_datadeps_fused(f::Base.Callable; scheduler=nothing, launch_wait=nothing,
                              hierarchical=nothing)
    upper = get_options(:task_queue, DefaultTaskQueue())
    if get_options(:reactant, nothing) isa ReactantFull || !may_bypass_task_queue(upper)
        return spawn_datadeps(f; scheduler, launch_wait, hierarchical)
    end

    return _datadeps_region(; scheduler, launch_wait, hierarchical) do queue
        result = with(DATADEPS_FUSION_QUEUE => queue) do
            with_options(f; task_queue=queue)
        end
        fuse_datadeps_maps(queue.seen_tasks)
        return result
    end
end

"""
    datadeps_fusion_storage(::Type{Tile}) -> Bool

Whether a whole tile of type `Tile` supports fusing independent scalar
broadcasts into one in-place traversal. Backends may specialize this predicate
for their storage types. The answer must depend only on the type and agree
across ranks under uniform execution.
"""
datadeps_fusion_storage(::Type) = false
datadeps_fusion_storage(T::Type{<:Union{Array,GPUArraysCore.AbstractGPUArray}}) =
    isbitstype(eltype(T))

function datadeps_map_placement(spec::DTaskSpec)
    fargs = spec.fargs
    length(fargs) == 2 || return nothing
    op = value(fargs[1])
    op isa DatadepsMap && op.fusible || return nothing
    arg = value(fargs[2])
    arg isa InOut{<:Chunk} || return nothing
    tile = arg.x
    T = chunktype(tile)
    datadeps_fusion_storage(T) && supports_inplace_move(T) && type_may_alias(T) || return nothing

    # Everything outside this allowlist can affect an individual task's
    # execution, e.g. a restore callback, explicit syncdeps or a message tag.
    opts = spec.options
    for field in fieldnames(Options)
        field in (:scope, :compute_scope, :acceleration, :propagates, :return_type, :reactant) && continue
        getfield(opts, field) === nothing || return nothing
    end
    (opts.reactant === nothing || opts.reactant isa ReactantInner) || return nothing
    return tile
end

"""
    same_datadeps_fusion_scope(a, b) -> Bool

Whether two scopes impose the same scheduling constraints for fusion. A
backend may specialize this for its scope types. Under uniform execution the
answer must agree across ranks, even when only some ranks share scope objects.
Unknown scopes are ineligible.
"""
same_datadeps_fusion_scope(a, b) = false
same_datadeps_fusion_scope(::Nothing, ::Nothing) = true
same_datadeps_fusion_scope(::AnyScope, ::AnyScope) = true
same_datadeps_fusion_scope(a::NodeScope, b::NodeScope) = a == b
same_datadeps_fusion_scope(a::ProcessScope, b::ProcessScope) = a == b
same_datadeps_fusion_scope(a::ExactScope, b::ExactScope) =
    a === b || (a.parent == b.parent && a.processor == b.processor)

function same_datadeps_fusion_scope(a::TaintScope, b::TaintScope)
    return (a.taints === b.taints || a.taints == b.taints) &&
           all(t -> t isa Union{DefaultEnabledTaint,ProcessorTypeTaint}, a.taints) &&
           same_datadeps_fusion_scope(a.scope, b.scope)
end

function same_datadeps_fusion_scope(a::UnionScope, b::UnionScope)
    if a === b
        return all(scope -> same_datadeps_fusion_scope(scope, scope), a.scopes)
    end
    if length(a.scopes) == length(b.scopes) &&
       all(pair -> same_datadeps_fusion_scope(pair[1], pair[2]), zip(a.scopes, b.scopes))
        return true
    end
    # UnionScope stores its members in set iteration order. Check both
    # directions because distinct wrappers can encode equivalent members.
    return all(x -> any(y -> same_datadeps_fusion_scope(x, y), b.scopes), a.scopes) &&
           all(y -> any(x -> same_datadeps_fusion_scope(x, y), a.scopes), b.scopes)
end

function same_datadeps_map_placement(a::Chunk, aopts::Options, b::Chunk, bopts::Options)
    if a !== b
        typeof(a) === typeof(b) && isequal(a.handle, b.handle) &&
            isequal(a.domain, b.domain) && isequal(a.processor, b.processor) &&
            isequal(a.space, b.space) || return false
    end
    isequal(aopts.acceleration, bopts.acceleration) && aopts.reactant === bopts.reactant || return false
    same_datadeps_fusion_scope(a.scope, b.scope) &&
        same_datadeps_fusion_scope(aopts.scope, bopts.scope) || return false
    if aopts.compute_scope === aopts.scope && bopts.compute_scope === bopts.scope
        return true
    end
    return same_datadeps_fusion_scope(aopts.compute_scope, bopts.compute_scope)
end

# A tuple of scalar functions generates a specialized broadcast kernel. Bound
# its size so long chains do not create arbitrarily large compilation units.
const DATADEPS_MAX_FUSED_MAPS = 16

function fuse_datadeps_maps(pairs::Vector{DTaskPair})
    length(pairs) >= 2 || return pairs
    # Adjacent private maps have no intervening observers, exposed handles or
    # explicit syncdeps. One InOut on the same whole tile preserves all the
    # dependencies to surrounding tasks when Datadeps plans the region.
    start = write = 1
    while start <= length(pairs)
        stop = start
        first_spec = pairs[start].spec
        tile = datadeps_map_placement(first_spec)
        while tile !== nothing && stop < length(pairs) &&
              stop - start + 1 < DATADEPS_MAX_FUSED_MAPS
            next_spec = pairs[stop+1].spec
            next_tile = datadeps_map_placement(next_spec)
            next_tile !== nothing &&
                same_datadeps_map_placement(tile, first_spec.options, next_tile, next_spec.options) || break
            stop += 1
        end
        pairs[write] = stop == start ? pairs[start] : fused_datadeps_map_pair(pairs, start, stop)
        write += 1
        start = stop + 1
    end
    resize!(pairs, write - 1)
    return pairs
end

function fused_datadeps_map_pair(pairs::Vector{DTaskPair}, start::Int, stop::Int)
    stages = ntuple(stop - start + 1) do i
        value(pairs[start+i-1].spec.fargs[1]).f
    end
    pair = pairs[start]
    fargs = with_fargs(pair.spec, 1, DatadepsMapChain(stages))
    return DTaskPair(DTaskSpec(fargs, pair.spec.options), pair.task)
end
