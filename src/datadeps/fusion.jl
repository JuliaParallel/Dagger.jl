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
        pairs = fuse_datadeps_maps(queue.seen_tasks)
        if pairs !== queue.seen_tasks
            empty!(queue.seen_tasks)
            append!(queue.seen_tasks, pairs)
        end
        return result
    end
end

function datadeps_map_placement(spec::DTaskSpec)
    fargs = spec.fargs
    length(fargs) == 2 || return nothing
    op = value(fargs[1])
    op isa DatadepsMap && op.fusible || return nothing
    arg = value(fargs[2])
    arg isa InOut{<:Chunk} || return nothing
    tile = arg.x
    T = chunktype(tile)
    T <: Union{Array,GPUArraysCore.AbstractGPUArray} && isbitstype(eltype(T)) || return nothing

    # Everything outside this allowlist can affect an individual task's
    # execution, e.g. a restore callback, explicit syncdeps or a message tag.
    opts = spec.options
    for field in fieldnames(Options)
        field in (:scope, :compute_scope, :acceleration, :propagates, :return_type, :reactant) && continue
        getfield(opts, field) === nothing || return nothing
    end
    (opts.reactant === nothing || opts.reactant isa ReactantInner) || return nothing
    # Compare the storage handle and the metadata that can affect scheduling
    # or movement. Whether two Chunk wrappers are the same Julia object is
    # immaterial and need not agree across MPI ranks.
    return (tile.handle, (typeof(tile), tile.domain, tile.processor, tile.scope, tile.space,
                          opts.scope, opts.compute_scope, opts.acceleration, opts.reactant))
end

same_datadeps_map_placement(a, b) = false
same_datadeps_map_placement(a::Tuple, b::Tuple) = isequal(a[1], b[1]) && a[2] === b[2]

# A tuple of scalar functions generates a specialized broadcast kernel. Bound
# its size so long chains do not create arbitrarily large compilation units.
const DATADEPS_MAX_FUSED_MAPS = 16

function fuse_datadeps_maps(pairs::Vector{DTaskPair})
    length(pairs) >= 2 || return pairs
    placements = map(pair -> datadeps_map_placement(pair.spec), pairs)
    any(i -> same_datadeps_map_placement(placements[i], placements[i+1]),
        1:length(pairs)-1) || return pairs
    ir = datadeps_ir(pairs)
    fused = DTaskPair[]
    for group in ir_groups(ir, placements)
        start = first(group)
        while start <= last(group)
            stop = start
            while stop < last(group) && stop - start + 1 < DATADEPS_MAX_FUSED_MAPS &&
                  same_datadeps_map_placement(placements[stop], placements[stop+1]) &&
                  only_datadeps_neighbor(outneighbors(ir.dag, stop), stop + 1) &&
                  only_datadeps_neighbor(inneighbors(ir.dag, stop + 1), stop)
                stop += 1
            end
            pair = pairs[start]
            if stop == start
                push!(fused, pair)
            else
                stages = ntuple(stop - start + 1) do i
                    value(pairs[start+i-1].spec.fargs[1]).f
                end
                fargs = with_fargs(pair.spec, 1, DatadepsMapChain(stages))
                push!(fused, DTaskPair(DTaskSpec(fargs, pair.spec.options), pair.task))
            end
            start = stop + 1
        end
    end
    return length(fused) == length(pairs) ? pairs : fused
end

only_datadeps_neighbor(neighbors, idx) = length(neighbors) == 1 && only(neighbors) == idx
