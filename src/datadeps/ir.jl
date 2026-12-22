import Graphs: is_cyclic

"""
    DataDepsIR

Inspection of a Datadeps submission, indexed in submission order. Each task
keeps its original spec and handle. Its tracked argument effects refer to the
source storage through the same wrappers and aliasing metadata used by
Datadeps. `alias_dag` records the argument conflicts, `syncdeps` records known
explicit predecessors, and each task's `value_deps` records known argument
producers. `dag` is the union of those edges.

The IR marks tasks with unresolved argument storage or external dependencies
as barriers. It records a producer edge for a direct task argument when the
producer belongs to the submission. Unknown aliasing, potentially aliasing
arguments without in-place moves, writes without known storage, meta tasks and
checkpoint or restore callbacks also mark barriers. A missing edge involving
a barrier gives no information about ordering. Tasks without a barrier can
still have effects outside Datadeps' annotations, such as `println`. A rewrite
needs independent knowledge of the task's effects.
"""
struct DataDepsIR
    tasks::Vector{HierarchicalTaskMeta}
    dag::SimpleDiGraph{Int}
    alias_dag::SimpleDiGraph{Int}
    syncdeps::Vector{Vector{Int}}
    barriers::BitVector
    lookup::AliasingLookup
    arg_to_ainfo::Dict{ArgumentWrapper,AliasingWrapper}
    ainfos_overlaps::Dict{AliasingWrapper,Set{AliasingWrapper}}
end

"""
    datadeps_ir(f; options...) -> DataDepsIR
    datadeps_ir(pairs::Vector{DTaskPair}) -> DataDepsIR

Capture the Datadeps tasks submitted by `f` under the given scoped task
options, or inspect an existing submission. The body should only submit
tasks and may use their handles as arguments or synchronization dependencies.
Captured tasks remain unlaunched and their results cannot be fetched.
Inspection may query storage owners for aliasing metadata. It does not gather
argument payloads or wait for task results. With a uniform backend, call it
on all participating ranks with the same submission, as for Datadeps.
"""
function datadeps_ir(f::Base.Callable; options...)
    queue = DataDepsTaskQueue(DefaultTaskQueue(); scheduler=RoundRobinScheduler())
    with_options(f; options..., task_queue=queue)
    return datadeps_ir(queue.seen_tasks)
end

function datadeps_ir(pairs::Vector{DTaskPair})
    # Inspection deliberately leaves task-result aliasing unresolved. Its
    # answers must stay out of any enclosing runtime planner's memo.
    return with(ALIASING_INSPECTION => true, CHUNK_AINFO_MEMO => ChunkAinfoMemo()) do
        _datadeps_ir(pairs)
    end
end

_inspect_aliasing_batch(args::Vector{ArgumentWrapper}) =
    _with_aliasing_inspection(_compute_aliasing_batch, args)

function _datadeps_ir(pairs::Vector{DTaskPair})
    tasks, unique_args = collect_aliased_args(pairs, Val(true))
    lookup, overlaps, arg_to_ainfo = build_aliasing_parallel(unique_args, Val(true))
    alias_dag = build_dependency_dag(tasks, arg_to_ainfo, overlaps, Val(false))
    dag = copy(alias_dag)
    syncdeps = [Int[] for _ in tasks]
    barriers = falses(length(tasks))
    task_to_idx = Dict{UInt,Int}(meta.pair.task.uid => i for (i, meta) in enumerate(tasks))
    length(task_to_idx) == length(tasks) ||
        throw(ArgumentError("Datadeps IR requires distinct submitted tasks"))

    needs_cycle_check = false
    for (i, meta) in enumerate(tasks)
        barriers[i] |= _ir_task_barrier!(meta.pair.spec, meta.value_deps, syncdeps[i], task_to_idx)
        for dep in meta.deps
            ainfo = arg_to_ainfo[dep.arg_w].inner
            if _ir_unknown_aliasing(ainfo) || !aliasing_has_memory(ainfo)
                barriers[i] = true
            end
        end
        for predecessors in (meta.value_deps, syncdeps[i])
            for pred in predecessors
                pred == i && throw(ArgumentError("Datadeps task $i depends on itself"))
                add_edge!(dag, pred, i)
                if pred > i
                    barriers[pred] = barriers[i] = true
                    needs_cycle_check = true
                end
            end
        end
    end
    if needs_cycle_check && is_cyclic(dag)
        throw(ArgumentError("Datadeps IR contains cyclic dependencies"))
    end
    return DataDepsIR(tasks, dag, alias_dag, syncdeps, barriers, lookup, arg_to_ainfo, overlaps)
end

_ir_unknown_aliasing(::AbstractAliasing) = false
_ir_unknown_aliasing(::UnknownAliasing) = true
_ir_unknown_aliasing(ainfo::CombinedAliasing) = any(_ir_unknown_aliasing, ainfo.sub_ainfos)

_ir_task_id(task) = UInt(0)
_ir_task_id(task::DTask) = task.uid
_ir_task_id(task::Union{ThunkID,Thunk,WeakThunk}) = reinterpret(UInt, task.id)
_ir_task_id(dep::ThunkSyncdep) = _ir_task_id(dep.id === nothing ? dep.thunk : dep.id)

function _ir_task_barrier!(spec::DTaskSpec, value_deps::Vector{Int}, syncdeps::Vector{Int},
                           task_to_idx::Dict{UInt,Int})
    opts = spec.options
    barrier = opts.meta === true || opts.checkpoint !== nothing || opts.restore !== nothing
    if opts.syncdeps !== nothing
        for dep in opts.syncdeps
            pred = get(task_to_idx, _ir_task_id(dep), 0)
            if pred == 0
                barrier = true
            else
                push!(syncdeps, pred)
            end
        end
        unique!(sort!(syncdeps))
    end

    for farg in spec.fargs
        barrier |= _ir_arg_barrier!(value(farg), value_deps, task_to_idx)
    end
    unique!(sort!(value_deps))
    return barrier
end

function _ir_arg_barrier!(arg_with_deps, value_deps::Vector{Int}, task_to_idx::Dict{UInt,Int})
    arg, deps = unwrap_inout(arg_with_deps)
    if istask(arg)
        # The alias prescan already recorded same-region DTask arguments.
        if !(arg isa DTask)
            pred = get(task_to_idx, _ir_task_id(arg), 0)
            pred == 0 || push!(value_deps, pred)
        end
        return true
    elseif type_may_alias(typeof(arg))
        return !supports_inplace_move(arg)
    end
    return any(last, deps)
end

"""
    ir_groups(ir::DataDepsIR, placements::AbstractVector)

Return contiguous candidate groups in submission order. Each group has one
known placement shared by all its tasks, or is a singleton. Barriers and
tasks whose placement is `nothing` are always singletons. The caller is
responsible for checking whether the tasks in a candidate group can execute
together.
"""
function ir_groups(ir::DataDepsIR, placements::AbstractVector)
    length(placements) == length(ir.tasks) ||
        throw(DimensionMismatch("Expected one placement per Datadeps task"))
    groups = UnitRange{Int}[]
    start = 1
    previous = nothing
    for (i, placement) in enumerate(placements)
        if ir.barriers[i] || placement === nothing
            start < i && push!(groups, start:i-1)
            push!(groups, i:i)
            start = i+1
        elseif start < i && !isequal(previous, placement)
            push!(groups, start:i-1)
            start = i
        end
        previous = placement
    end
    start <= length(ir.tasks) && push!(groups, start:length(ir.tasks))
    return groups
end
