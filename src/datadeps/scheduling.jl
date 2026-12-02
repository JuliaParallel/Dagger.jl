abstract type DataDepsScheduler end

# Default for user-defined schedulers with a zero-arg constructor. Schedulers
# that carry mutable state should specialize `similar` to return a fresh shard
# (used when hierarchical scheduling clones a scheduler per partition).
Base.similar(s::DataDepsScheduler) = typeof(s)()

mutable struct RoundRobinScheduler <: DataDepsScheduler
    proc_idx::Int
    RoundRobinScheduler() = new(1)
end
Base.similar(::RoundRobinScheduler) = RoundRobinScheduler()
function datadeps_schedule_task(sched::RoundRobinScheduler, state::DataDepsState, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    proc_idx = sched.proc_idx
    our_proc = all_procs[proc_idx]
    if task_scope === all_scope
        # all_procs is already limited to scope
    elseif task_scope === DefaultScope()
        # Common case: no user-specified scope. `DefaultScope()` is a shared
        # singleton, so `===` identifies it exactly. Its inner scope is
        # `AnyScope`, so `constrain(task_scope, all_scope)` can never be an
        # `InvalidScope` and the compatibility check is skippable; all that
        # remains of `proc_in_scope(proc, DefaultScope())` is its lone
        # `DefaultEnabledTaint`, i.e. `default_enabled(proc)`.
        while !default_enabled(our_proc)
            proc_idx = mod1(proc_idx + 1, length(all_procs))
            our_proc = all_procs[proc_idx]
        end
    else
        if isa(constrain(task_scope, all_scope), InvalidScope)
            throw(Sch.SchedulingException("Scopes are not compatible: $(all_scope), $(task_scope)"))
        end
        while !proc_in_scope(our_proc, task_scope)
            proc_idx = mod1(proc_idx + 1, length(all_procs))
            our_proc = all_procs[proc_idx]
        end
    end
    proc_idx = mod1(proc_idx + 1, length(all_procs))
    sched.proc_idx = proc_idx
    return our_proc
end

struct NaiveScheduler <: DataDepsScheduler end
Base.similar(::NaiveScheduler) = NaiveScheduler()
# Cost metadata for a dependency that has not executed yet. Its location is
# unknown; carry its inferred result type without fetching an unlaunched task.
struct NaiveTaskResultType
    type::Type
end
chunktype(arg::NaiveTaskResultType) = arg.type

function _naive_costed_processor(candidates, raw_args)
    Sch.init_eager()
    sch_state = Sch.EAGER_STATE[]
    @lock sch_state.lock begin
        sig = Sch.signature(first(raw_args), @view raw_args[2:end])
        # The current estimator consumes task-shaped Argument inputs; passing
        # bare chunks loses positions and the former four-argument API is gone.
        ranked, _ = Sch.estimate_task_costs(sch_state, candidates, (;inputs=raw_args); sig)
        return first(ranked)
    end
end
function datadeps_schedule_task(sched::NaiveScheduler, state::DataDepsState, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    candidate = nothing
    count = 0
    for proc in all_procs
        proc_in_scope(proc, task_scope) || continue
        candidate = proc
        count += 1
    end
    count == 0 && throw(Sch.SchedulingException("No processors available, try widening scope"))
    count == 1 && return candidate
    candidates = filter(proc -> proc_in_scope(proc, task_scope), all_procs)
    if uniform_execution()
        # Datadeps canonically orders all_procs before planning; filtering keeps
        # that order. Rank-local pressure, transfer sizes, and random cost ties
        # cannot drive an SPMD choice. Use the framework's task-id rotation.
        return candidates[mod1(task.uid, length(candidates))]
    end

    raw_args = Argument[]
    sizehint!(raw_args, length(spec.fargs))
    for arg in spec.fargs
        data, _ = unwrap_inout(value(arg))
        metadata = if data isa DTask && !isready(data)
            NaiveTaskResultType(data.metadata.return_type)
        else
            resolved = data isa DTask ? fetch(data; raw=true) : data
            tochunk(resolved)
        end
        push!(raw_args, Argument(ArgPosition(arg.pos), metadata))
    end
    # Cost state lives on the scheduler worker; avoid a self-remotecall.
    return myid() == 1 ? _naive_costed_processor(candidates, raw_args) :
           remotecall_fetch(_naive_costed_processor, 1, candidates, raw_args)
end

struct UltraScheduler <: DataDepsScheduler
    task_to_spec::Dict{DTask,DTaskSpec}
    assignments::Dict{DTask,MemorySpace}
    dependencies::Dict{DTask,Set{DTask}}
    task_completions::Dict{DTask,UInt64}
    space_completions::Dict{MemorySpace,UInt64}
    capacities::Dict{MemorySpace,Int}

    function UltraScheduler()
        return new(Dict{DTask,DTaskSpec}(),
                    Dict{DTask,MemorySpace}(),
                    Dict{DTask,Set{DTask}}(),
                    Dict{DTask,UInt64}(),
                    Dict{MemorySpace,UInt64}(),
                    Dict{MemorySpace,Int}())
    end
end
Base.similar(::UltraScheduler) = UltraScheduler()
function datadeps_schedule_task(sched::UltraScheduler, state::DataDepsState, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    args = Base.mapany(spec.fargs) do arg
        pos, data = arg
        data, _ = unwrap_inout(data)
        if data isa DTask
            data = fetch(data; move_value=false, unwrap=false)
        end
        return pos => tochunk(data)
    end
    f_chunk = tochunk(value(spec.fargs[1]))
    task_time = remotecall_fetch(1, f_chunk, args) do f, args
        Sch.init_eager()
        sch_state = Sch.EAGER_STATE[]
        return @lock sch_state.lock begin
            sig = Sch.signature(sch_state, f, args)
            return lock(sch_state.signature_time_cost) do stc; get(stc, sig, 1000^3); end
        end
    end

    # FIXME: Copy deps are computed eagerly
    deps = @something(spec.options.syncdeps, Set{ThunkSyncdep}())

    # Find latest time-to-completion of all syncdeps
    deps_completed = UInt64(0)
    for dep in deps
        haskey(sched.task_completions, dep) || continue # copy deps aren't recorded
        deps_completed = max(deps_completed, sched.task_completions[dep])
    end

    # Find latest time-to-completion of each memory space
    # FIXME: Figure out space completions based on optimal packing
    spaces_completed = Dict{MemorySpace,UInt64}()
    for space in exec_spaces
        completed = UInt64(0)
        for (task, other_space) in sched.assignments
            space == other_space || continue
            completed = max(completed, sched.task_completions[task])
        end
        spaces_completed[space] = completed
    end

    # Choose the earliest-available memory space and processor
    # FIXME: Consider move time
    move_time = UInt64(0)
    local our_space_completed
    while true
        our_space_completed, our_space = findmin(spaces_completed)
        our_space_procs = filter(proc->proc in all_procs, processors(our_space))
        if isempty(our_space_procs)
            delete!(spaces_completed, our_space)
            continue
        end
        our_proc = rand(our_space_procs)
        break
    end

    sched.task_to_spec[task] = spec
    sched.assignments[task] = our_space
    sched.task_completions[task] = our_space_completed + move_time + task_time

    return our_proc
end
