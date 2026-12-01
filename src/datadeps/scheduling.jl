abstract type DataDepsScheduler end

### DAG Analysis ###

Base.length(spec::DAGSpec) = nv(spec.g)
Base.isempty(spec::DAGSpec) = length(spec) == 0

function dag_add_task!(dspec::DAGSpec, tspec::DTaskSpec, task::DTask)
    # Check if this task depends on any other tasks within the DAG,
    # which we are not yet ready to handle (a within-DAG dependency: bail out)
    _any_arg(_arg -> _depends_on_dag_task(dspec, value(_arg)), tspec.fargs) && return false

    add_vertex!(dspec.g)
    id = nv(dspec.g)

    # Record function signature
    dspec.id_to_functype[id] = chunktype(tspec.fargs[1])
    argtypes = sizehint!(DatadepsArgSpec[], length(tspec.fargs))
    _foreach_arg(_arg -> _push_argspecs!(argtypes, raw_position(_arg), value(_arg)), tspec.fargs)
    dspec.id_to_argtypes[id] = argtypes
    dspec.id_to_scope[id] = @something(tspec.options.compute_scope,
                                       tspec.options.scope,
                                       DefaultScope())

    # FIXME: Record syncdeps
    dspec.id_to_uid[id] = task.uid
    dspec.uid_to_id[task.uid] = id
    dspec.id_to_spec[id] = tspec
    dspec.id_to_task[id] = task

    return true
end

# Visit a task's arguments. A typed spec's arguments are a heterogeneous `Tuple`,
# whose elements a `for` loop sees as `Any`; `map` unrolls it, so each call is
# specialized on that argument's type (cf. `map_or_ntuple` in `distribute_task!`).
# `f::F` forces specializing on the closure: Julia does not specialize on a
# function argument that is only passed along, so `map` was a dynamic call whose
# result was boxed.
_foreach_arg(f::F, fargs::Vector{Argument}) where {F} = foreach(f, fargs)
_foreach_arg(f::F, fargs::Tuple) where {F} = (map(f, fargs); nothing)
_any_arg(f::F, fargs::Vector{Argument}) where {F} = any(f, fargs)
_any_arg(f::F, fargs::Tuple) where {F} = any(map(f, fargs))

# Function barriers for `dag_add_task!`: `value(_arg)` is not inferrable for an
# untyped spec, so each argument is handled by a method specialized on its
# concrete type. Destructuring `unwrap_inout`'s result and iterating its deps on
# an `Any` cost a generic `indexed_iterate`/`getfield` dispatch per dependency,
# and was most of what was left of building a `DAGSpec` once aliasing was
# prefetched.
function _depends_on_dag_task(dspec::DAGSpec, v)
    arg, deps = unwrap_inout(v)
    arg isa DTask || return false
    isempty(deps) && return false
    return haskey(dspec.uid_to_id, arg.uid)
end
function _push_argspecs!(argtypes::Vector{DatadepsArgSpec}, pos, v)
    arg, deps = unwrap_inout(v)
    for (dep_mod, readdep, writedep) in deps
        if arg isa DTask
            #= TODO: Re-enable this when we can handle within-DAG dependencies
            if arg.uid in keys(dspec.uid_to_id)
                # Within-DAG dependency
                arg_id = dspec.uid_to_id[arg.uid]
                push!(dspec.id_to_argtypes[arg_id], DatadepsArgSpec(pos, DTaskDAGID{arg_id}, dep_mod, UnknownAliasing()))
                add_edge!(dspec.g, arg_id, id)
                continue
            end
            =#

            # External DTask, so fetch this and track it as a raw value
            arg = fetch(arg; raw=true)
        end
        # FIXME: Generate syncdeps and add edges
        _push_argspec!(argtypes, pos, arg, dep_mod)
    end
    return
end
# A second barrier: the result of `fetch(...; raw=true)` is not inferrable either.
_push_argspec!(argtypes::Vector{DatadepsArgSpec}, pos, arg, dep_mod) =
    push!(argtypes, DatadepsArgSpec(pos, typeof(arg), dep_mod, aliasing(arg, dep_mod)))
function dag_build_edges!(dag_spec::DAGSpec)
    # Naively build edges based on exact argument comparisons (no aliasing)
    arg_writes = Dict{Any,Int}()
    for idx in 1:nv(dag_spec.g)
        task_spec = dag_spec.id_to_spec[idx]

        # Get the raw arguments for this task
        task_raw_args = Vector{Any}()
        for arg in task_spec.fargs
            arg, deps = unwrap_inout(arg)
            for (dep_mod, readdep, writedep) in deps
                # Get the raw argument
                raw_arg = arg isa DTask ? fetch(arg; raw=true) : arg

                # Did any previous task write to this argument?
                if haskey(arg_writes, raw_arg) && arg_writes[raw_arg] != idx
                    prev_task_id = arg_writes[raw_arg]
                    add_edge!(dag_spec.g, prev_task_id, idx)
                end

                if writedep
                    # Record this write
                    arg_writes[raw_arg] = idx
                end
            end
        end
    end
end
function dag_has_task(dspec::DAGSpec, task::DTask)
    return task.uid in keys(dspec.uid_to_id)
end

### DAGSpec Equivalence (scheduler-dispatched) ###

"""
    datadeps_dag_equivalent(scheduler, dspec1::DAGSpec, dspec2::DAGSpec) -> Bool

Returns `true` if a schedule cached for `dspec2` may safely be reused for
`dspec1`, as judged by `scheduler`. This is the top-level entry point used by
`distribute_tasks!` when looking up a cached schedule.

The default implementation requires:
- Same number of vertices and edges in the dependency graph
- Identical edge sets (per-vertex `outneighbors`)
- Per-vertex agreement on function type and on each task's compute scope
- Per-vertex agreement on the multiset of argspecs, compared via
  `datadeps_argspec_equivalent`

Schedulers that want completely custom matching (or want to opt out of caching
entirely) can override this directly. Schedulers that only want to tweak how
individual arguments are compared should instead override
`datadeps_argspec_equivalent` or `datadeps_ainfo_equivalent`.
"""
function datadeps_dag_equivalent(scheduler::DataDepsScheduler,
                                 dspec1::DAGSpec, dspec2::DAGSpec)
    # Graph shape
    nv(dspec1.g) == nv(dspec2.g) || return false
    ne(dspec1.g) == ne(dspec2.g) || return false

    @inbounds for id in 1:nv(dspec1.g)
        # outneighbors covers all edges; inneighbors would be redundant
        outneighbors(dspec1.g, id) == outneighbors(dspec2.g, id) || return false

        # Function type must match exactly
        dspec1.id_to_functype[id] === dspec2.id_to_functype[id] || return false

        # Per-task compute scope must match (different scopes can produce
        # different schedules and must not be aliased)
        dspec1.id_to_scope[id] == dspec2.id_to_scope[id] || return false

        # Argspecs must match as a multiset (Deps can put multiple argspecs at
        # the same position)
        _argspecs_equivalent(scheduler,
                             dspec1.id_to_argtypes[id],
                             dspec2.id_to_argtypes[id]) || return false
    end

    return true
end

# Backwards-compatible default `==`: use the no-scheduler default (i.e. as if
# all schedulers behaved like the base `DataDepsScheduler`). The runtime path
# in `distribute_tasks!` calls `datadeps_dag_equivalent` directly.
Base.:(==)(dspec1::DAGSpec, dspec2::DAGSpec) =
    datadeps_dag_equivalent(_DefaultEquivalenceScheduler(), dspec1, dspec2)

# A private marker scheduler used to provide a default for `Base.:(==)` on
# `DAGSpec`. Not exported and not intended for direct use.
struct _DefaultEquivalenceScheduler <: DataDepsScheduler end

"""
    datadeps_argspec_equivalent(scheduler,
                                a1::DatadepsArgSpec,
                                a2::DatadepsArgSpec) -> Bool

Returns `true` if argspecs `a1` and `a2` are interchangeable for the purposes
of `scheduler`'s cached-schedule lookup. The default requires equal positions,
equal value types, equal dep_mods, and structurally-equivalent ainfos (per
`datadeps_ainfo_equivalent`).
"""
function datadeps_argspec_equivalent(scheduler::DataDepsScheduler,
                                     a1::DatadepsArgSpec, a2::DatadepsArgSpec)
    a1.pos == a2.pos || return false
    a1.value_type === a2.value_type || return false
    a1.dep_mod === a2.dep_mod || return false
    return datadeps_ainfo_equivalent(scheduler, a1.ainfo, a2.ainfo)
end

"""
    datadeps_ainfo_equivalent(scheduler,
                              a1::AbstractAliasing,
                              a2::AbstractAliasing) -> Bool

Returns `true` if aliasings `a1` and `a2` are interchangeable for the purposes
of `scheduler`'s cached-schedule lookup. The default uses
`equivalent_structure`, which compares shape/strides/lengths while ignoring
absolute pointer addresses, enabling reuse across re-allocations.

Schedulers can override this to choose a different equivalence strategy, e.g.
pointer-identical (strictest), locality-only (memory-space only), or fully
permissive.
"""
datadeps_ainfo_equivalent(::DataDepsScheduler,
                          a1::AbstractAliasing, a2::AbstractAliasing) =
    equivalent_structure(a1, a2)

# Compare two argspec vectors as multisets, since `Deps` can place multiple
# argspecs at the same position. We pair each argspec in `as1` with a not-yet-
# matched argspec in `as2`; both lists must be exhausted simultaneously.
function _argspecs_equivalent(scheduler::DataDepsScheduler,
                              as1::Vector{DatadepsArgSpec},
                              as2::Vector{DatadepsArgSpec})
    length(as1) == length(as2) || return false
    n = length(as1)
    n == 0 && return true
    n <= 8sizeof(UInt) && return _argspecs_equivalent_mask(scheduler, as1, as2, n)
    matched = falses(n)
    @inbounds for a1 in as1
        found = false
        for j in 1:n
            matched[j] && continue
            if datadeps_argspec_equivalent(scheduler, a1, as2[j])
                matched[j] = true
                found = true
                break
            end
        end
        found || return false
    end
    return true
end

# A word-sized local mask makes common cache comparisons allocation-free and
# remains safe if an extension re-enters equivalence matching on the same task.
# Large lists retain a private BitVector so recursive hooks cannot alias scratch.
function _argspecs_equivalent_mask(scheduler::DataDepsScheduler,
                                   as1::Vector{DatadepsArgSpec},
                                   as2::Vector{DatadepsArgSpec}, n::Int)
    matched = zero(UInt)
    @inbounds for a1 in as1
        found = false
        for j in 1:n
            bit = one(UInt) << (j - 1)
            (matched & bit) != 0 && continue
            if datadeps_argspec_equivalent(scheduler, a1, as2[j])
                matched |= bit
                found = true
                break
            end
        end
        found || return false
    end
    return true
end

### Schedule Cache (scheduler-owned) ###

struct DAGSpecSchedule
    id_to_proc::Dict{Int, Processor}
    # Planned before every task had a runtime measurement (see
    # `datadeps_plan_informed`): the next equivalent region replans once
    # instead of reusing it, and replaces this entry.
    provisional::Bool
    DAGSpecSchedule(provisional::Bool=false) = new(Dict{Int, Processor}(), provisional)
end

# Small candidate sets use bounded scans. Larger sets use per-task reusable
# indices, emptied before returning (and before any MPI communication wait).
function _processor_indices!(indices::Dict{Processor,Int}, all_procs)
    for (i, proc) in enumerate(all_procs)
        get!(indices, proc, i) # preserve findfirst semantics for duplicates
    end
    return indices
end
function _processor_indices!(indices::Dict{Processor,Base.RefValue{Int}}, all_procs)
    for (i, proc) in enumerate(all_procs)
        haskey(indices, proc) || (indices[proc] = Ref(i))
    end
    return indices
end
function _schedule_processors_available(found::DAGSpecSchedule, all_procs)
    if length(all_procs) <= 4
        for proc in values(found.id_to_proc)
            proc in all_procs || return false
        end
        return true
    end
    indices = @reusable_dict :schedule_candidate_indices Processor Int nothing 0 32
    try
        _processor_indices!(indices, all_procs)
        for proc in values(found.id_to_proc)
            haskey(indices, proc) || return false
        end
        return true
    finally
        empty!(indices)
    end
end
function _encode_aot_schedule!(encoded::Vector{Int32}, schedule::Dict{DTask,Processor},
                               pairs::Vector{DTaskPair}, all_procs)
    if length(all_procs) <= 4
        for (i, pair) in enumerate(pairs)
            proc = get(schedule, pair.task, nothing)
            idx = 0
            if proc !== nothing
                for j in eachindex(all_procs)
                    if all_procs[j] == proc
                        idx = j
                        break
                    end
                end
            end
            encoded[i] = Int32(idx)
        end
        return encoded
    end
    indices = @reusable_dict :aot_encoding_ref_indices Processor Base.RefValue{Int} nothing nothing 32
    try
        _processor_indices!(indices, all_procs)
        for (i, pair) in enumerate(pairs)
            proc = get(schedule, pair.task, nothing)
            entry = proc === nothing ? nothing : get(indices, proc, nothing)
            encoded[i] = entry === nothing ? Int32(0) : Int32(entry.x)
        end
    finally
        empty!(indices)
    end
    return encoded
end

# Cache ids refer to the current graph's tasks. Re-scanning UID pairs per id
# makes a whole-region cache hit quadratic even though this map is available.
function _schedule_cache_replay!(schedule::Dict{DTask,Processor},
                                  found::DAGSpecSchedule, dag_spec::DAGSpec)
    for (id, proc) in found.id_to_proc
        schedule[dag_spec.id_to_task[id]] = proc
    end
    return schedule
end


"""
    datadeps_plan_informed(scheduler, dag_spec) -> Bool

Whether a plan `scheduler` computes for `dag_spec` now rests on real
measurements. The default is `true`.

A plan that does not is still used, but it is cached as provisional: the next
equivalent region replans once and replaces it, so a DAG shape is planned at
most twice. That matters because plans are cached for the life of the process
and the first call of a region is exactly when its kernels have never run: the
cost-model planners then see the placeholder `GREEDY_DEFAULT_RUNTIME_NS` (1 s)
for every task, which dwarfs every transfer, so the plan only balances task
counts -- and that plan used to be reused forever.
"""
# N.B. `dag_spec` is untyped for the same reason as `datadeps_schedule_task`'s
# trailing arguments: a wrapper scheduler's method conventionally leaves them
# untyped, and a typed one here would make every such call ambiguous.
datadeps_plan_informed(::DataDepsScheduler, dag_spec) = true

# Whether every distinct task signature in `dag_spec` has a runtime measured on
# some processor -- the last tier of the `CostSummary`'s chain, so a task that
# fails this check is costed at `GREEDY_DEFAULT_RUNTIME_NS` everywhere.
function _eft_plan_informed(dag_spec::DAGSpec)
    summary = global_cost_summary()
    checked = Set{UInt}()
    for k in 1:nv(dag_spec.g)
        spec = dag_spec.id_to_spec[k]
        f = _eft_unwrap_arg(spec.fargs[1])
        sig = Sch.signature(f, map(_eft_unwrap_arg, _eft_tail_args(spec.fargs)))
        sig.hash in checked && continue
        push!(checked, sig.hash)
        runtime_estimate(summary, sig.hash) === nothing && return false
    end
    return true
end

# Per-scheduler-type cache. Each entry in the inner Vector is a (DAGSpec =>
# DAGSpecSchedule) pair recorded by a prior call. The outer Dict partitions
# the cache by `typeof(scheduler)` so schedulers don't contaminate each other.
# It is shared by every task in the process: a plan depends on the structure
# of the DAG, not on which task submitted it. A task-local cache made every
# region submitted from a new task (`Threads.@spawn`, `@async`, a region inside
# a Dagger task) plan again from scratch. Hold `DATADEPS_DAG_SPECS_LOCK` while
# reading or appending to any cache vector. `__init__` empties it, so nothing
# planned during precompilation is baked into the image.
const DATADEPS_DAG_SPECS = Dict{Type, Vector{Pair{DAGSpec, DAGSpecSchedule}}}()
const DATADEPS_DAG_SPECS_LOCK = ReentrantLock()
const DATADEPS_SCHEDULE_CACHE_MAX_ENTRIES = Threads.Atomic{Int}(64)

"""
    datadeps_schedule_cache_budget!(entries::Integer) -> previous_budget

Set the process-local maximum number of retained plans per scheduler cache.
The default is 64. Plans are evicted in insertion order; a cache hit does not
refresh its age. Zero disables retention. Negative budgets are rejected.

Reducing the budget immediately trims Dagger's existing default caches. Custom
cache vectors returned by `datadeps_schedule_cache` are bounded on their next
store. This bounds the number of graph structures, not bytes: each retained
plan still requires metadata proportional to that graph's tasks and arguments.
Set the budget separately on each Distributed worker or MPI rank as needed.
"""
function datadeps_schedule_cache_budget!(entries::Integer)
    entries >= 0 || throw(ArgumentError("schedule cache budget must be non-negative"))
    limit = Int(entries)
    return @lock DATADEPS_DAG_SPECS_LOCK begin
        old = DATADEPS_SCHEDULE_CACHE_MAX_ENTRIES[]
        DATADEPS_SCHEDULE_CACHE_MAX_ENTRIES[] = limit
        for cache in values(DATADEPS_DAG_SPECS)
            excess = length(cache) - limit
            excess > 0 && deleteat!(cache, 1:excess)
        end
        old
    end
end

"""
    datadeps_schedule_cache(scheduler) -> Vector{Pair{DAGSpec, DAGSpecSchedule}}

Returns the schedule cache that `scheduler` should consult for prior schedules
and append newly-computed schedules to. The default implementation returns a
per-scheduler-type cache shared by every task in the process, so a region's
plan is computed once whichever task submits it. Dagger holds
`DATADEPS_DAG_SPECS_LOCK` while it scans or appends to the returned vector.

The default retains at most 64 plans, evicting oldest insertions; configure
this with [`datadeps_schedule_cache_budget!`](@ref). Override this hook to
implement custom lookup/retention strategies (e.g., LRU or task-local caches).
"""
function datadeps_schedule_cache(scheduler::DataDepsScheduler)
    return @lock DATADEPS_DAG_SPECS_LOCK get!(Vector{Pair{DAGSpec, DAGSpecSchedule}},
                                              DATADEPS_DAG_SPECS, typeof(scheduler))
end

# Look `dag_spec` up in `schedule_cache`. Returns `(found, stale)`: `found` is a
# matching plan to reuse, or `nothing`; `stale` is a matching *provisional* plan,
# which the caller replans and then replaces via `_schedule_cache_store!`.
function _schedule_cache_find(scheduler::DataDepsScheduler, schedule_cache, dag_spec::DAGSpec)
    @lock DATADEPS_DAG_SPECS_LOCK for (other_spec, spec_schedule) in schedule_cache
        datadeps_dag_equivalent(scheduler, dag_spec, other_spec) || continue
        return spec_schedule.provisional ? (nothing, spec_schedule) : (spec_schedule, nothing)
    end
    return nothing, nothing
end

# The part of `dag_spec` a cached plan is matched on (see
# `datadeps_dag_equivalent`). The full spec also holds every task, its
# `DTaskSpec` and so its arguments; the cache lives as long as the process, so
# storing those pinned the data of the first region of each shape -- a
# benchmark rebuilding its arrays per trial kept one more trial's arrays alive
# under every caching scheduler, and Gray-Scott ran out of GPU memory.
#
# `DATADEPS_SCHEDULE_CACHE_FULL_SPECS[] = true` stores the full spec instead,
# for tests that take real `DAGSpec` fixtures from the cache.
const DATADEPS_SCHEDULE_CACHE_FULL_SPECS = Ref(false)
function _schedule_cache_key(dag_spec::DAGSpec)
    DATADEPS_SCHEDULE_CACHE_FULL_SPECS[] && return dag_spec
    key = DAGSpec()
    for _ in 1:nv(dag_spec.g)
        add_vertex!(key.g)
    end
    for v in 1:nv(dag_spec.g), w in outneighbors(dag_spec.g, v)
        add_edge!(key.g, v, w)
    end
    merge!(key.id_to_functype, dag_spec.id_to_functype)
    merge!(key.id_to_argtypes, dag_spec.id_to_argtypes)
    merge!(key.id_to_scope, dag_spec.id_to_scope)
    return key
end

# Cache `spec_schedule` for `dag_spec`, in place of `stale` if that is still there.
function _schedule_cache_store!(schedule_cache, dag_spec::DAGSpec,
                                spec_schedule::DAGSpecSchedule,
                                stale::Union{DAGSpecSchedule, Nothing})
    if DATADEPS_SCHEDULE_CACHE_MAX_ENTRIES[] == 0
        @lock DATADEPS_DAG_SPECS_LOCK if DATADEPS_SCHEDULE_CACHE_MAX_ENTRIES[] == 0
            empty!(schedule_cache)
            return
        end
    end
    dag_spec = _schedule_cache_key(dag_spec)
    @lock DATADEPS_DAG_SPECS_LOCK begin
        limit = DATADEPS_SCHEDULE_CACHE_MAX_ENTRIES[]
        if limit == 0
            empty!(schedule_cache)
            return
        end
        idx = stale === nothing ? nothing : findfirst(p -> p.second === stale, schedule_cache)
        if idx === nothing
            push!(schedule_cache, dag_spec => spec_schedule)
        else
            schedule_cache[idx] = dag_spec => spec_schedule
        end
        excess = length(schedule_cache) - limit
        excess > 0 && deleteat!(schedule_cache, 1:excess)
    end
    return
end


### JIT Schedulers ###

"""
    datadeps_schedule_task(scheduler, state, all_procs, all_scope, task_scope, spec, task)

Choose a processor for one task, at launch time.

The default exists for schedulers that implement only
`datadeps_schedule_dag_aot!`: an AOT pass is allowed to leave tasks unplanned,
and does so routinely — `dag_add_task!` stops at the first task consuming
another in-region task's result, and a per-partition build additionally stops
at a producer living in another partition. Those tasks still need a processor,
so they round-robin rather than raising a `MethodError`.
"""
# N.B. Every argument after `sched` is left untyped deliberately. A user
# scheduler's own method is conventionally written with untyped trailing
# arguments (see the `DataDepsScheduler` docs), so narrowing `spec`/`task` here
# would make this method *more* specific in those positions while being *less*
# specific in the first -- neither would dominate, and every such call would be
# an ambiguity error rather than dispatching to the user's method.
function datadeps_schedule_task(sched::DataDepsScheduler, state, all_procs, all_scope,
                                task_scope, spec, task)
    return datadeps_schedule_task(AOT_JIT_FALLBACK[], state, all_procs, all_scope,
                                  task_scope, spec, task)
end


# Default for user-defined schedulers with a zero-arg constructor. Schedulers
# that carry mutable state should specialize `similar` to return a fresh shard
# (used when hierarchical scheduling clones a scheduler per partition).
Base.similar(s::DataDepsScheduler) = typeof(s)()

mutable struct RoundRobinScheduler <: DataDepsScheduler
    proc_idx::Int
    RoundRobinScheduler() = new(1)
end
Base.similar(::RoundRobinScheduler) = RoundRobinScheduler()
# N.B. `state` is accepted but unused, and may be `nothing`: AOT planners
# (e.g. `LayeredScheduler`) reuse this to round-robin within a layer, and at
# planning time no `DataDepsState` exists yet.
function datadeps_schedule_task(sched::RoundRobinScheduler, state::Union{DataDepsState,Nothing}, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    # The rotation may have been advanced over a longer processor list than
    # this one: the AOT JIT fallback is one instance shared by every partition
    # of the sequential hierarchical path, and a user's instance can be reused
    # across regions with different scopes.
    proc_idx = mod1(sched.proc_idx, length(all_procs))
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

# Fallback round-robin state for schedulers that only plan ahead. Task-local so
# the rotation is preserved across the tasks of one region without racing
# between the hierarchical path's concurrent per-partition scheduling tasks.
# The sequential (shared-state) path schedules every partition from one task,
# so there it is shared across partitions whose processor lists differ in
# length; `RoundRobinScheduler` wraps its index into each list for that reason.
const AOT_JIT_FALLBACK = TaskLocalValue{RoundRobinScheduler}(()->RoundRobinScheduler())

struct NaiveScheduler <: DataDepsScheduler end
Base.similar(::NaiveScheduler) = NaiveScheduler()
function datadeps_schedule_task(sched::NaiveScheduler, state::DataDepsState, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    raw_args = map(arg->tochunk(value(arg)), spec.fargs)
    our_proc = remotecall_fetch(1, all_procs, raw_args) do all_procs, raw_args
        Sch.init_eager()
        sch_state = Sch.EAGER_STATE[]

        @lock sch_state.lock begin
            # Calculate costs per processor and select the most optimal
            # FIXME: This should consider any already-allocated slots,
            # whether they are up-to-date, and if not, the cost of moving
            # data to them
            procs, costs = Sch.estimate_task_costs(sch_state, all_procs, nothing, raw_args)
            return first(procs)
        end
    end
    return our_proc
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
        # The measured runtime for this signature lives in the scheduler's
        # MetricsTracker cache, which is owned by worker 1 (where this call
        # runs). Fall back to the same 1s default the cost model uses when no
        # measurement exists yet.
        sig = Sch.signature(f, args)
        snap = MT.snapshot(MT.global_metrics_cache())
        runtime = metrics_lookup_runtime(snap, sig.sig, processor(f), myid())
        return runtime !== nothing ? runtime : UInt64(1000^3)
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

### AOT Schedulers ###

"""
    datadeps_uses_aot(scheduler) -> Bool

Whether `scheduler` plans placements for a whole region ahead of time (i.e. it
has a `datadeps_schedule_dag_aot!` method). Defaults to `false`.

This gates the AOT machinery, and it is not merely an optimization: building a
`DAGSpec` is not free and not side-effect-free. `dag_add_task!` `fetch`es every
`DTask` argument and computes `aliasing` for each argument of each task, on the
submitting process. For a JIT scheduler that never reads the result, that is
`O(tasks x args)` of pure overhead per region, and it forces aliasing to be
resolved locally for data that may live on another worker.

So a scheduler must opt in, and `RoundRobinScheduler`/`NaiveScheduler`/
`UltraScheduler` take exactly the path they did before AOT existed.
"""
datadeps_uses_aot(::DataDepsScheduler) = false


"""
    datadeps_schedule_dag_aot!(scheduler, schedule, dag_spec, all_procs, all_scope)

Plan placements for a whole Datadeps region ahead of time, filling `schedule`
with `DTask => Processor` entries. Leaving an entry unset (or filling nothing
at all) is not an error: `distribute_task!` falls back to per-task JIT
scheduling for any task the AOT pass did not place.

The fallback method does exactly that -- it plans nothing -- so a scheduler
opts into AOT purely by defining a method here.
"""
function datadeps_schedule_dag_aot!(scheduler, schedule, dag_spec, all_procs, all_scope)
    # Fallback to JIT scheduling (done in distribute_task!)
    return
end

### Greedy (EFT) Scheduler ###

"""
    _propagate_aot_time_util!(spec::DTaskSpec, proc::Processor, task_time_ns::Real)

Attach the AOT-computed per-task runtime estimate to `spec.options.time_util`,
so `Sch.has_capacity` uses it directly instead of scanning the metrics snapshot
for a runtime the AOT pass has already computed.

`has_capacity` reads the value as `round(UInt64, time_util[T] * 1000^3)`, so it
is stored keyed by `typeof(proc)` with the runtime in seconds. Non-finite or
non-positive estimates are ignored, leaving `options.time_util` unset so
`has_capacity` takes its usual fallback.

An existing entry for `typeof(proc)` is an explicit hint and takes priority.
Supplied option dictionaries remain caller-owned: adding a missing processor
type copies the map instead of modifying the caller or sibling tasks.
"""
function _propagate_aot_time_util!(spec::DTaskSpec, proc::Processor, task_time_ns::Real)
    task_time_ns > 0 || return
    isfinite(task_time_ns) || return
    time_util_secs = Float64(task_time_ns) / 1e9
    T = typeof(proc)
    if spec.options.time_util === nothing
        spec.options.time_util = Dict{Type,Any}(T => time_util_secs)
    elseif !haskey(spec.options.time_util, T)
        # Explicit user hints take priority. Options may share the caller's
        # dictionary, so adding a missing processor type must not mutate it.
        time_util = copy(spec.options.time_util)
        time_util[T] = time_util_secs
        spec.options.time_util = time_util
    end
    return
end

const GREEDY_DEFAULT_RUNTIME_NS = UInt64(1_000_000_000)
# Bytes per second assumed for a space pair no copy has been timed between.
# The order of any node interconnect (the four-node cluster measured 0.7-1.5
# GB/s between ranks, loopback about the same). It was 1 MB/s, which priced
# an unmeasured copy 1000x above a measured one: in hierarchical mode, where
# a stencil's warm-ups move only halos (too small to time a rate from), a
# plan then charged a task 0.5 s for each cross-rank neighbor tile even on
# its own owner, and since every placement looked that bad the ranking was
# noise -- 49 of 64 tasks on their owner, 540 MB moved per call.
const GREEDY_DEFAULT_TRANSFER_RATE = UInt64(1_000_000_000)
const GREEDY_DEFAULT_OUTPUT_SIZE = UInt64(1_048_576)

# EFTCostCache caches the outputs of every `_eft_runtime_ns` and
# `metrics_lookup_move_rate` call the heuristics would otherwise repeat
# each iteration. Built once at the top of a scheduling pass; every
# subsequent lookup is a bounds-checked array read. Values are byte-identical
# to what the uncached path would compute, so cost-model claims and every
# non-worsening / determinism / correctness invariant are preserved.
"""
    EFTArg

One argument's data, as the EFT cost model sees it: where it starts, how many
bytes moving it costs, and whether the task writes it.

A region's tile arguments are mostly *not* `Chunk`s: a DArray's `chunks` are
the finished `DTask`s that produced each tile, and those reach a task as
`DTask`s from outside the region. Costing only `Chunk`s left every such tile
free to use on any processor, so the planners placed work without regard to
where its data lived -- on a real Cholesky only a chance fraction of the tasks
writing a tile landed on the tile's owner. Each external `DTask` is resolved to
the `Chunk` it produced (it is already finished: `dag_add_task!` fetched it).

A size the handle does not know, or reports as 0, is taken as the region's
typical tile size: under MPI a rank holds only a size-0 placeholder for chunks
another rank owns, and rank 0 plans for every rank.
"""
struct EFTArg
    data_id::Int                  # index into the cache's per-data tables
    writes::Bool
end

struct EFTCostCache
    task_times::Matrix{Float64}
    proc_compatible::Matrix{Bool}
    proc_spaces::Vector{MemorySpace}
    proc_to_idx::Dict{Processor, Int}
    move_rates::Matrix{Float64}
    # Per task, the data its arguments carry (see `EFTArg`) and the in-region
    # producers it consumes by value.
    task_args::Vector{Vector{EFTArg}}
    task_deps::Vector{Vector{Int}}
    # The distinct memory spaces of `all_procs`, each processor's space index
    # among them, and one processor per space (to index `move_rates` by).
    spaces::Vector{MemorySpace}
    proc_space::Vector{Int}
    space_rep::Vector{Int}
    # Per data object: its size, the index of the space it starts in (0 when
    # that is not a space of `all_procs`), and bytes/s from there to each proc.
    data_bytes::Vector{Float64}
    data_src::Vector{Int}
    data_src_rates::Vector{Vector{Float64}}
    # Time between task launches: task `idx` cannot start before
    # `(idx - 1) * release_ns` (see `DATADEPS_RELEASE_NS`).
    release_ns::Float64
end
# A cache with no launch model, as for a region whose tasks all exist up front.
EFTCostCache(task_times, proc_compatible, proc_spaces, proc_to_idx, move_rates,
             task_args, task_deps, spaces, proc_space, space_rep,
             data_bytes, data_src, data_src_rates) =
    EFTCostCache(task_times, proc_compatible, proc_spaces, proc_to_idx, move_rates,
                 task_args, task_deps, spaces, proc_space, space_rep,
                 data_bytes, data_src, data_src_rates, 0.0)

"""
    DATADEPS_RELEASE_NS

The interval, in nanoseconds, at which the region being planned will release
its tasks, which the EFT planners respect as each task's earliest start.

A planner that treats every task as available at time zero schedules the
processors as though they were the bottleneck. In flat mode they are not:
Datadeps launches a region's tasks one at a time, in program order, from one
task -- computing aliasing, allocating remote buffers and spawning copies for
each -- and that launch loop took 75-90% of a region's wall time (1.5 ms per
matmul task at 256^2 tiles, 1.3 ms for Cholesky, 6-9 ms for the stencil, on 4
Distributed processes). A plan that ignores it puts consecutive tasks on one
processor while the others idle until later tasks are released. Respecting
the release order, Greedy's matmul went from 1.06 s to 0.38 s and Cholesky
from 0.48 s to 0.22-0.29 s (RoundRobin: 0.91 s and 0.55 s).

Flat-mode Datadeps sets it from `DATADEPS_LAUNCH_NS_PER_TASK`, its measured
launch rate; elsewhere it is 0, i.e. no launch model.
"""
const DATADEPS_RELEASE_NS = ScopedValue{Float64}(0.0)


"""
    _propagate_aot_time_util_from_cache!(dag_spec, cache, task_idx, proc)

Pull the AOT-computed runtime for `(task_idx, proc)` out of an `EFTCostCache`
the caller already built for its own cost model, and forward it to
`_propagate_aot_time_util!`. A no-op when the cache holds no entry for `proc`.
"""
function _propagate_aot_time_util_from_cache!(dag_spec::DAGSpec, cache::EFTCostCache,
                                              task_idx::Int, proc::Processor)
    proc_idx = get(cache.proc_to_idx, proc, nothing)
    proc_idx === nothing && return
    task_time_ns = cache.task_times[task_idx, proc_idx]
    _propagate_aot_time_util!(dag_spec.id_to_spec[task_idx], proc, task_time_ns)
    return
end

# Single-candidate rows retain the original spec-based lookup without adding
# an escaping Signature box. Multi-candidate rows amortize one prepared
# Signature across their compatible processors.
function _eft_fill_task_times!(task_times, proc_compatible, dag_spec::DAGSpec,
                               all_procs::Vector{Processor}; require_compatible::Bool=false)
    @inbounds for k in 1:nv(dag_spec.g)
        spec = dag_spec.id_to_spec[k]
        task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
        compatible_count = 0
        for (w, proc) in enumerate(all_procs)
            compatible = proc_in_scope(proc, task_scope)
            proc_compatible[k, w] = compatible
            compatible_count += compatible
        end
        require_compatible && compatible_count == 0 && return k
        if compatible_count <= 1
            for (w, proc) in enumerate(all_procs)
                task_times[k, w] = proc_compatible[k, w] ? _eft_runtime_ns(spec, proc) : Float64(GREEDY_DEFAULT_RUNTIME_NS)
            end
        else
            sig = _eft_task_signature(spec)
            for (w, proc) in enumerate(all_procs)
                task_times[k, w] = proc_compatible[k, w] ? _eft_runtime_ns(sig, proc) : Float64(GREEDY_DEFAULT_RUNTIME_NS)
            end
        end
    end
    return 0
end

function _build_eft_cost_cache(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                all_procs::Vector{Processor})
    n_tasks = nv(dag_spec.g)
    n_procs = length(all_procs)

    task_times = Matrix{Float64}(undef, n_tasks, n_procs)
    proc_compatible = Matrix{Bool}(undef, n_tasks, n_procs)
    _eft_fill_task_times!(task_times, proc_compatible, dag_spec, all_procs)

    proc_spaces = MemorySpace[only(memory_spaces(p)) for p in all_procs]
    proc_to_idx = Dict{Processor, Int}(p => i for (i, p) in enumerate(all_procs))

    # Rates between the processors' own spaces, looked up once per space pair.
    space_rates = Dict{MemorySpace, Vector{Float64}}()
    move_rates = zeros(Float64, n_procs, n_procs)
    @inbounds for w1 in 1:n_procs
        rates = get!(() -> _eft_rates_from(snap, proc_spaces[w1], proc_spaces), space_rates, proc_spaces[w1])
        for w2 in 1:n_procs
            move_rates[w1, w2] = rates[w2]
        end
    end

    spaces = unique(proc_spaces)
    proc_space = Int[findfirst(==(sp), spaces) for sp in proc_spaces]
    space_rep = Int[findfirst(==(i), proc_space) for i in eachindex(spaces)]
    task_args, task_deps, data_bytes, data_src, data_src_rates =
        _eft_task_args(snap, dag_spec, proc_spaces, spaces, space_rates)
    return EFTCostCache(task_times, proc_compatible, proc_spaces, proc_to_idx, move_rates,
                        task_args, task_deps, spaces, proc_space, space_rep,
                        data_bytes, data_src, data_src_rates, DATADEPS_RELEASE_NS[])
end

# Bytes/s from `src` to each processor's space; 0 where the spaces coincide.
function _eft_rates_from(snap::MT.MetricsSnapshot, src::MemorySpace,
                         proc_spaces::Vector{MemorySpace})
    rates = zeros(Float64, length(proc_spaces))
    by_dst = Dict{MemorySpace, Float64}()   # one lookup per space, not per proc
    for (w, dst) in enumerate(proc_spaces)
        src == dst && continue
        rates[w] = get!(by_dst, dst) do
            r = metrics_lookup_move_rate(snap, src, dst)
            r === nothing ? Float64(GREEDY_DEFAULT_TRANSFER_RATE) : Float64(r)
        end
    end
    return rates
end

_eft_handle_size(h) = hasproperty(h, :size) ? getproperty(h, :size) : nothing
function _eft_known_size(c::Chunk)
    sz = _eft_handle_size(c.handle)
    (sz === nothing || sz <= 0) && return nothing
    return Float64(sz)
end

# The data behind one argument value, if the cost model can see it: a `Chunk`,
# or the `Chunk` a finished out-of-region `DTask` produced (see `EFTArg`).
function _eft_resolve_chunk(raw, dag_spec::DAGSpec)
    raw isa Chunk && return raw
    if raw isa DTask && !haskey(dag_spec.uid_to_id, raw.uid) && isready(raw)
        r = fetch(raw; raw=true)
        r isa Chunk && return r
    end
    return nothing
end

function _eft_task_args(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                        proc_spaces::Vector{MemorySpace}, spaces::Vector{MemorySpace},
                        space_rates::Dict{MemorySpace, Vector{Float64}})
    n_tasks = nv(dag_spec.g)
    # Pass 1: resolve every argument, and collect the sizes that are known.
    resolved = Vector{Vector{Tuple{Chunk,Bool}}}(undef, n_tasks)
    task_deps = Vector{Vector{Int}}(undef, n_tasks)
    by_uid = Dict{UInt, Union{Chunk, Nothing}}()
    known = Float64[]
    for k in 1:n_tasks
        chunks = Tuple{Chunk,Bool}[]
        deps = Int[]
        for arg in dag_spec.id_to_spec[k].fargs
            raw, arg_deps = unwrap_inout(value(arg))
            if raw isa DTask
                dep_id = get(dag_spec.uid_to_id, raw.uid, nothing)
                if dep_id !== nothing
                    push!(deps, dep_id)
                    continue
                end
            end
            c = raw isa DTask ? get!(() -> _eft_resolve_chunk(raw, dag_spec), by_uid, raw.uid) :
                                _eft_resolve_chunk(raw, dag_spec)
            c === nothing && continue
            writes = any(d -> d[3], arg_deps)
            push!(chunks, (c, writes))
            sz = _eft_known_size(c)
            sz === nothing || push!(known, sz)
        end
        resolved[k] = chunks
        task_deps[k] = deps
    end
    typical = isempty(known) ? Float64(GREEDY_DEFAULT_OUTPUT_SIZE) : Statistics.median(known)

    # Pass 2: one `EFTArg` per argument, with a stable id per data object.
    data_ids = IdDict{Chunk, Int}()
    data_bytes = Float64[]
    data_src = Int[]
    data_src_rates = Vector{Float64}[]
    task_args = Vector{Vector{EFTArg}}(undef, n_tasks)
    for k in 1:n_tasks
        args = EFTArg[]
        for (c, writes) in resolved[k]
            id = get(data_ids, c, 0)
            if id == 0
                id = data_ids[c] = length(data_ids) + 1
                src = memory_space(c)
                push!(data_bytes, something(_eft_known_size(c), typical))
                push!(data_src, something(findfirst(==(src), spaces), 0))
                push!(data_src_rates,
                      get!(() -> _eft_rates_from(snap, src, proc_spaces), space_rates, src))
            end
            push!(args, EFTArg(id, writes))
        end
        task_args[k] = args
    end
    return task_args, task_deps, data_bytes, data_src, data_src_rates
end


"""
    GreedyScheduler <: DataDepsScheduler

A list-scheduling heuristic that assigns each task in topological order to the
processor minimizing its estimated finish time. The cost model uses
`metrics_lookup_runtime_median` for compute and per-input data-ready times built
from chunk sizes and per-(source, destination) transfer rates from
`metrics_lookup_move_rate`. Unlike standard HEFT, which assumes transfers overlap
on dedicated links, a task's inbound transfers are charged to the processor it
runs on, one after another, because that is where Datadeps runs its copy tasks
(see `_eft_ready_and_runtime`).

Decisions are local and never revisited, so the scheduler is fast and scales to
large DAGs but cannot recover from poor early choices. Suitable as a
low-overhead default or as the construction step inside iterative schedulers;
the primitives `greedy_assign_task!`, `greedy_schedule!`, `cost_of_schedule`,
and `ScheduleState` are exposed for that reuse.
"""
struct GreedyScheduler <: DataDepsScheduler end
datadeps_uses_aot(::GreedyScheduler) = true

mutable struct ScheduleState
    task_finish_ns::Dict{Int, Float64}
    task_proc::Dict{Int, Processor}
    # Aggregate readiness: when the processor is *fully* drained, i.e.
    # `maximum(proc_slots[proc])`. Retained as the schedule-level summary and
    # as the makespan input; equals `proc_slots[proc][1]` when concurrency is 1.
    proc_ready_ns::Dict{Processor, Float64}
    # Per-execution-unit readiness: one completion timestamp per concurrent
    # slot (`Dagger.proc_concurrency(proc)` of them). A `ThreadProc` has one
    # slot and behaves exactly as the single-timestamp model did; a multi-stream
    # GPU proc has one slot per stream, so K queued tasks finish in
    # ceil(K/slots) rounds rather than being charged K serial task times.
    # Capacity-aware processor allocation per Sinnen & Sousa 2005 §4.3.
    proc_slots::Dict{Processor, Vector{Float64}}
end

ScheduleState() = ScheduleState(Dict{Int, Float64}(), Dict{Int, Processor}(),
                                Dict{Processor, Float64}(), Dict{Processor, Vector{Float64}}())

function Base.copy(s::ScheduleState)
    return ScheduleState(copy(s.task_finish_ns), copy(s.task_proc), copy(s.proc_ready_ns),
                         Dict{Processor, Vector{Float64}}(k => copy(v) for (k, v) in s.proc_slots))
end

function Base.empty!(s::ScheduleState)
    empty!(s.task_finish_ns)
    empty!(s.task_proc)
    empty!(s.proc_ready_ns)
    empty!(s.proc_slots)
    return s
end

# Reset replay occupancy while retaining each processor's allocated vector.
# A custom processor may change capacity between replays, so resize first.
function _reset_replay_slots!(state::ScheduleState)
    for (proc, slots) in state.proc_slots
        resize!(slots, max(1, Dagger.proc_concurrency(proc)))
        fill!(slots, 0.0)
    end
    return nothing
end

"""
    _slots_for(state, proc) -> Vector{Float64}

Per-slot completion timestamps for `proc`, allocated on first use with one
entry per concurrent execution unit. Entries start at `0.0` (idle).
"""
function _slots_for(state::ScheduleState, proc::Processor)
    slots = get(state.proc_slots, proc, nothing)
    if slots === nothing
        slots = zeros(Float64, max(1, Dagger.proc_concurrency(proc)))
        state.proc_slots[proc] = slots
    end
    return slots
end

# Claim the earliest-free slot on `proc` for a task that cannot start before
# `data_ready_ns`, returning the finish time. Mutates both the slot vector and
# the aggregate `proc_ready_ns`. With one slot this is exactly
# `max(data_ready, proc_ready) + runtime`, i.e. the pre-existing behaviour.
function _claim_slot!(state::ScheduleState, proc::Processor, data_ready_ns::Float64,
                      runtime_ns::Float64)
    slots = _slots_for(state, proc)
    idx = argmin(slots)
    finish = max(data_ready_ns, slots[idx]) + runtime_ns
    slots[idx] = finish
    state.proc_ready_ns[proc] = maximum(slots)
    return finish
end

# Finish time a task would have on `proc` without committing to it.
function _peek_slot(state::ScheduleState, proc::Processor, data_ready_ns::Float64,
                    runtime_ns::Float64)
    slots = get(state.proc_slots, proc, nothing)
    earliest = slots === nothing ? 0.0 : slots[argmin(slots)]
    return max(data_ready_ns, earliest) + runtime_ns
end

# In-place copy: reuse `dst`'s dict buffers instead of allocating fresh ones.
# Used by SA/IG hot loops to avoid per-iteration Dict allocations for the
# candidate/best/current buffers. Equivalent to `dst = copy(src)` in state
# semantics but O(entries) writes with no outer allocations.
function _copy_state!(dst::ScheduleState, src::ScheduleState)
    empty!(dst.task_finish_ns)
    for (k, v) in src.task_finish_ns
        dst.task_finish_ns[k] = v
    end
    empty!(dst.task_proc)
    for (k, v) in src.task_proc
        dst.task_proc[k] = v
    end
    # Reuse slot vectors in place so the SA/IG hot loop stays allocation-free.
    for (k, v) in src.proc_slots
        dv = get(dst.proc_slots, k, nothing)
        if dv === nothing || length(dv) != length(v)
            dst.proc_slots[k] = copy(v)
        else
            copyto!(dv, v)
        end
    end
    if length(dst.proc_slots) != length(src.proc_slots)
        for k in collect(keys(dst.proc_slots))
            haskey(src.proc_slots, k) || delete!(dst.proc_slots, k)
        end
    end
    empty!(dst.proc_ready_ns)
    for (k, v) in src.proc_ready_ns
        dst.proc_ready_ns[k] = v
    end
    return dst
end

Base.isempty(s::ScheduleState) = isempty(s.task_proc)
Base.length(s::ScheduleState) = length(s.task_proc)

function cost_of_schedule(state::ScheduleState)
    isempty(state.task_finish_ns) && return 0.0
    return maximum(values(state.task_finish_ns))
end

"""
    EFTCopies

Where a plan has put valid copies of each data object, and when each becomes
available: `ready[s, d]` for space `s` of `cache.spaces`, `Inf` where there is
no copy. This mirrors what Datadeps does at run time. A read leaves a copy in
the reader's space, so later readers there get the data for free; a write
leaves the writer's copy as the only valid one.

Costing each read as a fresh transfer from one location instead made a tile
read by many tasks look expensive to spread: the plans piled work onto a few
processes (on 4 nodes, 244 of 576 matmul tasks on one rank) and lost to
round-robin placement on matmul and LU.
"""
mutable struct EFTCopies
    const ready::Matrix{Float64}
    # Still only where it started, outside every space of the plan's procs.
    const external::BitVector
    # Copies the plan has committed to so far. Each is a task the launcher
    # spawns before the task that needs it, at the same rate it releases
    # tasks (see `_eft_ready_and_runtime`).
    launched::Int
end

function _eft_copies(cache::EFTCostCache)
    n_data = length(cache.data_bytes)
    copies = EFTCopies(fill(Inf, length(cache.spaces), n_data), falses(n_data), 0)
    @inbounds for d in 1:n_data
        s = cache.data_src[d]
        if s == 0
            copies.external[d] = true
        else
            copies.ready[s, d] = 0.0
        end
    end
    return copies
end

# Which copy of data object `d` a task on processor `w` would read: when that
# copy is ready where it is, and how long moving it to `w` takes (0 if it is
# already there). The copy chosen is the one that could be on `w` first.
function _eft_source(copies::EFTCopies, cache::EFTCostCache, d::Int, w::Int)
    t = cache.proc_space[w]
    best_arr = copies.ready[t, d]
    best_r = best_arr
    best_x = 0.0
    bytes = cache.data_bytes[d]
    @inbounds for s in axes(copies.ready, 1)
        s == t && continue
        r = copies.ready[s, d]
        isinf(r) && continue
        rate = cache.move_rates[cache.space_rep[s], w]
        rate > 0.0 || continue
        x = bytes / rate * 1e9
        if r + x < best_arr
            best_arr, best_r, best_x = r + x, r, x
        end
    end
    if copies.external[d]
        rate = cache.data_src_rates[d][w]
        if rate > 0.0
            x = bytes / rate * 1e9
            x < best_arr && ((best_arr, best_r, best_x) = (x, 0.0, x))
        end
    end
    isinf(best_arr) && return 0.0, 0.0
    return best_r, best_x
end

# When data object `d` could be on processor `w`.
function _eft_arrival_ns(copies::EFTCopies, cache::EFTCostCache, d::Int, w::Int)
    r, x = _eft_source(copies, cache, d, w)
    return r + x
end

"""
    _eft_ready_and_runtime(state, cache, idx, w, copies) -> (ready_ns, busy_ns, ncopies)

When task `idx` could start on processor `w`, how long it would then occupy
`w` (its own runtime plus bringing in every input it does not already have),
and how many copies that placement adds. It cannot start before it is
launched (see `DATADEPS_RELEASE_NS`), and every copy is launched too: the
launcher spawns a task's copies before the task, one launch interval each,
so a placement that needs `k` copies is released `k` intervals later, and
so is every task after it. Without that term, once the hierarchical path's
faster launch was modeled, moving a blocked stencil's tasks off their owners
looked cheap and the planners moved 40% of them (540 MB per call against
RoundRobin's 24 MB on four MPI nodes); with it, a copy costs what it costs
the launcher as well as the receiver.

Datadeps moves an input with a copy task scoped to the *receiving* processor,
so moving data is work that processor does, one copy after another, before
the task can run. The model used to charge only the latest arrival instead, as
a delay during which the processor stayed free: eight inbound tiles cost the
same as one. Running a task away from its data then looked almost free, and
the planners spread a blocked stencil by count -- 21 of 64 tasks on their
output tile's owner, and more data moved than RoundRobin moved. Charged to the
receiver, 60 of 64 land on the owner, and on 4 Distributed processes Greedy's
time relative to RoundRobin went from 1.04x to 0.87x on the stencil, 1.08x to
0.72x on LU and 0.88x to 0.68x on Cholesky.

An in-region producer consumed by value is costed the same way, at the
placeholder output size. Each data argument comes from its nearest valid copy
(see `EFTCopies`); `ready_ns` is when all of those sources are ready.
"""
function _eft_ready_and_runtime(state::ScheduleState, cache::EFTCostCache, idx::Int,
                                w::Int, copies::EFTCopies)
    ready = 0.0
    inbound = 0.0
    ncopies = 0
    @inbounds for dep_id in cache.task_deps[idx]
        dep_proc = get(state.task_proc, dep_id, nothing)
        dep_proc === nothing && continue
        ready = max(ready, get(state.task_finish_ns, dep_id, 0.0))
        rate = cache.move_rates[cache.proc_to_idx[dep_proc], w]
        if rate > 0.0
            inbound += Float64(GREEDY_DEFAULT_OUTPUT_SIZE) / rate * 1e9
            ncopies += 1
        end
    end
    t = cache.proc_space[w]
    @inbounds for a in cache.task_args[idx]
        d = a.data_id
        r, x = _eft_source(copies, cache, d, w)
        ready = max(ready, r)
        inbound += x
        x > 0.0 && (ncopies += 1)
        # A tile written away from its home is copied back at region end
        # (Datadeps restores every written argument to where it started).
        # Charged once, to the placement that first moves it: a later writer
        # on the same space finds the copy there. Without this a writer looked
        # half as expensive to move as it is, and under MPI on four nodes the
        # default-mode plans moved Cholesky's and LU's updates off their tiles
        # (2-4x RoundRobin's traffic, 1.4-1.8x its time).
        home = cache.data_src[d]
        if a.writes && home != 0 && home != t && isinf(copies.ready[t, d])
            rate = cache.move_rates[w, cache.space_rep[home]]
            if rate > 0.0
                inbound += cache.data_bytes[d] / rate * 1e9
                ncopies += 1
            end
        end
    end
    ready = max(ready, (idx - 1 + copies.launched + ncopies) * cache.release_ns)
    return ready, cache.task_times[idx, w] + inbound, ncopies
end

# Record task `idx`, placed on processor `w` and finishing at `finish` after
# `ncopies` copies: what it writes now exists only there; what it reads gains
# a copy there.
function _eft_record_copies!(copies::EFTCopies, cache::EFTCostCache, idx::Int,
                             w::Int, finish::Float64, ncopies::Int=0)
    copies.launched += ncopies
    t = cache.proc_space[w]
    @inbounds for a in cache.task_args[idx]
        a.writes || continue
        d = a.data_id
        copies.ready[:, d] .= Inf
        copies.ready[t, d] = finish
        copies.external[d] = false
    end
    @inbounds for a in cache.task_args[idx]
        a.writes && continue
        d = a.data_id
        copies.ready[t, d] = min(copies.ready[t, d], _eft_arrival_ns(copies, cache, d, w))
    end
    return copies
end

# --- Cached (fast) variants of the EFT helpers ---
# Each cached function has an uncached wrapper below with the original
# signature. The wrapper builds an `EFTCostCache` on demand and delegates,
# so external callers (tests, other packages) see no API change.

function greedy_assign_task!(state::ScheduleState, snap::MT.MetricsSnapshot,
                              dag_spec::DAGSpec, all_procs::Vector{Processor}, idx::Int,
                              cache::EFTCostCache;
                              copies::EFTCopies=_eft_copies(cache))
    spec = dag_spec.id_to_spec[idx]
    n_procs = length(all_procs)

    best_proc = nothing
    best_w = 0
    best_finish = Inf
    best_ncopies = 0
    best_data_ready = 0.0
    best_runtime = 0.0
    @inbounds for w in 1:n_procs
        cache.proc_compatible[idx, w] || continue
        proc = all_procs[w]
        data_ready_ns, runtime_ns, ncopies = _eft_ready_and_runtime(state, cache, idx, w, copies)
        finish = _peek_slot(state, proc, data_ready_ns, runtime_ns)
        if finish < best_finish
            best_finish = finish
            best_proc = proc
            best_w = w
            best_data_ready = data_ready_ns
            best_runtime = runtime_ns
            best_ncopies = ncopies
        end
    end

    if best_proc === nothing
        task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
        throw(Sch.SchedulingException("GreedyScheduler: no compatible processor for task $idx (scope: $task_scope)"))
    end

    state.task_proc[idx] = best_proc
    # Commit to the slot that produced `best_finish`; `_claim_slot!` recomputes
    # the same value from the same earliest-free slot.
    state.task_finish_ns[idx] = _claim_slot!(state, best_proc, best_data_ready, best_runtime)
    _eft_record_copies!(copies, cache, idx, best_w, state.task_finish_ns[idx], best_ncopies)
    return best_proc
end

"""
    greedy_assign_task_randomized!(state, snap, dag_spec, all_procs, idx, cache, rng; alpha)

Stochastic variant of [`greedy_assign_task!`](@ref) used only by IG's
reconstruction path. Instead of always taking the single lowest-EFT processor
(strict `<`, fully deterministic), it builds a restricted candidate list of
every compatible processor whose peeked finish time is within `(1+alpha)` of
the best, then picks one uniformly at random.

This is what gives Iterated Greedy a real search neighborhood. With the
deterministic `greedy_assign_task!`, `_replay_schedule!` provably reproduces
the greedy seed exactly on every iteration (preserved tasks stay at their
original procs, destroyed tasks are re-derived identically), so IG could never
improve on Greedy — its neighborhood was a single point. Randomized
reconstruction is the stochastic-construction step of Ruiz & Stützle (2007);
`alpha=0` samples uniformly among equal-best candidates.

Uses the same K-slot peek/claim helpers as `greedy_assign_task!`, so capacity
accounting is identical; only the choice among near-best procs differs.
"""
function greedy_assign_task_randomized!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                        dag_spec::DAGSpec, all_procs::Vector{Processor},
                                        idx::Int, cache::EFTCostCache,
                                        rng::Random.AbstractRNG;
                                        alpha::Float64=IG_DEFAULT_ALPHA,
                                        copies::EFTCopies=_eft_copies(cache))
    spec = dag_spec.id_to_spec[idx]
    n_procs = length(all_procs)

    # Single pass: peek every compatible proc, remember what `_claim_slot!`
    # will need (data_ready, runtime), and track the best finish. Peeking does
    # not mutate slot state, so all candidates are evaluated against the same
    # partial schedule — exactly as the deterministic variant does.
    cand = Tuple{Processor,Float64,Float64,Float64,Int}[]
    best_finish = Inf
    @inbounds for w in 1:n_procs
        cache.proc_compatible[idx, w] || continue
        proc = all_procs[w]
        data_ready_ns, runtime_ns, ncopies = _eft_ready_and_runtime(state, cache, idx, w, copies)
        finish = _peek_slot(state, proc, data_ready_ns, runtime_ns)
        push!(cand, (proc, data_ready_ns, runtime_ns, finish, ncopies))
        finish < best_finish && (best_finish = finish)
    end

    if isempty(cand)
        task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
        throw(Sch.SchedulingException("IteratedGreedyScheduler: no compatible processor for task $idx (scope: $task_scope)"))
    end

    # Uniform choice among candidates within the RCL threshold, via reservoir
    # sampling so no second allocation is needed. `best_finish` is always
    # in-threshold, so at least one candidate is always selectable.
    threshold = best_finish * (1.0 + alpha)
    chosen = cand[1]
    n_in = 0
    @inbounds for c in cand
        if c[4] <= threshold
            n_in += 1
            if rand(rng) * n_in < 1.0   # replace with probability 1/n_in
                chosen = c
            end
        end
    end

    proc, dr, rt, _, nc = chosen
    state.task_proc[idx] = proc
    state.task_finish_ns[idx] = _claim_slot!(state, proc, dr, rt)
    _eft_record_copies!(copies, cache, idx, cache.proc_to_idx[proc], state.task_finish_ns[idx], nc)
    return proc
end

function greedy_assign_task!(state::ScheduleState, snap::MT.MetricsSnapshot,
                              dag_spec::DAGSpec, all_procs::Vector{Processor}, idx::Int)
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    return greedy_assign_task!(state, snap, dag_spec, all_procs, idx, cache)
end

function greedy_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                          dag_spec::DAGSpec, all_procs::Vector{Processor};
                          task_order::Union{Nothing, AbstractVector{Int}}=nothing,
                          cache::Union{EFTCostCache, Nothing}=nothing)
    if cache === nothing
        cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    end
    order = task_order === nothing ? (1:nv(dag_spec.g)) : task_order
    # Track where the plan leaves copies of each data object as we go, so a
    # later consumer is costed from the nearest one, after its writer finishes
    # (see `EFTCopies`). Index order is a valid topological order, so every
    # writer is placed before its consumers.
    copies = _eft_copies(cache)
    for idx in order
        greedy_assign_task!(state, snap, dag_spec, all_procs, idx, cache; copies)
    end
    return state
end

function datadeps_schedule_dag_aot!(scheduler::GreedyScheduler, schedule, dag_spec, all_procs, all_scope)
    snap = MT.snapshot(MT.global_metrics_cache())
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    state = ScheduleState()
    greedy_schedule!(state, snap, dag_spec, all_procs; cache=cache)
    for idx in 1:nv(dag_spec.g)
        task = dag_spec.id_to_task[idx]
        proc = state.task_proc[idx]
        schedule[task] = proc
        # Propagate our AOT-computed per-task runtime to Sch's fast path.
        _propagate_aot_time_util_from_cache!(dag_spec, cache, idx, proc)
    end
    return
end

# Original (uncached) arg-ready helpers with unchanged 5-arg signatures.
# Kept because tests exercise them directly.

function _greedy_earliest_data_ready_ns(snap, dag_spec::DAGSpec, spec,
                                          target_space::MemorySpace, state::ScheduleState)
    earliest_ns = 0.0
    for arg in spec.fargs
        raw_val, _ = unwrap_inout(value(arg))
        ready_ns = _greedy_arg_ready_time_ns(raw_val, snap, dag_spec, target_space, state)
        if ready_ns > earliest_ns
            earliest_ns = ready_ns
        end
    end
    return earliest_ns
end

function _greedy_arg_ready_time_ns(val::Chunk, snap::MT.MetricsSnapshot, ::DAGSpec,
                                    target_space::MemorySpace, ::ScheduleState)
    source_space = memory_space(val)
    source_space == target_space && return 0.0
    size_bytes = something(_eft_known_size(val), Float64(GREEDY_DEFAULT_OUTPUT_SIZE))
    rate_lookup = metrics_lookup_move_rate(snap, source_space, target_space)
    rate = rate_lookup === nothing ? GREEDY_DEFAULT_TRANSFER_RATE : rate_lookup
    return size_bytes / Float64(rate) * 1e9
end

function _greedy_arg_ready_time_ns(val::DTask, snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                    target_space::MemorySpace, state::ScheduleState)
    dep_id = get(dag_spec.uid_to_id, val.uid, nothing)
    if dep_id === nothing
        # Produced outside the region: cost the data it carries (see `EFTArg`).
        c = _eft_resolve_chunk(val, dag_spec)
        return c === nothing ? 0.0 : _greedy_arg_ready_time_ns(c, snap, dag_spec, target_space, state)
    end
    dep_proc = get(state.task_proc, dep_id, nothing)
    dep_proc === nothing && return 0.0
    dep_finish = get(state.task_finish_ns, dep_id, 0.0)
    source_space = only(memory_spaces(dep_proc))
    source_space == target_space && return dep_finish
    rate_lookup = metrics_lookup_move_rate(snap, source_space, target_space)
    rate = rate_lookup === nothing ? GREEDY_DEFAULT_TRANSFER_RATE : rate_lookup
    transfer_ns = Float64(GREEDY_DEFAULT_OUTPUT_SIZE) / Float64(rate) * 1e9
    return dep_finish + transfer_ns
end

function _greedy_arg_ready_time_ns(::Any, ::MT.MetricsSnapshot, ::DAGSpec,
                                    ::MemorySpace, ::ScheduleState)
    return 0.0
end



### Iterated Greedy ###

const IG_DEFAULT_N_ITERS = 32
const IG_DEFAULT_DESTROY_FRAC = 0.30
# Ruiz & Stützle (2005/2007) §3.4 tune the destruction size to a *fixed count*
# d, with d=4 the best-performing level (not statistically different from 3 or
# 5; very low and very high d are significantly worse). Our DAGs are small
# (K=10..64), so we keep `destroy_frac` as an escape hatch but cap the actual
# count at `IG_DEFAULT_DESTROY_COUNT`, which yields d=4 for K>=14 and d=3 at
# K=10 -- both within the paper's tuned-optimal band.
const IG_DEFAULT_DESTROY_COUNT = 4
# Ruiz & Stützle §3.2 use an SA-like acceptance criterion with a *constant*
# temperature (eq. 1, after Osman & Potts 1989):
#   Temperature = T * (sum_ij p_ij) / (n * m * 10) = T * mean(p_ij) / 10
# with T the only acceptance parameter. Their §3.4 DOE finds T=0.5 best (0.0 =
# strict/greedy acceptance stagnates). We compute the mean over compatible
# (task, proc) runtimes; see `_ig_acceptance_temperature`.
const IG_DEFAULT_TEMPERATURE = 0.5
# Restricted-candidate-list width for IG's stochastic reconstruction: a
# destroyed task is placed uniformly at random among processors whose EFT is
# within `(1+IG_DEFAULT_ALPHA)` of the best. `alpha=0` samples among
# equal-best candidates. NOTE: Ruiz & Stützle's construction is deterministic
# NEH best-insertion; the sequence-position neighborhood of the flowshop makes
# that construction non-trivial. Task->processor assignment has no such
# neighborhood (a re-derived task returns to the same proc under pinned
# predecessors), so we randomize the construction GRASP-style to give IG a real
# search space. This is a deliberate adaptation, not the paper's mechanism.
const IG_DEFAULT_ALPHA = 0.10
# `Inf` disables the wall-clock stop; callers (e.g. benchmarks) opt in by
# passing a finite budget.
const IG_DEFAULT_TIME_LIMIT_SEC = Inf

# Ruiz & Stützle §3.2 eq. (1): constant acceptance temperature proportional to
# the mean per-task work. Averaged over compatible (task, proc) pairs only, so
# the `GREEDY_DEFAULT_RUNTIME_NS` placeholders written for incompatible pairs
# in the cost cache do not inflate the scale.
function _ig_acceptance_temperature(cache::EFTCostCache, temperature::Float64)
    total = 0.0
    count = 0
    n_tasks, n_procs = size(cache.task_times)
    @inbounds for k in 1:n_tasks, w in 1:n_procs
        cache.proc_compatible[k, w] || continue
        total += cache.task_times[k, w]
        count += 1
    end
    count == 0 && return 0.0
    return temperature * (total / count) / 10.0
end

"""
    IteratedGreedyScheduler{S<:DataDepsScheduler} <: DataDepsScheduler

Iterated Greedy (Ruiz & Stützle 2007) on top of an inner DAG-AOT scheduler.

Starts from the inner scheduler's full schedule, then repeats: destroy a
random fraction of task assignments, reinsert them in topological order via
`greedy_assign_task!`, and keep the new schedule iff its `cost_of_schedule`
improves on the best-so-far. The inner scheduler is consulted only to build
the seed schedule through its AOT hook and per-task fallback; per-iteration
reinsertion always uses the greedy primitive. Missing AOT placements use the
inner scheduler's JIT hook. Unavailable or scope-incompatible placements are
rejected before refinement. The iteration cost is `O(K · W)`.

The best-so-far result only improves. The current search incumbent may accept
worsening neighbors with a constant-temperature probability, allowing the
search to leave a local optimum without worsening the returned result.

Fields:
- `inner::S`            — initial-solution provider (default `GreedyScheduler`).
- `n_iters::Int`        — destroy/reinsert cycles per call.
- `destroy_frac::Float64` — fraction of tasks destroyed per cycle, in (0, 1].
- `rng::Random.AbstractRNG` — RNG used for destroy-set sampling.
- `time_limit_sec::Float64` — wall-clock stop, checked between iterations.
                              `Inf` (default) disables the stop; a finite
                              value returns the best-so-far the moment the
                              budget is exceeded, so the scheduler always
                              terminates within one iteration of the limit.

The schedule cache is delegated to `inner` so entries are partitioned by
inner-scheduler type, matching the `TimedScheduler` wrapper convention used
elsewhere in this file.
"""
struct IteratedGreedyScheduler{S<:DataDepsScheduler, R<:Random.AbstractRNG} <: DataDepsScheduler
    inner::S
    n_iters::Int
    destroy_frac::Float64
    rng::R
    time_limit_sec::Float64

    function IteratedGreedyScheduler(inner::S;
                                     n_iters::Integer=IG_DEFAULT_N_ITERS,
                                     destroy_frac::Real=IG_DEFAULT_DESTROY_FRAC,
                                     rng::R=Random.default_rng(),
                                     time_limit_sec::Real=IG_DEFAULT_TIME_LIMIT_SEC) where {S<:DataDepsScheduler, R<:Random.AbstractRNG}
        n_iters >= 0 || throw(ArgumentError("IteratedGreedyScheduler: n_iters must be ≥ 0, got $n_iters"))
        (destroy_frac > 0 && destroy_frac <= 1) ||
            throw(ArgumentError("IteratedGreedyScheduler: destroy_frac must be in (0, 1], got $destroy_frac"))
        time_limit_sec > 0 || throw(ArgumentError("IteratedGreedyScheduler: time_limit_sec must be > 0, got $time_limit_sec"))
        return new{S, R}(inner, Int(n_iters), Float64(destroy_frac), rng, Float64(time_limit_sec))
    end
end

IteratedGreedyScheduler(; kwargs...) = IteratedGreedyScheduler(GreedyScheduler(); kwargs...)

# Hierarchical scheduling calls `similar` per partition to avoid sharing mutable
# state (esp. the RNG) across the parallel per-partition scheduling tasks. Deep-
# copy the RNG so each partition-shard produces independent, race-free samples;
# recursively call `similar` on the inner scheduler so its own mutable state is
# refreshed too. Static configuration (n_iters, destroy_frac) carries through
# unchanged so the shard's behaviour matches the original's.
datadeps_uses_aot(::IteratedGreedyScheduler) = true
Base.similar(s::IteratedGreedyScheduler) =
    IteratedGreedyScheduler(similar(s.inner);
                            n_iters=s.n_iters,
                            destroy_frac=s.destroy_frac,
                            rng=copy(s.rng),
                            time_limit_sec=s.time_limit_sec)

# Forward equivalence / cache / argspec hooks so cache reuse is partitioned by
# the inner scheduler's type, not by IG's own wrapper type. Same idea as the
# bench's TimedScheduler wrapper.
datadeps_schedule_cache(sched::IteratedGreedyScheduler) =
    datadeps_schedule_cache(sched.inner)
datadeps_dag_equivalent(sched::IteratedGreedyScheduler, dspec1::DAGSpec, dspec2::DAGSpec) =
    datadeps_dag_equivalent(sched.inner, dspec1, dspec2)
datadeps_argspec_equivalent(sched::IteratedGreedyScheduler, a1::DatadepsArgSpec, a2::DatadepsArgSpec) =
    datadeps_argspec_equivalent(sched.inner, a1, a2)
datadeps_ainfo_equivalent(sched::IteratedGreedyScheduler, a1::AbstractAliasing, a2::AbstractAliasing) =
    datadeps_ainfo_equivalent(sched.inner, a1, a2)

"""
    iterated_greedy_step!(state, snap, dag_spec, all_procs, destroyed)

Reconstruct `state` by replaying every task index not in `destroyed` at its
existing `task_proc` assignment, then assigning each destroyed task via
`greedy_assign_task!`. Both passes walk task IDs in increasing order, which
is a valid topological order since `dag_add_task!` appends parents before
children.

Mutates and returns `state`. The caller is responsible for providing a
freshly-`copy(prev_state)` if the previous state must be preserved on
rejection.
"""
# Take all arguments after the function. `spec.fargs` is a `Tuple` for typed
# tasks (`DTaskSpec{true}`) and a `Vector{Argument}` otherwise. `Base.view`
# is not defined for `Tuple`, so `@view fargs[2:end]` breaks under typed
# tasks; use `Base.tail` for the tuple case (zero allocation) and a view
# for the vector case.
_eft_tail_args(fargs::Tuple) = Base.tail(fargs)
_eft_tail_args(fargs::AbstractVector) = @view fargs[2:end]

# Diagnostics for the signature lookup: set `DAGGER_TRACE_EFT_LOOKUP=1` to
# count hits/misses and dump the first few missed signatures. Gated behind a
# `Ref{Bool}` load because `_eft_runtime_ns` runs O(tasks x procs) times.
const TRACE_EFT_LOOKUP = Ref{Union{Nothing,Bool}}(nothing)
const EFT_LOOKUP_HITS = Threads.Atomic{Int}(0)
const EFT_LOOKUP_MISSES = Threads.Atomic{Int}(0)
function trace_eft_lookup()
    tr = TRACE_EFT_LOOKUP[]
    tr === nothing || return tr
    tr = get(ENV, "DAGGER_TRACE_EFT_LOOKUP", "0") != "0"
    TRACE_EFT_LOOKUP[] = tr
    return tr
end

# `spec.fargs` carry datadeps annotations (`In`/`Out`/`InOut`/`Deps`), which are
# stripped before the task executes. `Sch.signature` resolves an annotated arg
# through `chunktype(::InOut{T}) where T = T` -- a *type-level* unwrap that
# yields the `Chunk{...}` type parameter and cannot recurse further. The
# recorded signature, built at execution time, sees a bare `Chunk` instance and
# so resolves through `chunktype(c::Chunk) = c.chunktype` to the materialized
# type (e.g. `Matrix{Float64}`). Unwrapping the annotation here hands
# `Sch.signature` the same bare `Chunk` the write side saw, so both sides
# construct an identical signature and `LookupExact(SignatureMetric(), sig)` can
# match. Without this every lookup misses all four tiers of
# `_runtime_lookup_chain` and every task falls back to
# `GREEDY_DEFAULT_RUNTIME_NS`, flattening the cost model.
_eft_unwrap_arg(arg) = with_value(arg, first(unwrap_inout(value(arg))))

@inline function _eft_task_signature(spec)
    f = _eft_unwrap_arg(spec.fargs[1])
    tail = map(_eft_unwrap_arg, _eft_tail_args(spec.fargs))
    return Sch.signature(f, tail)
end
_eft_runtime_ns(spec, proc::Processor) = _eft_runtime_ns(_eft_task_signature(spec), proc)

@inline function _eft_runtime_ns(sig::Signature, proc::Processor)
    worker_id = root_worker_id(proc)
    # From the running per-signature summary (see `CostSummary`), not the
    # per-task cache: that cache keeps only the most recent tasks, so for a
    # region larger than its bound the signatures that ran first had no
    # samples left by planning time and fell to the placeholder. The summary
    # has the same fallback chain (exact processor, type on this worker,
    # type, any) and costs one lookup per (task, candidate processor).
    runtime_lookup = runtime_estimate(global_cost_summary(), sig.hash, proc, worker_id)
    if trace_eft_lookup()
        if runtime_lookup === nothing
            n = Threads.atomic_add!(EFT_LOOKUP_MISSES, 1)
            n < 5 && @warn "EFT lookup MISS" sig proc
        else
            Threads.atomic_add!(EFT_LOOKUP_HITS, 1)
        end
    end
    return runtime_lookup === nothing ? Float64(GREEDY_DEFAULT_RUNTIME_NS) : Float64(runtime_lookup)
end

# Replays the schedule in increasing task-index order: destroyed tasks are
# reassigned via `greedy_assign_task!`; preserved tasks keep their proc but
# their finish times are recomputed fresh from the now-current state. The
# recompute (rather than preserving stale finish times) is required for SA
# to evaluate ΔC against the schedule's true makespan.
function _replay_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                            dag_spec::DAGSpec, all_procs::Vector{Processor},
                            destroyed::Union{AbstractSet{Int},Nothing},
                            cache::EFTCostCache;
                            rng::Union{Nothing,Random.AbstractRNG}=nothing,
                            alpha::Float64=IG_DEFAULT_ALPHA)
    # Only the finish-time and proc-ready-time dicts need to be cleared for a
    # fresh replay; `task_proc` is either overwritten by `greedy_assign_task!`
    # (destroyed tasks) or read as the previous assignment (preserved tasks).
    # Since the loop walks task ids in increasing order and each iteration
    # only reads/writes `task_proc[idx]` for its own idx, there is no aliasing
    # hazard from skipping the copy.
    #
    # `rng === nothing` (the default) reconstructs destroyed tasks with the
    # deterministic `greedy_assign_task!` — used by every non-IG caller,
    # including SA (which always passes an empty `destroyed` set). When an rng
    # is supplied (IG only), destroyed tasks use the randomized variant so IG
    # actually searches. Greedy is untouched: `greedy_schedule!` never routes
    # through here.
    empty!(state.task_finish_ns)
    empty!(state.proc_ready_ns)
    _reset_replay_slots!(state)

    # Same data-location model as `greedy_schedule!`, so a replayed seed costs
    # exactly what the seed did and IG/SA compare like with like.
    copies = _eft_copies(cache)
    @inbounds for idx in 1:nv(dag_spec.g)
        if destroyed !== nothing && idx in destroyed
            if rng === nothing
                greedy_assign_task!(state, snap, dag_spec, all_procs, idx, cache; copies)
            else
                greedy_assign_task_randomized!(state, snap, dag_spec, all_procs, idx, cache, rng;
                                               alpha=alpha, copies)
            end
        else
            proc = state.task_proc[idx]
            w = get(cache.proc_to_idx, proc, 0)
            spec = dag_spec.id_to_spec[idx]
            ncopies = 0
            if w == 0
                target_space = only(memory_spaces(proc))
                data_ready_ns = _greedy_earliest_data_ready_ns(snap, dag_spec, spec, target_space, state)
                runtime_ns = _eft_runtime_ns(spec, proc)
            else
                data_ready_ns, runtime_ns, ncopies = _eft_ready_and_runtime(state, cache, idx, w, copies)
            end
            state.task_finish_ns[idx] = _claim_slot!(state, proc, data_ready_ns, runtime_ns)
            w == 0 || _eft_record_copies!(copies, cache, idx, w, state.task_finish_ns[idx], ncopies)
        end
    end
    return state
end

# Backward-compat wrapper: builds a cache on demand for callers (tests etc.)
# that use the historical 5-arg signature.
function _replay_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                            dag_spec::DAGSpec, all_procs::Vector{Processor},
                            destroyed::AbstractSet{Int})
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    return _replay_schedule!(state, snap, dag_spec, all_procs, destroyed, cache)
end

function iterated_greedy_step!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                dag_spec::DAGSpec, all_procs::Vector{Processor},
                                destroyed::AbstractSet{Int},
                                cache::EFTCostCache;
                                rng::Union{Nothing,Random.AbstractRNG}=nothing,
                                alpha::Float64=IG_DEFAULT_ALPHA)
    return _replay_schedule!(state, snap, dag_spec, all_procs, destroyed, cache; rng=rng, alpha=alpha)
end

function iterated_greedy_step!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                dag_spec::DAGSpec, all_procs::Vector{Processor},
                                destroyed::AbstractSet{Int})
    return _replay_schedule!(state, snap, dag_spec, all_procs, destroyed)
end

"""
    iterated_greedy_schedule!(state, snap, dag_spec, all_procs;
                              n_iters, destroy_frac, rng) -> ScheduleState

Run IG on top of an already-initialized `state` (typically produced by the
inner scheduler's pass). Returns the best `ScheduleState` found across
`n_iters` destroy/reinsert cycles, judged by `cost_of_schedule`.

Exposed as a primitive (alongside `greedy_schedule!`) so future schedulers
(SA, hybrid IG+SA pipelines) can drive it directly without instantiating an
`IteratedGreedyScheduler`.
"""
function iterated_greedy_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                    dag_spec::DAGSpec, all_procs::Vector{Processor};
                                    n_iters::Integer=IG_DEFAULT_N_ITERS,
                                    destroy_frac::Real=IG_DEFAULT_DESTROY_FRAC,
                                    rng::Random.AbstractRNG=Random.default_rng(),
                                    cache::Union{EFTCostCache, Nothing}=nothing,
                                    time_limit_sec::Real=IG_DEFAULT_TIME_LIMIT_SEC)
    n_iters >= 0 || throw(ArgumentError("iterated_greedy_schedule!: n_iters must be ≥ 0"))
    (destroy_frac > 0 && destroy_frac <= 1) ||
        throw(ArgumentError("iterated_greedy_schedule!: destroy_frac must be in (0, 1]"))
    time_limit_sec > 0 || throw(ArgumentError("iterated_greedy_schedule!: time_limit_sec must be > 0"))
    n_tasks = nv(dag_spec.g)
    (n_tasks == 0 || n_iters == 0) && return state
    if cache === nothing
        cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    end

    # Two tracked solutions, per Ruiz & Stützle §3.2 (and standard SA/ILS):
    #   `best_*`      — best found so far; only ever improves; returned.
    #   `incumbent_*` — the current solution the search walks from; the SA-like
    #                   acceptance criterion may move it *uphill* to escape
    #                   local optima. Destruction always operates on the
    #                   incumbent, not on best. Conflating the two (accepting a
    #                   worse solution *into* best) would forfeit the guarantee
    #                   that IG never returns worse than its greedy seed.
    best_state = copy(state)
    best_cost = cost_of_schedule(best_state)
    incumbent = copy(state)
    incumbent_cost = best_cost

    # Reset in place via `_copy_state!` to avoid Dict allocations in the loop.
    candidate = copy(state)

    # Ruiz & Stützle §3.4: fixed destruction count d=4, capped at K. See
    # `IG_DEFAULT_DESTROY_COUNT`. `destroy_frac` is retained as an escape hatch.
    n_destroy = max(1, ceil(Int, destroy_frac * n_tasks))
    n_destroy = min(n_destroy, IG_DEFAULT_DESTROY_COUNT, n_tasks)

    # Constant acceptance temperature, eq. (1). Zero temperature recovers strict
    # (greedy) acceptance.
    temperature = _ig_acceptance_temperature(cache, IG_DEFAULT_TEMPERATURE)

    # Shared buffers reused across iters to avoid allocations.
    perm_buf = collect(1:n_tasks)
    destroyed = Set{Int}()
    sizehint!(destroyed, n_destroy)

    # Wall-clock guard checked once per outer iteration. Elapsed nanoseconds
    # are computed as `time_ns() - start_ns` (unsigned subtraction, so no
    # overflow arithmetic on the deadline itself). `Inf` disables the guard
    # by setting `budget_ns` to the maximum representable `UInt64`, ensuring
    # the comparison never trips.
    start_ns = time_ns()
    budget_ns = isinf(time_limit_sec) ? typemax(UInt64) :
                round(UInt64, time_limit_sec * 1e9)

    for _ in 1:n_iters
        (time_ns() - start_ns) >= budget_ns && break
        # Sample `n_destroy` distinct task IDs uniformly at random. Doing a
        # partial Fisher–Yates on perm_buf is O(n_destroy) and avoids
        # allocating a fresh randperm vector each iter.
        @inbounds for i in 1:n_destroy
            j = rand(rng, i:n_tasks)
            perm_buf[i], perm_buf[j] = perm_buf[j], perm_buf[i]
        end
        empty!(destroyed)
        @inbounds for i in 1:n_destroy
            push!(destroyed, perm_buf[i])
        end

        # Destruct + (randomized) reconstruct from the *incumbent*.
        _copy_state!(candidate, incumbent)
        iterated_greedy_step!(candidate, snap, dag_spec, all_procs, destroyed, cache; rng=rng)
        new_cost = cost_of_schedule(candidate)

        # Track best-so-far (monotone).
        if new_cost < best_cost
            _copy_state!(best_state, candidate)
            best_cost = new_cost
        end

        # SA-like acceptance into the incumbent, eq. (1). Better always accepted;
        # worse accepted with probability exp(-ΔC / temperature).
        ΔC = new_cost - incumbent_cost
        if ΔC < 0 || (temperature > 0 && rand(rng) < exp(-ΔC / temperature))
            _copy_state!(incumbent, candidate)
            incumbent_cost = new_cost
        end
    end
    return best_state
end

# Keep the common Greedy seed direct: it can reuse the already-built EFT
# cache instead of building a second cost table through the generic AOT hook.
_ig_seed!(::GreedyScheduler, state::ScheduleState, snap, dag::DAGSpec,
          procs::Vector{Processor}, scope, cache::EFTCostCache) =
    greedy_schedule!(state, snap, dag, procs; cache)

function _ig_seed!(inner::DataDepsScheduler, state::ScheduleState, snap, dag::DAGSpec,
                    procs::Vector{Processor}, scope, cache::EFTCostCache)
    seed = Dict{DTask,Processor}()
    if datadeps_uses_aot(inner)
        datadeps_schedule_dag_aot!(inner, seed, dag, procs, scope)
    end
    jit_state = DataDepsState()
    for idx in 1:nv(dag.g)
        task = dag.id_to_task[idx]
        spec = dag.id_to_spec[idx]
        proc = get(seed, task, nothing)
        if proc === nothing
            any(@view cache.proc_compatible[idx, :]) ||
                throw(Sch.SchedulingException("IteratedGreedyScheduler: no compatible seed processor for task $idx"))
            task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
            proc = datadeps_schedule_task(inner, jit_state, procs, scope, task_scope, spec, task)
        end
        w = get(cache.proc_to_idx, proc, 0)
        if w == 0 || !cache.proc_compatible[idx, w]
            throw(Sch.SchedulingException("IteratedGreedyScheduler: inner selected an unavailable or incompatible processor for task $idx"))
        end
        state.task_proc[idx] = proc
    end
    # Cost the provider's placements under the same model as every later IG
    # candidate; `nothing` means no assignments are destroyed during replay.
    return _replay_schedule!(state, snap, dag, procs, nothing, cache)
end

function datadeps_schedule_dag_aot!(scheduler::IteratedGreedyScheduler,
                                    schedule, dag_spec, all_procs, all_scope)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return

    snap = MT.snapshot(MT.global_metrics_cache())
    # Build the cost cache once and share it between the greedy seed and IG.
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)

    state = ScheduleState()
    _ig_seed!(scheduler.inner, state, snap, dag_spec, all_procs, all_scope, cache)

    state = iterated_greedy_schedule!(state, snap, dag_spec, all_procs;
                                      time_limit_sec=scheduler.time_limit_sec,
                                       n_iters=scheduler.n_iters,
                                       destroy_frac=scheduler.destroy_frac,
                                       rng=scheduler.rng,
                                       cache=cache)

    @inbounds for idx in 1:n_tasks
        task = dag_spec.id_to_task[idx]
        proc = state.task_proc[idx]
        schedule[task] = proc
        _propagate_aot_time_util_from_cache!(dag_spec, cache, idx, proc)
    end
    return
end

### Simulated Annealing ###

# Defaults follow Orsila, Salminen, Hämäläinen 2008 §4.3 and §5.3.
const SA_DEFAULT_Q = 0.95
# Orsila §4.3: k widens the closed-form temperature range [Tf, T0] (Eq. 18/19).
# Suitable values are [1, 9]; k=1 gives ~27% final-level worsening acceptance,
# k=2 ~12%. Orsila et al. (2007) use k=2 -- "reaches a local minimum more
# likely in the end, but is more expensive than k=1" -- so k=2 is the paper's
# own thoroughness/cost tradeoff and is adopted here. (Note: k does not help
# cross the GPU cost cliff; a 250x off-GPU move is rejected at any in-range T.)
const SA_DEFAULT_K = 2.0
const SA_DEFAULT_N_RESTARTS = 1
const SA_TF_FLOOR = 1e-12
# Probability that a proposed SA move targets a critical-path task rather than
# a uniformly-random one (Orsila §3.7.1 ECP move; Wild et al. 2003 report it
# "significantly better than single move with directed acyclic graphs").
const SA_ECP_BIAS_PROB = 0.5
# See `IG_DEFAULT_TIME_LIMIT_SEC`. When SA wraps an IG seed inside
# `datadeps_schedule_dag_aot!(::SimulatedAnnealingScheduler, ...)`, both the
# seed and the SA refinement have separate clocks governed by their own
# `time_limit_sec` fields. Their worst-case budgets add, as documented below.
const SA_DEFAULT_TIME_LIMIT_SEC = Inf

"""
    SimulatedAnnealingScheduler{S<:DataDepsScheduler, R<:Random.AbstractRNG} <: DataDepsScheduler

Simulated annealing (Kirkpatrick et al. 1983) over the same EFT cost model
used by `GreedyScheduler` and `IteratedGreedyScheduler`. The algorithm
follows the best-practice parameterization of Orsila et al. (2008):
geometric cooling, normalized inverse exponential acceptance, coupled
temperature-and-rejection termination, and the closed-form temperature
range of their §4.3 derived from the per-(task, processor) runtime
distribution.

Fields:
- `inner::S`            — initial-solution provider. Default
                          `IteratedGreedyScheduler()` so SA refines an
                          already-improved seed. Only
                          `GreedyScheduler` and `IteratedGreedyScheduler`
                          inners are honored as seed sources; any other
                          subtype is treated as a Greedy seed.
- `q::Float64`          — geometric cooling factor in (0, 1).
- `k::Float64`          — coefficient `k > 0` in Orsila §4.3 Eqs. 18, 19.
- `n_restarts::Int`     — independent SA runs, each seeded from the
                          best-known solution so far (Orsila §5.3 rule 7).
- `time_limit_sec::Float64` — wall-clock stop for the SA pipeline in
                          `datadeps_schedule_dag_aot!`, checked between
                          restarts and once per cooling level. `Inf`
                          (default) disables the stop; a finite value
                          returns the best-so-far state once the budget
                          is exceeded. When an `IteratedGreedyScheduler`
                          seed is used, the seed observes its own
                          `time_limit_sec`; the two budgets are summed
                          (worst-case), matching Julian's requested
                          "quick-and-dirty" semantics.
- `rng::R`              — RNG used for moves and acceptance sampling.
                          The `rng` is mutated during scheduling, so a
                          single `SimulatedAnnealingScheduler` instance
                          must not be shared across concurrent
                          `spawn_datadeps` blocks.

The schedule cache and DAG-equivalence hooks are delegated to `inner`, so
cached schedules remain partitioned per inner-scheduler type.
"""
struct SimulatedAnnealingScheduler{S<:DataDepsScheduler, R<:Random.AbstractRNG} <: DataDepsScheduler
    inner::S
    q::Float64
    k::Float64
    n_restarts::Int
    rng::R
    time_limit_sec::Float64

    function SimulatedAnnealingScheduler(inner::S;
                                          q::Real=SA_DEFAULT_Q,
                                          k::Real=SA_DEFAULT_K,
                                          n_restarts::Integer=SA_DEFAULT_N_RESTARTS,
                                          rng::R=Random.default_rng(),
                                          time_limit_sec::Real=SA_DEFAULT_TIME_LIMIT_SEC) where {S<:DataDepsScheduler, R<:Random.AbstractRNG}
        (0 < q < 1) || throw(ArgumentError("SimulatedAnnealingScheduler: q must be in (0, 1), got $q"))
        k > 0 || throw(ArgumentError("SimulatedAnnealingScheduler: k must be > 0, got $k"))
        n_restarts >= 1 || throw(ArgumentError("SimulatedAnnealingScheduler: n_restarts must be ≥ 1, got $n_restarts"))
        time_limit_sec > 0 || throw(ArgumentError("SimulatedAnnealingScheduler: time_limit_sec must be > 0, got $time_limit_sec"))
        return new{S, R}(inner, Float64(q), Float64(k), Int(n_restarts), rng, Float64(time_limit_sec))
    end
end

SimulatedAnnealingScheduler(; kwargs...) =
    SimulatedAnnealingScheduler(IteratedGreedyScheduler(); kwargs...)

# See the note on `similar(::IteratedGreedyScheduler)`: hierarchical scheduling
# hands each partition its own scheduler shard, so we deep-copy the RNG and
# recursively refresh the inner scheduler, while preserving the parameterisation
# (q, k, n_restarts).
datadeps_uses_aot(::SimulatedAnnealingScheduler) = true
Base.similar(s::SimulatedAnnealingScheduler) =
    SimulatedAnnealingScheduler(similar(s.inner);
                                 q=s.q, k=s.k, n_restarts=s.n_restarts,
                                 rng=copy(s.rng),
                                 time_limit_sec=s.time_limit_sec)

datadeps_schedule_cache(sched::SimulatedAnnealingScheduler) =
    datadeps_schedule_cache(sched.inner)
datadeps_dag_equivalent(sched::SimulatedAnnealingScheduler, dspec1::DAGSpec, dspec2::DAGSpec) =
    datadeps_dag_equivalent(sched.inner, dspec1, dspec2)
datadeps_argspec_equivalent(sched::SimulatedAnnealingScheduler, a1::DatadepsArgSpec, a2::DatadepsArgSpec) =
    datadeps_argspec_equivalent(sched.inner, a1, a2)
datadeps_ainfo_equivalent(sched::SimulatedAnnealingScheduler, a1::AbstractAliasing, a2::AbstractAliasing) =
    datadeps_ainfo_equivalent(sched.inner, a1, a2)

# Cost-matrix aggregates for the Orsila §4.3 closed-form T0/Tf.
struct SAEnergyParams
    t_min::Float64
    t_max::Float64
    t_min_sum::Float64
    t_max_sum::Float64
end

function _sa_compatible_procs(spec, all_procs::Vector{Processor})
    task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
    return filter(p -> proc_in_scope(p, task_scope), all_procs)
end

function _sa_compute_energy_params(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                    all_procs::Vector{Processor},
                                    cache::EFTCostCache)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return SAEnergyParams(0.0, 0.0, 0.0, 0.0)
    n_procs = length(all_procs)

    t_min = Inf
    t_max = 0.0
    t_min_sum = 0.0
    t_max_sum = 0.0

    @inbounds for idx in 1:n_tasks
        task_min = Inf
        task_max = 0.0
        any_compat = false
        for w in 1:n_procs
            cache.proc_compatible[idx, w] || continue
            any_compat = true
            r = cache.task_times[idx, w]
            r < task_min && (task_min = r)
            r > task_max && (task_max = r)
        end
        if !any_compat
            throw(Sch.SchedulingException("SimulatedAnnealingScheduler: no compatible processor for task $idx"))
        end

        t_min = min(t_min, task_min)
        t_max = max(t_max, task_max)
        t_min_sum += task_min
        t_max_sum += task_max
    end

    return SAEnergyParams(t_min, t_max, t_min_sum, t_max_sum)
end

function _sa_compute_energy_params(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                    all_procs::Vector{Processor})
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    return _sa_compute_energy_params(snap, dag_spec, all_procs, cache)
end

# Normalized inverse exponential acceptance (Orsila Eq. 6). ΔC = 0 yields
# P = 0.5 by design (Orsila §3.3.1), letting SA drift between equally-good
# solutions.
function _sa_accept(ΔC::Float64, T::Float64, C0::Float64, rng::Random.AbstractRNG)
    ΔC < 0 && return true
    denom = C0 * T
    denom <= 0 && return false
    arg = ΔC / denom
    arg > 700.0 && return false   # exp(arg) overflows; P ≈ 0
    return rand(rng) < 1.0 / (1.0 + exp(arg))
end

# Single-task move per Orsila §3.6.1. The current proc is excluded from
# the alternative set (Orsila §3.6) so the move is never a no-op when the
# task has at least one other compatible proc.
# Orsila §3.7.1 ECP (Enhanced Critical Path) move: bias task selection toward
# the critical path -- the chain of largest cumulative compute+communication,
# which determines the makespan. `task_finish_ns` is the exact per-task finish
# under the current schedule, so a task's finish time is a direct proxy for how
# close it is to the critical-path tail (the sink has the maximum finish).
#
# Rather than always taking the single max-finish task (which would retry the
# same sink on every biased move, wasting diversity), we roulette-select with
# probability proportional to finish time: every task on or near the critical
# path is a likely target, the sink most likely, off-path tasks rarely. With
# probability `1 - SA_ECP_BIAS_PROB` we fall back to a uniform pick to keep the
# neighborhood ergodic.
function _sa_select_task_ecp(candidate::ScheduleState, n_tasks::Int,
                             rng::Random.AbstractRNG)
    if rand(rng) < SA_ECP_BIAS_PROB
        total = 0.0
        @inbounds for idx in 1:n_tasks
            total += get(candidate.task_finish_ns, idx, 0.0)
        end
        if total > 0.0
            threshold = rand(rng) * total
            acc = 0.0
            @inbounds for idx in 1:n_tasks
                acc += get(candidate.task_finish_ns, idx, 0.0)
                acc >= threshold && return idx
            end
        end
    end
    return rand(rng, 1:n_tasks)
end

function _sa_propose_neighbor!(candidate::ScheduleState, snap::MT.MetricsSnapshot,
                                dag_spec::DAGSpec, all_procs::Vector{Processor},
                                rng::Random.AbstractRNG,
                                cache::EFTCostCache)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return candidate

    task_idx = _sa_select_task_ecp(candidate, n_tasks, rng)
    current_proc = candidate.task_proc[task_idx]
    n_procs = length(all_procs)

    # Uniformly pick a scope-compatible proc different from the current one,
    # using the cache's compatibility matrix. First count alternatives to
    # size the sample; then step through and take the pick-th match.
    n_alt = 0
    @inbounds for w in 1:n_procs
        cache.proc_compatible[task_idx, w] || continue
        all_procs[w] === current_proc && continue
        n_alt += 1
    end
    n_alt == 0 && return candidate   # forced assignment; no-op move

    pick = rand(rng, 1:n_alt)
    new_proc = current_proc
    seen = 0
    @inbounds for w in 1:n_procs
        cache.proc_compatible[task_idx, w] || continue
        all_procs[w] === current_proc && continue
        seen += 1
        if seen == pick
            new_proc = all_procs[w]
            break
        end
    end
    candidate.task_proc[task_idx] = new_proc

    _replay_schedule!(candidate, snap, dag_spec, all_procs, Set{Int}(), cache)
    return candidate
end

"""
    simulated_annealing_schedule!(state, snap, dag_spec, all_procs;
                                  q, k, n_restarts, rng) -> ScheduleState

SA refinement on top of an already-initialized `state`. Returns the best
`ScheduleState` found across `n_restarts` independent runs, each judged by
`cost_of_schedule` and accepted via Orsila's normalized inverse exponential
rule. The initial and final temperatures are derived in closed form from
the snapshot's EFT cost matrix per Orsila §4.3:

    T0 = k * t_max / t_min_sum         (Eq. 18)
    Tf = t_min / (k * t_max_sum)       (Eq. 19)

Inner-loop length is `L = K · max(W − 1, 1)` (§5.3 rule 1), termination is
the coupled `Temp(i) ≤ Tf ∧ R ≥ Rmax` with `Rmax = L` (§3.9.6, §5.3
rule 4), and the best-known solution is preserved across restarts so SA
never returns a state worse than `state`.

Exposed as a primitive (alongside `greedy_schedule!` and
`iterated_greedy_schedule!`) for reuse by hybrid pipelines.
"""
function simulated_annealing_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                        dag_spec::DAGSpec, all_procs::Vector{Processor};
                                        q::Real=SA_DEFAULT_Q, k::Real=SA_DEFAULT_K,
                                        n_restarts::Integer=SA_DEFAULT_N_RESTARTS,
                                        rng::Random.AbstractRNG=Random.default_rng(),
                                        cache::Union{EFTCostCache, Nothing}=nothing,
                                        time_limit_sec::Real=SA_DEFAULT_TIME_LIMIT_SEC)
    (0 < q < 1) || throw(ArgumentError("simulated_annealing_schedule!: q must be in (0, 1)"))
    k > 0 || throw(ArgumentError("simulated_annealing_schedule!: k must be > 0"))
    n_restarts >= 1 || throw(ArgumentError("simulated_annealing_schedule!: n_restarts must be ≥ 1"))
    time_limit_sec > 0 || throw(ArgumentError("simulated_annealing_schedule!: time_limit_sec must be > 0"))

    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return state

    if cache === nothing
        cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    end
    params = _sa_compute_energy_params(snap, dag_spec, all_procs, cache)

    # Guarding the closed-form against divide-by-zero / degenerate ranges.
    (params.t_min_sum <= 0 || params.t_max_sum <= 0) && return state

    T0 = Float64(k) * params.t_max / params.t_min_sum
    Tf = max(params.t_min / (Float64(k) * params.t_max_sum), SA_TF_FLOOR)
    T0 <= Tf && return state

    W = length(all_procs)
    L = max(1, n_tasks * max(W - 1, 1))   # Orsila §5.3 rule 1
    Rmax = L                              # Orsila §5.3 rule 4
    C0 = max(cost_of_schedule(state), 1.0)   # Orsila §3.5.4

    overall_best = copy(state)
    overall_best_cost = cost_of_schedule(overall_best)


    current = copy(overall_best)
    candidate = copy(overall_best)
    best_in_run = copy(overall_best)

    # Safety cap on iterations per restart (16× the expected count).
    expected_levels = max(1, ceil(Int, log(Tf / T0) / log(Float64(q))))
    max_iters_per_restart = 16 * L * expected_levels

    # See the note on the same construction in `iterated_greedy_schedule!`:
    # single `time_ns()` origin, unsigned elapsed subtraction, `Inf` disables
    # via `typemax(UInt64)` so the check never trips. Inner check is placed
    # at the top of the SA loop so a hit returns the current best-so-far
    # without spending another neighbour proposal.
    start_ns = time_ns()
    budget_ns = isinf(time_limit_sec) ? typemax(UInt64) :
                round(UInt64, time_limit_sec * 1e9)

    for _ in 1:n_restarts
        (time_ns() - start_ns) >= budget_ns && break
        _copy_state!(current, overall_best)
        current_cost = overall_best_cost
        _copy_state!(best_in_run, current)
        best_in_run_cost = current_cost

        T = T0
        R = 0
        iters_at_level = 0
        total_iters = 0

        while true
            (T <= Tf && R >= Rmax) && break
            total_iters >= max_iters_per_restart && break
            (time_ns() - start_ns) >= budget_ns && break

            _copy_state!(candidate, current)
            _sa_propose_neighbor!(candidate, snap, dag_spec, all_procs, rng, cache)
            new_cost = cost_of_schedule(candidate)
            ΔC = new_cost - current_cost

            if _sa_accept(ΔC, T, C0, rng)
                # Swap references: `current` now points at candidate's buffer
                # (the accepted state), `candidate` holds the old current's
                # buffer (stale data, overwritten by _copy_state! next iter).
                current, candidate = candidate, current
                current_cost = new_cost
                if current_cost < best_in_run_cost
                    _copy_state!(best_in_run, current)
                    best_in_run_cost = current_cost
                end
                R = 0
            else
                R += 1
            end

            iters_at_level += 1
            total_iters += 1
            if iters_at_level >= L
                T *= Float64(q)
                iters_at_level = 0
            end
        end

        if best_in_run_cost < overall_best_cost
            _copy_state!(overall_best, best_in_run)
            overall_best_cost = best_in_run_cost
        end
    end

    _copy_state!(state, overall_best)
    return state
end

function datadeps_schedule_dag_aot!(scheduler::SimulatedAnnealingScheduler,
                                    schedule, dag_spec, all_procs, all_scope)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return

    snap = MT.snapshot(MT.global_metrics_cache())

    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)

    seed_state = ScheduleState()
    greedy_schedule!(seed_state, snap, dag_spec, all_procs; cache=cache)

    if scheduler.inner isa IteratedGreedyScheduler
        ig = scheduler.inner
        seed_state = iterated_greedy_schedule!(seed_state, snap, dag_spec, all_procs;
                                                n_iters=ig.n_iters,
                                                destroy_frac=ig.destroy_frac,
                                                rng=ig.rng,
                                                cache=cache,
                                                time_limit_sec=ig.time_limit_sec)
    end

    final_state = simulated_annealing_schedule!(seed_state, snap, dag_spec, all_procs;
                                                 q=scheduler.q, k=scheduler.k,
                                                 n_restarts=scheduler.n_restarts,
                                                 rng=scheduler.rng,
                                                 cache=cache,
                                                 time_limit_sec=scheduler.time_limit_sec)

    @inbounds for idx in 1:n_tasks
        task = dag_spec.id_to_task[idx]
        proc = final_state.task_proc[idx]
        schedule[task] = proc
        _propagate_aot_time_util_from_cache!(dag_spec, cache, idx, proc)
    end
    return
end

### MILP ###

# Constant fallback matching the heuristics' per-edge transfer model.
# `dag_add_task!` defers within-DAG DTask args so per-edge chunk sizes are
# not recoverable from the `DAGSpec`; kept as a hook for future MILP
# variants that plug in an affinity-based size estimate.
_milp_edge_size_bytes(::DAGSpec, ::Int, ::Int) = GREEDY_DEFAULT_OUTPUT_SIZE

function _milp_transfer_time_ns(snap::MT.MetricsSnapshot,
                                 source_space::MemorySpace, dest_space::MemorySpace,
                                 size_bytes::UInt64)
    source_space == dest_space && return 0.0
    rate = metrics_lookup_move_rate(snap, source_space, dest_space)
    rate === nothing && (rate = GREEDY_DEFAULT_TRANSFER_RATE)
    return Float64(size_bytes) / Float64(rate) * 1e9
end

"""
    JuMPScheduler(optimizer; Z=10.0, time_limit_sec=60.0) <: DataDepsScheduler

Exact MILP scheduler that solves the basic formulation in §Mathematical
programming specification of the paper (also DagScheduler.jl README): bi-linear
penalty linearisation, sequential big-M execution constraint, makespan
objective. Provides provably optimal schedules for small instances and
ground-truth reference for measuring the optimality gap of `GreedyScheduler`,
`IteratedGreedyScheduler` and `SimulatedAnnealingScheduler`.

This scheduler is implemented as a package extension that loads only when
`JuMP` is available. A separate solver package (e.g. `HiGHS`, `Gurobi`) must
also be loaded and its `Optimizer` passed as the first argument.

Fields:
- `optimizer`         — solver constructor passed to `JuMP.Model`.
- `Z::Float64`        — weight on `t_last_end` in the objective (default `10.0`,
                        matches DagScheduler.jl).
- `time_limit_sec`    — solver wall-clock budget in seconds (default `60.0`).

Usage:
```julia
using Dagger, JuMP, HiGHS
Dagger.with_options(scheduler=Dagger.JuMPScheduler(HiGHS.Optimizer)) do
    ...
end
```

Loading order is enforced at construction time; without `JuMP` loaded the
constructor raises an informative `ArgumentError`.
"""
struct JuMPScheduler <: DataDepsScheduler
    optimizer::Any
    Z::Float64
    time_limit_sec::Float64

    function JuMPScheduler(optimizer; Z::Real=10.0, time_limit_sec::Real=60.0)
        if Base.get_extension(@__MODULE__, :JuMPExt) === nothing
            throw(ArgumentError("JuMPScheduler requires JuMP to be loaded. Run `using JuMP` (and a solver package such as HiGHS) before constructing this scheduler."))
        end
        time_limit_sec > 0 || throw(ArgumentError("JuMPScheduler: time_limit_sec must be > 0, got $time_limit_sec"))
        return new(optimizer, Float64(Z), Float64(time_limit_sec))
    end
end

# See the note on `similar(::IteratedGreedyScheduler)`. `JuMPScheduler` has no
# mutable state and only immutable config fields; return a fresh instance with
# the same configuration so hierarchical partition shards behave identically
# to the original.
datadeps_uses_aot(::JuMPScheduler) = true
Base.similar(s::JuMPScheduler) =
    JuMPScheduler(s.optimizer; Z=s.Z, time_limit_sec=s.time_limit_sec)

# `datadeps_schedule_dag_aot!(::JuMPScheduler, ...)` lives in ext/JuMPExt.jl;
# the constructor prevents instantiation without the extension.
const OPT_DEFAULT_MILP_THRESHOLD = 12

"""
    OptimizingScheduler{R<:Random.AbstractRNG} <: DataDepsScheduler

Adaptive DAG scheduler that dispatches to `JuMPScheduler` for small
instances and to `SimulatedAnnealingScheduler` seeded from
`IteratedGreedyScheduler` for larger ones. The
MILP path is used when `K ≤ milp_threshold`, the `optimizer` argument is
non-`nothing`, and the JuMP extension is loaded; otherwise the
heuristic pipeline `SA(IG(Greedy))` runs regardless of `K`. Sub-schedulers
are constructed fresh per invocation with the fields below forwarded
verbatim, so the same `OptimizingScheduler` instance can adapt across
`spawn_datadeps` blocks with different `K`.

Fields:
- `optimizer`               — solver constructor (e.g. `HiGHS.Optimizer`)
                              or `nothing` to disable the MILP path.
- `milp_threshold::Int`     — inclusive upper bound on `K` for the MILP
                              path.
- `milp_time_limit_sec`     — forwarded to `JuMPScheduler`.
- `milp_Z`                  — forwarded to `JuMPScheduler`.
- `ig_n_iters`              — forwarded to `IteratedGreedyScheduler`.
- `ig_destroy_frac`         — forwarded to `IteratedGreedyScheduler`.
- `ig_time_limit_sec`       — forwarded to `IteratedGreedyScheduler`
                              (heuristic path). `Inf` disables the stop.
- `sa_q`                    — forwarded to `SimulatedAnnealingScheduler`.
- `sa_k`                    — forwarded to `SimulatedAnnealingScheduler`.
- `sa_n_restarts`           — forwarded to `SimulatedAnnealingScheduler`.
- `sa_time_limit_sec`       — forwarded to `SimulatedAnnealingScheduler`
                              (heuristic path). `Inf` disables the stop.
- `rng::R`                  — RNG shared by IG and SA on the heuristic
                              path; unused on the MILP path.
"""
struct OptimizingScheduler{R<:Random.AbstractRNG} <: DataDepsScheduler
    optimizer::Any
    milp_threshold::Int
    milp_time_limit_sec::Float64
    milp_Z::Float64
    ig_n_iters::Int
    ig_destroy_frac::Float64
    ig_time_limit_sec::Float64
    sa_q::Float64
    sa_k::Float64
    sa_n_restarts::Int
    sa_time_limit_sec::Float64
    rng::R

    function OptimizingScheduler(;
        optimizer=nothing,
        milp_threshold::Integer=OPT_DEFAULT_MILP_THRESHOLD,
        milp_time_limit_sec::Real=60.0,
        milp_Z::Real=10.0,
        ig_n_iters::Integer=IG_DEFAULT_N_ITERS,
        ig_destroy_frac::Real=IG_DEFAULT_DESTROY_FRAC,
        ig_time_limit_sec::Real=IG_DEFAULT_TIME_LIMIT_SEC,
        sa_q::Real=SA_DEFAULT_Q,
        sa_k::Real=SA_DEFAULT_K,
        sa_n_restarts::Integer=SA_DEFAULT_N_RESTARTS,
        sa_time_limit_sec::Real=SA_DEFAULT_TIME_LIMIT_SEC,
        rng::R=Random.default_rng(),
    ) where {R<:Random.AbstractRNG}
        milp_threshold >= 0 || throw(ArgumentError("OptimizingScheduler: milp_threshold must be ≥ 0, got $milp_threshold"))
        milp_time_limit_sec > 0 || throw(ArgumentError("OptimizingScheduler: milp_time_limit_sec must be > 0, got $milp_time_limit_sec"))
        ig_n_iters >= 0 || throw(ArgumentError("OptimizingScheduler: ig_n_iters must be ≥ 0, got $ig_n_iters"))
        (0 < ig_destroy_frac && ig_destroy_frac <= 1) ||
            throw(ArgumentError("OptimizingScheduler: ig_destroy_frac must be in (0, 1], got $ig_destroy_frac"))
        ig_time_limit_sec > 0 || throw(ArgumentError("OptimizingScheduler: ig_time_limit_sec must be > 0, got $ig_time_limit_sec"))
        (0 < sa_q && sa_q < 1) || throw(ArgumentError("OptimizingScheduler: sa_q must be in (0, 1), got $sa_q"))
        sa_k > 0 || throw(ArgumentError("OptimizingScheduler: sa_k must be > 0, got $sa_k"))
        sa_n_restarts >= 1 || throw(ArgumentError("OptimizingScheduler: sa_n_restarts must be ≥ 1, got $sa_n_restarts"))
        sa_time_limit_sec > 0 || throw(ArgumentError("OptimizingScheduler: sa_time_limit_sec must be > 0, got $sa_time_limit_sec"))

        return new{R}(
            optimizer,
            Int(milp_threshold),
            Float64(milp_time_limit_sec),
            Float64(milp_Z),
            Int(ig_n_iters),
            Float64(ig_destroy_frac),
            Float64(ig_time_limit_sec),
            Float64(sa_q),
            Float64(sa_k),
            Int(sa_n_restarts),
            Float64(sa_time_limit_sec),
            rng,
        )
    end
end

# See the note on `similar(::IteratedGreedyScheduler)`. `OptimizingScheduler`
# doesn't own an inner scheduler instance (it constructs the underlying
# JuMP/SA/IG/Greedy pipeline fresh per invocation), so only the RNG needs a
# deep copy; every other field is immutable configuration and is forwarded
# verbatim.
datadeps_uses_aot(::OptimizingScheduler) = true

# The cost-model planners all read per-signature runtimes (see
# `datadeps_plan_informed`).
datadeps_plan_informed(::Union{GreedyScheduler, IteratedGreedyScheduler,
                               SimulatedAnnealingScheduler, OptimizingScheduler},
                       dag_spec) = _eft_plan_informed(dag_spec)

Base.similar(s::OptimizingScheduler) =
    OptimizingScheduler(; optimizer=s.optimizer,
                          milp_threshold=s.milp_threshold,
                          milp_time_limit_sec=s.milp_time_limit_sec,
                          milp_Z=s.milp_Z,
                          ig_n_iters=s.ig_n_iters,
                          ig_destroy_frac=s.ig_destroy_frac,
                          ig_time_limit_sec=s.ig_time_limit_sec,
                          sa_q=s.sa_q,
                          sa_k=s.sa_k,
                          sa_n_restarts=s.sa_n_restarts,
                          sa_time_limit_sec=s.sa_time_limit_sec,
                          rng=copy(s.rng))

"""
    opt_uses_milp(sched::OptimizingScheduler, n_tasks::Integer) -> Bool

Return `true` when `sched` would dispatch a DAG of `n_tasks` tasks through
the MILP path (i.e. `JuMPScheduler`), and `false` when it would use the
heuristic pipeline `SimulatedAnnealingScheduler(IteratedGreedyScheduler(GreedyScheduler()))`.

The MILP path is taken iff all of the following hold:
- `n_tasks ≤ sched.milp_threshold`
- `sched.optimizer !== nothing`
- the JuMP package extension is loaded (`Base.get_extension(Dagger, :JuMPExt)` non-`nothing`)

Exposed so callers and tests can predict routing without invoking the
scheduler.
"""
function opt_uses_milp(sched::OptimizingScheduler, n_tasks::Integer)
    return n_tasks <= sched.milp_threshold &&
           sched.optimizer !== nothing &&
           Base.get_extension(@__MODULE__, :JuMPExt) !== nothing
end

function datadeps_schedule_dag_aot!(sched::OptimizingScheduler, schedule, dag_spec, all_procs, all_scope)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return

    if opt_uses_milp(sched, n_tasks)
        sub = JuMPScheduler(sched.optimizer;
                            Z=sched.milp_Z,
                            time_limit_sec=sched.milp_time_limit_sec)
    else
        ig = IteratedGreedyScheduler(GreedyScheduler();
                                     n_iters=sched.ig_n_iters,
                                     destroy_frac=sched.ig_destroy_frac,
                                     rng=sched.rng,
                                     time_limit_sec=sched.ig_time_limit_sec)
        sub = SimulatedAnnealingScheduler(ig;
                                          q=sched.sa_q,
                                          k=sched.sa_k,
                                          n_restarts=sched.sa_n_restarts,
                                          rng=sched.rng,
                                          time_limit_sec=sched.sa_time_limit_sec)
    end

    datadeps_schedule_dag_aot!(sub, schedule, dag_spec, all_procs, all_scope)
    return
end

struct LayeredScheduler <: DataDepsScheduler end
datadeps_uses_aot(::LayeredScheduler) = true
function datadeps_schedule_dag_aot!(scheduler::LayeredScheduler, schedule, dag_spec, all_procs, all_scope)
    layer = 1
    layer_data = Vector{Any}()
    layers = Vector{Vector{Int}}()
    push!(layers, Vector{Int}())
    for idx in 1:nv(dag_spec.g)
        spec = dag_spec.id_to_spec[idx]

        # Get the raw arguments for this task
        task_raw_args = Vector{Any}()
        for arg in spec.fargs
            arg, deps = unwrap_inout(value(arg))
            for (dep_mod, readdep, writedep) in deps
                # We only care about write dependencies
                writedep || continue

                raw_arg = arg isa DTask ? fetch(arg; raw=true) : arg

                push!(task_raw_args, raw_arg)
            end
        end

        # Determine if this task stays in this layer
        if any(raw_arg -> raw_arg in layer_data, task_raw_args)
            # Generate new layer
            layer += 1
            empty!(layer_data)
            push!(layers, Vector{Int}())
        end

        # Add our data and this task to the current layer
        append!(layer_data, task_raw_args)
        push!(layers[layer], idx)
    end

    # Perform round-robin scheduling within each layer
    for layer in layers
        sub_scheduler = RoundRobinScheduler()
        for idx in layer
            spec = dag_spec.id_to_spec[idx]
            task = dag_spec.id_to_task[idx]
            task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
            our_proc = datadeps_schedule_task(sub_scheduler, nothing, all_procs, all_scope, task_scope, spec, task)
            schedule[task] = our_proc
        end
    end
end
