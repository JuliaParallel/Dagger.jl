struct DataDepsTaskQueue{Scheduler<:DataDepsScheduler} <: AbstractTaskQueue
    # The queue above us
    upper_queue::AbstractTaskQueue
    # The set of tasks that have already been seen
    seen_tasks::Union{Vector{DTaskPair},Nothing}
    # The data-dependency graph of all tasks
    g::Union{SimpleDiGraph{Int},Nothing}
    # The mapping from task to graph ID
    task_to_id::Union{Dict{DTask,Int},Nothing}
    # Which scheduler to use to assign tasks to processors
    scheduler::Scheduler

    function DataDepsTaskQueue(upper_queue; scheduler::DataDepsScheduler)
        seen_tasks = DTaskPair[]
        g = SimpleDiGraph()
        task_to_id = Dict{DTask,Int}()
        return new{typeof(scheduler)}(upper_queue, seen_tasks, g, task_to_id, scheduler)
    end
end

function enqueue!(queue::DataDepsTaskQueue, pair::DTaskPair)
    push!(queue.seen_tasks, pair)
end
function enqueue!(queue::DataDepsTaskQueue, pairs::Vector{DTaskPair})
    append!(queue.seen_tasks, pairs)
end

const DATADEPS_CURRENT_TASK = TaskLocalValue{Union{DTask,Nothing}}(Returns(nothing))

# Tag for datadeps-internal tasks (copies, frees) launched outside the user
# task queue. Under uniform (MPI) execution every task needs a unique,
# rank-uniform tag for its P2P transfers; under Distributed this is unused.
datadeps_task_tag() = uniform_execution() ? UInt32(to_tag()) : nothing

"""
    spawn_datadeps(f::Base.Callable)

Constructs a "datadeps" (data dependencies) region and calls `f` within it.
Dagger tasks launched within `f` may wrap their arguments with `In`, `Out`, or
`InOut` to indicate whether the task will read, write, or read+write that
argument, respectively. These argument dependencies will be used to specify
which tasks depend on each other based on the following rules:

- Dependencies across unrelated arguments are independent; only dependencies on arguments which overlap in memory synchronize with each other
- `InOut` is the same as `In` and `Out` applied simultaneously, and synchronizes with the union of the `In` and `Out` effects
- Any two or more `In` dependencies do not synchronize with each other, and may execute in parallel
- An `Out` dependency synchronizes with any previous `In` and `Out` dependencies
- An `In` dependency synchronizes with any previous `Out` dependencies
- If unspecified, an `In` dependency is assumed

In general, the result of executing tasks following the above rules will be
equivalent to simply executing tasks sequentially and in order of submission.
Of course, if dependencies are incorrectly specified, undefined behavior (and
unexpected results) may occur.

Unlike other Dagger tasks, tasks executed within a datadeps region are allowed
to write to their arguments when annotated with `Out` or `InOut`
appropriately.

At the end of executing `f`, `spawn_datadeps` will wait for all launched tasks
to complete, rethrowing the first error, if any. The result of `f` will be
returned from `spawn_datadeps`.
"""
function spawn_datadeps(f::Base.Callable; static::Bool=true,
                        traversal::Symbol=:inorder,
                        scheduler::Union{DataDepsScheduler,Nothing}=nothing,
                        aliasing::Bool=true,
                        launch_wait::Union{Bool,Nothing}=nothing,
                        hierarchical::Union{Bool,Nothing}=nothing)
    if !static
        throw(ArgumentError("Dynamic scheduling is no longer available"))
    end
    if traversal != :inorder
        throw(ArgumentError("Traversal order is no longer configurable, and always :inorder"))
    end
    if !aliasing
        throw(ArgumentError("Aliasing analysis is no longer optional"))
    end
    # The region's slot arenas (see `SlotPool`) are freed once every task it
    # launched has finished, since a failed task would never let a dependent
    # free task run. When the region succeeds, `wait_all` has waited for them
    # all; when a task fails, it rethrows right away, possibly with others
    # still running, so the arenas are freed in the background once those end.
    arenas = if current_acceleration() isa DistributedAcceleration &&
                _slot_arenas_eager_queue(get_options(:task_queue, DefaultTaskQueue()))
        RegionSlotArenas()
    else
        nothing
    end
    ok = false
    try
        result = with(DATADEPS_REGION_ARENAS => arenas) do
            _spawn_datadeps_region(f, scheduler, launch_wait, hierarchical)
        end
        ok = true
        return result
    finally
        if arenas !== nothing
            ok ? free_region_arenas!(arenas) : free_region_arenas_when_done!(arenas)
        end
    end
end
function _spawn_datadeps_region(f, scheduler, launch_wait, hierarchical)
    wait_all(; check_errors=true) do
        # Every task the region launches joins this queue
        arenas = DATADEPS_REGION_ARENAS[]
        if arenas !== nothing
            arenas.tasks = (get_options(:task_queue)::WaitAllQueue).tasks
        end
        scheduler = something(scheduler, DATADEPS_SCHEDULER[], RoundRobinScheduler())
        launch_wait = something(launch_wait, DATADEPS_LAUNCH_WAIT[], false)::Bool
        hierarchical = something(hierarchical, DATADEPS_HIERARCHICAL[], true)::Bool
        # N.B. Declared as a named function (rather than a closure bound to a
        # local) so it shows up by name in stacktraces and profiles, which is
        # the boundary between region setup and the whole planning pipeline.
        function run_distribute(queue)
            # One aliasing memo per region: planning asks for the same chunks'
            # aliasing info from Phase 1, from every slot, and from the write-back
            # epilogue, and each answer costs a round-trip to the owner.
            with(CHUNK_AINFO_MEMO => ChunkAinfoMemo()) do
                if hierarchical
                    distribute_tasks_hierarchical!(queue)
                else
                    distribute_tasks!(queue)
                end
            end
        end
        if launch_wait
            result = spawn_bulk() do
                queue = DataDepsTaskQueue(get_options(:task_queue); scheduler)
                with_options(f; task_queue=queue)
                run_distribute(queue)
            end
        else
            queue = DataDepsTaskQueue(get_options(:task_queue); scheduler)
            result = with_options(f; task_queue=queue)
            run_distribute(queue)
        end
        return result
    end
end
const DATADEPS_SCHEDULER = ScopedValue{Union{DataDepsScheduler,Nothing}}(nothing)
const DATADEPS_LAUNCH_WAIT = ScopedValue{Union{Bool,Nothing}}(nothing)
const DATADEPS_HIERARCHICAL = ScopedValue{Union{Bool,Nothing}}(nothing)

# Current task uid, propagated into `tochunk` so uniform-execution backends
# (MPIExt) can derive deterministic, rank-agreed handle IDs. Core datadeps sets
# this during planning/execution; MPIExt reads it. 0 means "no task in scope".
const DATADEPS_THUNK_ID = ScopedValue{Int64}(0)

# Deterministic, rank-agreed task tag for uniform execution. Only invoked when
# `uniform_execution()` holds (i.e. under MPIExt), which provides the method.
function to_tag end

"""
    _spec_has_region_dtask_arg(spec::DTaskSpec, region_uids::Set{UInt}) -> Bool

Whether `spec` takes an argument produced by another task in the same Datadeps
region. Used to stop a *partial* DAG build before it reaches such a task.
"""
function _spec_has_region_dtask_arg(spec::DTaskSpec, region_uids::Set{UInt})
    for _arg in spec.fargs
        arg, _ = unwrap_inout(value(_arg))
        if arg isa DTask && arg.uid in region_uids
            return true
        end
    end
    return false
end

const PREFETCH_ALIASING_CANDIDATES = TaskLocalValue{Vector{Tuple{Int,DRef,Any,UInt}}}(
    () -> Tuple{Int,DRef,Any,UInt}[])
const PREFETCH_ALIASING_SEEN = TaskLocalValue{Set{UInt}}(() -> Set{UInt}())

"""
    prefetch_chunk_aliasing!(pairs::Vector{DTaskPair})

Resolve the aliasing of every remote `Chunk` argument in `pairs` with one
`remotecall_fetch` per owning worker, issued concurrently, and seed the region's
aliasing memo with the answers.

Without this, the flat path asks each owner one chunk at a time, the first time
`dag_add_task!` or the launch loop (`aliasing!`) needs a chunk: the memo only
deduplicates a chunk within the region, so a 512-task matmul over 128 remote
tiles paid ~128 sequential round trips, whatever the scheduler.
`build_aliasing_parallel` already batches this way for the hierarchical path.

Only each chunk's `DRef` travels, and only its aliasing comes back: sending the
`Chunk` (and getting it back in a `Pair`, as `_compute_aliasing_batch` does)
made the exchange ~3x slower, since every `Chunk` carries its type, domain,
processor and scope, and each `DRef` crossing the wire is refcounted again.

Skips arguments already in the memo, `DTask`s that have not finished (in-region
producers, which fetching would block on), and uniform execution (MPI), whose
`aliasing` is a collective that must stay in submission order on every rank.
"""
function prefetch_chunk_aliasing!(pairs::Vector{DTaskPair})
    uniform_execution(current_acceleration()) && return
    # (owner, handle, dep_mod, memo key); empty scans must stay allocation-free.
    candidates = PREFETCH_ALIASING_CANDIDATES[]
    seen = PREFETCH_ALIASING_SEEN[]
    empty!(candidates)
    empty!(seen)
    try
        for pair in pairs
            _collect_spec_remote_chunks!(candidates, seen, pair.spec)
        end
        isempty(candidates) && return
        memo = CHUNK_AINFO_MEMO[]
        memo === nothing && return
        batches = Dict{Int,ChunkAliasingBatch}()
        @lock memo.lock for (wid, handle, dep_mod, key) in candidates
            haskey(memo.entries, key) && continue
            _batch_push!(get!(ChunkAliasingBatch, batches, wid), handle, dep_mod, key)
        end
        isempty(batches) && return
        wids = collect(keys(batches))
        results = Vector{Any}(undef, length(wids))
        @sync for (j, wid) in enumerate(wids)
            b = batches[wid]
            Threads.@spawn results[j] = remotecall_fetch(_compute_chunk_aliasing_batch, wid,
                                                         b.handles, b.which, b.dep_mods)
        end
        # Seed on the region's own task: the spawned tasks above do not see its
        # task-local acceleration, which is part of every memo key.
        for (j, wid) in enumerate(wids)
            ks = batches[wid].keys
            rs = results[j]
            @assert length(rs) == length(ks) "prefetch_chunk_aliasing!: $(length(rs)) results for $(length(ks)) args (wid=$wid)"
            for i in eachindex(ks)
                memoize_ainfo!(ks[i], rs[i])
            end
        end
        return
    finally
        empty!(candidates)
        empty!(seen)
    end
end

# One owner's share of a prefetch. Each `DRef` is listed once, even when the
# region needs it under several `dep_mod`s (`which` points into `handles`):
# MemPool's `DRef` serializer ignores `serialize_cycle_header`'s answer, so the
# same `DRef` twice in one message corrupts it, and the owner errors or hangs.
struct ChunkAliasingBatch
    handles::Vector{DRef}
    handle_idx::Dict{DRef,Int}
    which::Vector{Int}
    dep_mods::Vector{Any}
    keys::Vector{UInt}
end
ChunkAliasingBatch() = ChunkAliasingBatch(DRef[], Dict{DRef,Int}(), Int[], Any[], UInt[])
function _batch_push!(b::ChunkAliasingBatch, handle::DRef, dep_mod, key::UInt)
    i = get!(b.handle_idx, handle) do
        push!(b.handles, handle)
        return length(b.handles)
    end
    push!(b.which, i)
    push!(b.dep_mods, dep_mod)
    push!(b.keys, key)
    return
end

# Runs on the owner of every handle: what `aliasing(::Chunk, dep_mod)` computes
# there, for a whole batch. `map` rather than an `AbstractAliasing[...]`: when
# every answer has the same type, as for the tiles of an array, the result is
# concretely typed and goes back as one block instead of element by element.
function _compute_chunk_aliasing_batch(handles::Vector{DRef}, which::Vector{Int}, dep_mods::Vector{Any})
    values = map(unwrap, handles)
    return map(i -> aliasing_unwrapped(values[which[i]], dep_mods[i]), eachindex(which))
end

# A function barrier: `pair.spec` is abstractly typed, and reading `fargs` off
# it dynamically cost more than the rest of collecting the candidates.
_collect_spec_remote_chunks!(candidates, seen, spec::DTaskSpec) =
    _foreach_arg(_arg -> _collect_remote_chunk_args!(candidates, seen, value(_arg)), spec.fargs)

# A function barrier, like `_push_argspecs!`: `value(_arg)` is not always inferrable.
function _collect_remote_chunk_args!(candidates, seen, v)
    arg, deps = unwrap_inout(v)
    if arg isa DTask
        isready(arg) || return
        arg = fetch(arg; raw=true)
    end
    arg isa Chunk || return
    # Any other handle is left to `aliasing(::Chunk, dep_mod)`, as before.
    arg.handle isa DRef || return
    wid = root_worker_id(arg.processor)
    wid == myid() && return
    for (dep_mod, _, _) in deps
        key = ainfo_memo_key(arg, dep_mod)
        key in seen && continue
        push!(seen, key)
        push!(candidates, (wid, arg.handle, dep_mod, key))
    end
    return
end

"""
    prefetch_chunk_aliasing!(pairs::Vector{DTaskPair})

Resolve the aliasing of every remote `Chunk` argument in `pairs` with one
`remotecall_fetch` per owning worker, issued concurrently, and seed the region's
aliasing memo with the answers.

Without this, the flat path asks each owner one chunk at a time, the first time
`dag_add_task!` or the launch loop (`aliasing!`) needs a chunk: the memo only
deduplicates a chunk within the region, so a 512-task matmul over 128 remote
tiles paid ~128 sequential round trips, whatever the scheduler.
`build_aliasing_parallel` already batches this way for the hierarchical path.

Only each chunk's `DRef` travels, and only its aliasing comes back: sending the
`Chunk` (and getting it back in a `Pair`, as `_compute_aliasing_batch` does)
made the exchange ~3x slower, since every `Chunk` carries its type, domain,
processor and scope, and each `DRef` crossing the wire is refcounted again.

Skips arguments already in the memo, `DTask`s that have not finished (in-region
producers, which fetching would block on), and uniform execution (MPI), whose
`aliasing` is a collective that must stay in submission order on every rank.
"""
function prefetch_chunk_aliasing!(pairs::Vector{DTaskPair})
    memo = CHUNK_AINFO_MEMO[]
    memo === nothing && return
    uniform_execution(current_acceleration()) && return
    candidates = Tuple{Int,DRef,Any,UInt}[]  # (owner, handle, dep_mod, memo key)
    seen = Set{UInt}()
    for pair in pairs
        _collect_spec_remote_chunks!(candidates, seen, pair.spec)
    end
    isempty(candidates) && return
    batches = Dict{Int,ChunkAliasingBatch}()
    @lock memo.lock for (wid, handle, dep_mod, key) in candidates
        haskey(memo.entries, key) && continue
        _batch_push!(get!(ChunkAliasingBatch, batches, wid), handle, dep_mod, key)
    end
    isempty(batches) && return
    wids = collect(keys(batches))
    results = Vector{Any}(undef, length(wids))
    @sync for (j, wid) in enumerate(wids)
        b = batches[wid]
        Threads.@spawn results[j] = remotecall_fetch(_compute_chunk_aliasing_batch, wid,
                                                     b.handles, b.which, b.dep_mods)
    end
    # Seed on the region's own task: the spawned tasks above do not see its
    # task-local acceleration, which is part of every memo key.
    for (j, wid) in enumerate(wids)
        ks = batches[wid].keys
        rs = results[j]
        @assert length(rs) == length(ks) "prefetch_chunk_aliasing!: $(length(rs)) results for $(length(ks)) args (wid=$wid)"
        for i in eachindex(ks)
            memoize_ainfo!(ks[i], rs[i])
        end
    end
    return
end

# One owner's share of a prefetch. Each `DRef` is listed once, even when the
# region needs it under several `dep_mod`s (`which` points into `handles`):
# MemPool's `DRef` serializer ignores `serialize_cycle_header`'s answer, so the
# same `DRef` twice in one message corrupts it, and the owner errors or hangs.
struct ChunkAliasingBatch
    handles::Vector{DRef}
    handle_idx::Dict{DRef,Int}
    which::Vector{Int}
    dep_mods::Vector{Any}
    keys::Vector{UInt}
end
ChunkAliasingBatch() = ChunkAliasingBatch(DRef[], Dict{DRef,Int}(), Int[], Any[], UInt[])
function _batch_push!(b::ChunkAliasingBatch, handle::DRef, dep_mod, key::UInt)
    i = get!(b.handle_idx, handle) do
        push!(b.handles, handle)
        return length(b.handles)
    end
    push!(b.which, i)
    push!(b.dep_mods, dep_mod)
    push!(b.keys, key)
    return
end

# Runs on the owner of every handle: what `aliasing(::Chunk, dep_mod)` computes
# there, for a whole batch. `map` rather than an `AbstractAliasing[...]`: when
# every answer has the same type, as for the tiles of an array, the result is
# concretely typed and goes back as one block instead of element by element.
function _compute_chunk_aliasing_batch(handles::Vector{DRef}, which::Vector{Int}, dep_mods::Vector{Any})
    values = map(unwrap, handles)
    return map(i -> aliasing_unwrapped(values[which[i]], dep_mods[i]), eachindex(which))
end

# A function barrier: `pair.spec` is abstractly typed, and reading `fargs` off
# it dynamically cost more than the rest of collecting the candidates.
_collect_spec_remote_chunks!(candidates, seen, spec::DTaskSpec) =
    _foreach_arg(_arg -> _collect_remote_chunk_args!(candidates, seen, value(_arg)), spec.fargs)

# A function barrier, like `_push_argspecs!`: `value(_arg)` is not always inferrable.
function _collect_remote_chunk_args!(candidates, seen, v)
    arg, deps = unwrap_inout(v)
    if arg isa DTask
        isready(arg) || return
        arg = fetch(arg; raw=true)
    end
    arg isa Chunk || return
    # Any other handle is left to `aliasing(::Chunk, dep_mod)`, as before.
    arg.handle isa DRef || return
    wid = root_worker_id(arg.processor)
    wid == myid() && return
    for (dep_mod, _, _) in deps
        key = ainfo_memo_key(arg, dep_mod)
        key in seen && continue
        push!(seen, key)
        push!(candidates, (wid, arg.handle, dep_mod, key))
    end
    return
end

"""
    datadeps_build_schedule!(scheduler, pairs, all_procs, all_scope;
                             region_uids=nothing, cache=true) -> (dag_spec, schedule)

Build a `DAGSpec` from `pairs` (in submission order) and compute an AOT
processor assignment over `all_procs`/`all_scope`, reusing a cached schedule
when an equivalent DAG has been seen before and caching a freshly-computed one
otherwise. Schedulers with no `datadeps_schedule_dag_aot!` method leave the
schedule empty, and those tasks fall back to JIT placement in
`distribute_task!`.

`region_uids`, when given, is the set of *all* in-region task uids, and makes
this bail out before `dag_add_task!` reaches a task whose argument is produced
by another in-region task. That matters only when `pairs` is a *subset* of the
region, as it is for one partition of the hierarchical path: a producer sitting
in another partition is not in `pairs`, so `dag_add_task!` would treat it as an
ordinary external value and `fetch` it — blocking forever, since that partition
has not been submitted yet. For the flat path `pairs` is the whole region and
`dag_add_task!`'s own in-DAG check suffices, so `region_uids` can be omitted.

`cache=false` neither consults nor extends the schedule cache. The hierarchical
path passes it when planning one partition: it caches the merged whole-region
plan itself, under the whole-region `DAGSpec`, and a partition's partial spec
would only lengthen every later lookup.

Used by both `distribute_tasks!` (whole region) and
`distribute_tasks_hierarchical!` (per partition).
"""
function datadeps_build_schedule!(scheduler::DataDepsScheduler,
                                  pairs::Vector{DTaskPair},
                                  all_procs, all_scope;
                                  region_uids::Union{Set{UInt},Nothing}=nothing,
                                  cache::Bool=true)
    # A JIT scheduler never reads the result, and building the spec is neither
    # free nor side-effect-free (see `datadeps_uses_aot`), so don't build one.
    dag_spec = DAGSpec()
    datadeps_uses_aot(scheduler) || return dag_spec, Dict{DTask, Processor}()
    for (spec, task) in pairs
        if region_uids !== nothing && _spec_has_region_dtask_arg(spec, region_uids)
            # Produced by an in-region task that may live outside `pairs`;
            # defer the rest to JIT scheduling.
            break
        end
        if !dag_add_task!(dag_spec, spec, task)
            # This task depends on an in-region task's result; defer the rest
            # to JIT scheduling (they won't appear in `schedule`).
            break
        end
    end

    # Attempt to find any matching DAG specs and reuse their schedule
    schedule = Dict{DTask, Processor}()
    schedule_cache = cache ? datadeps_schedule_cache(scheduler) : nothing
    cache_hit = false
    stale = nothing
    if schedule_cache !== nothing
        found, stale = _schedule_cache_find(scheduler, schedule_cache, dag_spec)
        if found !== nothing && !_schedule_processors_available(found, all_procs)
            # Processor availability may change without changing task scopes.
            # Replace this plan after replanning over the current processors.
            stale = found
            found = nothing
        end
        if found !== nothing
            @dagdebug nothing :spawn_datadeps "Found matching DAG spec!"
            _schedule_cache_replay!(schedule, found, dag_spec)
            cache_hit = true
        end
    end

    isempty(dag_spec) && return dag_spec, schedule

    accel = current_acceleration()
    if !cache_hit && aot_plans_locally(accel)
        # Compute a fresh AOT schedule (no-op for schedulers that fall back
        # to JIT in distribute_task!)
        datadeps_schedule_dag_aot!(scheduler, schedule, dag_spec, all_procs, all_scope)
    end
    # Hit or miss, every rank exchanges exactly once here, so the exchange
    # stays aligned even if the ranks' caches were ever to disagree.
    uniform_aot_schedule!(accel, schedule, pairs, all_procs)

    # Persist the schedule for reuse by future equivalent DAGs. This follows
    # the exchange, so under uniform execution every rank caches the same plan.
    if schedule_cache !== nothing && !cache_hit && !isempty(schedule)
        # A plan replacing a provisional one is final either way, so a DAG shape
        # is planned at most twice (see `datadeps_plan_informed`).
        spec_schedule = DAGSpecSchedule(stale === nothing &&
                                        !datadeps_plan_informed(scheduler, dag_spec))
        for (task, proc) in schedule
            id = dag_spec.uid_to_id[task.uid]
            spec_schedule.id_to_proc[id] = proc
        end
        _schedule_cache_store!(schedule_cache, dag_spec, spec_schedule, stale)
    end

    return dag_spec, schedule
end

"""
    aot_plans_locally(accel) -> Bool

Whether this process computes AOT schedules itself, rather than adopting one
computed elsewhere through [`uniform_aot_schedule!`](@ref). Under uniform
execution only one rank needs to run the planner.
"""
aot_plans_locally(::Acceleration) = true

"""
    uniform_aot_schedule!(accel, schedule, pairs, all_procs) -> schedule

Make an AOT `schedule` for the tasks in `pairs` identical on every process that
plans the region. A no-op unless execution is uniform.

Under uniform execution (MPI) every rank plans every region, and each must place
every task exactly where its peers do. AOT schedulers cannot promise that on
their own: their cost models read rank-local metrics (each rank records only the
tasks it ran), and a search with a wall-clock budget stops after a different
number of iterations on each rank. Two ranks that disagree about one task's
processor desynchronize every later tag, so the acceleration has one rank plan
and the others adopt that plan. Every rank must call this at the same point.
"""
uniform_aot_schedule!(::Acceleration, schedule, pairs, all_procs) = schedule

"""
    DATADEPS_LAUNCH_NS_PER_TASK

How long flat-mode Datadeps takes to launch one task (computing its aliasing,
allocating remote buffers, spawning its copies and the task itself): a running
average over recent regions, in nanoseconds, or 0 before any has been timed.
Planners use it as the interval at which a region releases its tasks
(`DATADEPS_RELEASE_NS`). Process-local; under MPI only rank 0 plans.
"""
const DATADEPS_LAUNCH_NS_PER_TASK = Threads.Atomic{Float64}(0.0)

"""
    DATADEPS_HIER_LAUNCH_NS_PER_TASK

The same for the hierarchical path's shared-state launch loop
(`schedule_partitions_sequential!`), which walks every partition's tasks
from one task just as the flat loop does, only with the aliasing and
dependency work done beforehand. Kept apart from the flat rate because the
two loops cost differently per task, and a plan for one path released at the
other's rate is wrong in the way lesson 62 describes: planned without any
release times, the hierarchical planners moved a blocked stencil off its
owners on four MPI nodes (1.7 GB per call against RoundRobin's 24 MB), where
the flat planners, released at the measured rate, kept it on them.
"""
const DATADEPS_HIER_LAUNCH_NS_PER_TASK = Threads.Atomic{Float64}(0.0)

# Regions smaller than this are dominated by fixed per-region costs.
const LAUNCH_RATE_MIN_TASKS = 16

record_launch_rate!(ntasks::Int, ns::Integer) =
    _record_launch_rate!(DATADEPS_LAUNCH_NS_PER_TASK, ntasks, ns)
record_hier_launch_rate!(ntasks::Int, ns::Integer) =
    _record_launch_rate!(DATADEPS_HIER_LAUNCH_NS_PER_TASK, ntasks, ns)
function _record_launch_rate!(rate::Threads.Atomic{Float64}, ntasks::Int, ns::Integer)
    ntasks < LAUNCH_RATE_MIN_TASKS && return
    x = Float64(ns) / ntasks
    old = rate[]
    rate[] = old == 0.0 ? x : 0.7 * old + 0.3 * x
    return
end

function distribute_tasks!(queue::DataDepsTaskQueue)
    #= TODO: Improvements to be made:
    # - Support for copying non-AbstractArray arguments
    # - Parallelize read copies
    # - Unreference unused slots
    # - Reuse memory when possible
    # - Account for differently-sized data
    =#

    # Get the set of all processors to be scheduled on
    accel = current_acceleration()
    accel_procs = filter(procs(Dagger.Sch.eager_context())) do proc
        Dagger.accel_matches_proc(accel, proc)
    end
    all_procs = unique(vcat([collect(Dagger.get_processors(gp)) for gp in accel_procs]...))
    select_processors_uniform!(all_procs, accel)
    scope = get_compute_scope()
    filter!(proc->proc_in_scope(proc, scope), all_procs)
    if isempty(all_procs)
        throw(Sch.SchedulingException("No processors available, try widening scope"))
    end
    if uniform_execution(accel)
        for proc in all_procs
            @check_uniform(proc)
        end
    end
    all_scope = UnionScope(map(ExactScope, all_procs))

    upper_queue = get_options(:task_queue)

    # Both planning and launching need every argument's aliasing; ask for the
    # remote chunks' in one batch per owner instead of one round trip each.
    prefetch_chunk_aliasing!(queue.seen_tasks)

    # Plan the whole region ahead of time, if the scheduler supports it.
    # Schedulers that don't define `datadeps_schedule_dag_aot!` leave `schedule`
    # empty and every task falls through to JIT placement below. A planner is
    # told how fast this loop will release the tasks it places (see
    # `DATADEPS_RELEASE_NS`).
    release_ns = DATADEPS_LAUNCH_NS_PER_TASK[]
    _dag_spec, schedule = if datadeps_uses_aot(queue.scheduler) && release_ns > 0.0
        with(DATADEPS_RELEASE_NS => release_ns) do
            datadeps_build_schedule!(queue.scheduler, queue.seen_tasks, all_procs, all_scope)
        end
    else
        datadeps_build_schedule!(queue.scheduler, queue.seen_tasks, all_procs, all_scope)
    end

    # Start launching tasks and necessary copies
    state = DataDepsState()
    write_num = 1
    proc_to_scope_lfu = BasicLFUCache{Processor,AbstractScope}(1024)
    launch_start = time_ns()
    # Allocate the slots the plan will need up front, one call per worker, so
    # the loop below does not wait on one allocation per slot. Counted in the
    # launch time, which is what it replaces.
    prefill_slot_pool!(state, queue.seen_tasks, schedule)
    for pair in queue.seen_tasks
        spec = pair.spec
        task = pair.task
        proc = get(schedule, task, nothing)
        write_num = distribute_task!(queue, state, all_procs, all_scope, spec, task, spec.fargs, proc_to_scope_lfu, write_num; proc)
    end
    record_launch_rate!(length(queue.seen_tasks), time_ns() - launch_start)

    # Copy args from remote to local
    # N.B. We sort the keys to ensure a deterministic order for uniformity
    @check_uniform(length(state.arg_owner))
    for arg_w in sort(collect(keys(state.arg_owner)); by=arg_w->arg_w.hash)
        @check_uniform(arg_w)
        arg = arg_w.arg
        origin_space = state.arg_origin[arg]
        # When the origin still holds a fully-current replica (the argument was
        # only read, or copies merely propagated it), the write-back is elided.
        # This is only safe here at region end: mid-region, the copy tasks also
        # serialize readers against later writers, so they must not be skipped.
        current = get(state.arg_current, arg_w, nothing)
        if current !== nothing && origin_space in current
            remainder = NoAliasing()
        else
            remainder, _ = compute_remainder_for_arg!(state, origin_space, arg_w, write_num)
        end
        if remainder isa MultiRemainderAliasing
            origin_scope = UnionScope(map(ExactScope, collect(processors(origin_space)))...)
            enqueue_remainder_copy_from!(state, origin_space, arg_w, remainder, origin_scope, write_num)
        elseif remainder isa FullCopy
            origin_scope = UnionScope(map(ExactScope, collect(processors(origin_space)))...)
            enqueue_copy_from!(state, origin_space, arg_w, origin_scope, write_num)
        else
            @assert remainder isa NoAliasing "Expected NoAliasing, got $(typeof(remainder))"
            @dagdebug nothing :spawn_datadeps "Skipped copy-from (up-to-date): $origin_space"
            # N.B. Same gate as `@maybelog`, written out so the event `id`
            # (a `rand` call, plus the boxing it feeds) is only generated when
            # logging is actually enabled.
            ctx = Sch.eager_context()
            if !(ctx.log_sink isa TimespanLogging.NoOpLog)
                id = rand(UInt)
                @logstart ctx LogDatadepsCopySkip LogDatadepsCopySkipId(id) nothing
                @logfinish ctx LogDatadepsCopySkip LogDatadepsCopySkipId(id) (;thunk_id=0, from_space=origin_space, to_space=origin_space, arg_w, from_arg=arg, to_arg=arg)
            end
        end
    end
    write_num += 1

    # Free all Datadeps-allocated buffers.
    #
    # The object cache holds, per space, one entry per `key` ainfo mapping to
    # its backing buffer. Because related ainfos (e.g. overlapping `view`s and
    # their shared parent) are unified under a single `key`, iterating the cache
    # yields each distinct lowest-level buffer exactly once -- no duplication,
    # regardless of array wrappers. A buffer is a Datadeps-allocated copy (safe
    # to free) at every space except the `key`'s source space, where it is the
    # user's original data (`is_original`).
    #
    # N.B. Do not mpi_cleanup_tid the planning-time uid keys here. Eager uid ==
    # Sch thunk id, so planning (DATADEPS_THUNK_ID=>uid) and later in-task tochunk share
    # the same next_ref_sub_id! counter. Resetting it before execution would
    # reissue (tid, sub_id) pairs while planning-time MPIRefs are still live,
    # colliding ArgumentWrapper / Chunk identity hashes. Counters are reclaimed
    # in wait_all after the region finishes (thunks generate no further IDs).
    obj_cache = unwrap(state.ainfo_backing_chunk)
    # Map each tracked slot chunk to its ainfos, to compute free syncdeps.
    chunk_to_ainfos = IdDict{Any,Vector{AliasingWrapper}}()
    for (ainfo, remote_arg_ws) in state.ainfo_arg
        for remote_arg_w in remote_arg_ws
            push!(get!(Vector{AliasingWrapper}, chunk_to_ainfos, remote_arg_w.arg), ainfo)
        end
    end
    freed = IdDict{Any,Nothing}()
    for remote_space in keys(obj_cache.values)
        remote_proc = first(processors(remote_space))
        free_scope = ExactScope(remote_proc)
        for (ainfo, remote_arg) in obj_cache.values[remote_space]
            # Skip the user's original data; only free copies we allocated.
            is_original(obj_cache, remote_space, ainfo) && continue
            haskey(freed, remote_arg) && continue
            freed[remote_arg] = nothing
            # A slot in an arena is freed with it, when the region ends
            freed_with_its_arena(remote_arg) && continue
            free_syncdeps = Set{ThunkSyncdep}()
            buf_ainfo = stored_value_ainfo(obj_cache, remote_space, ainfo)
            gather_free_syncdeps!(state, remote_space, buf_ainfo, remote_arg, write_num, chunk_to_ainfos, free_syncdeps)
            # `tag` keeps the free task rank-uniform under MPI/uniform execution.
            Dagger.@spawn scope=free_scope syncdeps=free_syncdeps tag=datadeps_task_tag() Dagger.unsafe_free!(remote_arg)
        end
    end
end
map_or_ntuple(f, xs::Vector) = map(f, 1:length(xs))
# N.B. Accept any `Tuple` (typed specs produce heterogeneous tuples of
# `TypedArgument{T}`, not a homogeneous `NTuple{N,T}`).
@inline map_or_ntuple(@specialize(f), xs::Tuple) = ntuple(f, Val(length(xs)))
# Indices, among the positional arguments `execute!` will receive (the function
# excluded), of the arguments a task writes; see the `writes` option.
function written_positions(task_arg_ws, deps_vec)
    writes = nothing
    npos = 0
    for idx in 2:length(task_arg_ws)
        arg_ws = task_arg_ws[idx]
        ispositional(arg_ws.pos) || continue
        npos += 1
        if any(di->deps_vec[di].writedep, arg_deps_range(arg_ws))
            writes === nothing && (writes = Int[])
            push!(writes, npos)
        end
    end
    return writes === nothing ? Int[] : writes
end

function distribute_task!(queue::DataDepsTaskQueue, state::DataDepsState, all_procs, all_scope, spec::DTaskSpec{typed}, task::DTask, fargs, proc_to_scope_lfu, write_num::Int; proc::Union{Processor,Nothing}=nothing, ownership=nothing) where typed
    @specialize spec fargs

    if typed
        fargs::Tuple
    else
        fargs::Vector{Argument}
    end

    DATADEPS_CURRENT_TASK[] = task

    task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
    if proc === nothing
        # No AOT placement for this task; schedule it JIT
        our_proc = datadeps_schedule_task(queue.scheduler, state, all_procs, all_scope, task_scope, spec, task)
    else
        # Use the processor chosen by AOT scheduling
        our_proc = proc
    end
    @assert our_proc in all_procs
    our_space = only(memory_spaces(our_proc))
    @check_uniform(our_proc)
    @check_uniform(our_space)

    # Find the scope for this task (and its copies)
    # N.B. `task_scope` was already computed above for scheduling; the scope a
    # task is scheduled under and the scope its copies run under are the same.
    if task_scope === DefaultScope()
        # Optimize for the common case (no user-specified scope), and cache the
        # proc=>scope mapping. `DefaultScope()` is a shared singleton, so `===`
        # identifies it exactly; the cached value is the same
        # `constrain(<our procs>, task_scope)` the general branch computes, and
        # it depends only on `our_proc` (via `our_space`) and the region-wide
        # `all_procs`, both of which are fixed for this cache's lifetime.
        our_scope = get!(proc_to_scope_lfu, our_proc) do
            our_procs = filter(proc->proc in all_procs, collect(processors(our_space)))
            return constrain(UnionScope(map(ExactScope, our_procs)...), DefaultScope())
        end
    else
        # Use the provided scope and constrain it to the available processors
        our_procs = filter(proc->proc in all_procs, collect(processors(our_space)))
        our_scope = constrain(UnionScope(map(ExactScope, our_procs)...), task_scope)
    end
    if our_scope isa InvalidScope
        throw(Sch.SchedulingException("Scopes are not compatible: $(our_scope.x), $(our_scope.y)"))
    end

    tid = task.uid
    # N.B. `with_value` returns a fresh argument rather than mutating; this is
    # required for typed specs, whose `TypedArgument`s disallow `setproperty!`.
    f = with_value(spec.fargs[1], move(default_processor(), our_proc, value(spec.fargs[1])))
    @dagdebug tid :spawn_datadeps "($(repr(value(f)))) Scheduling: $our_proc ($our_space)"

    # Populate all task dependencies into the state's flat per-task scratch
    # buffers (one concrete `TaskArgInfo` per argument, dependencies in
    # `deps_vec`). The moved function argument (`f`) replaces the original at
    # position 1.
    task_arg_ws = populate_task_info!(state, f, spec.fargs, spec, task)
    deps_vec = state.scratch_deps

    # Truncate the history for each argument
    for arg_ws in task_arg_ws
        for di in arg_deps_range(arg_ws)
            truncate_history!(state, deps_vec[di].arg_w)
        end
    end

    # Hierarchical scheduling only: for shared backing chunks whose current
    # version was produced by another partition, seed this partition's state so
    # the copy-to below pulls a fresh whole-chunk copy from the true owner (and
    # syncs on its producer). No-op on the flat path (`ownership === nothing`).
    # N.B. Currently always `nothing` -- see the dead-code note on
    # "Cross-partition chunk ownership" in `datadeps/hierarchical.jl`.
    if ownership !== nothing
        _sync_incoming_ownership!(state, ownership, our_space, task_arg_ws, write_num)
    end

    # Copy args from local to remote
    remote_args = state.scratch_remote
    resize!(remote_args, length(task_arg_ws))
    for (idx, arg_ws) in enumerate(task_arg_ws)
        arg = arg_ws.arg

        # Is the data written previously or now?
        if !arg_ws.may_alias
            @dagdebug tid :spawn_datadeps "($(repr(value(f))))[$(idx-1)] Skipped copy-to (immutable)"
            remote_args[idx] = arg
            continue
        end

        # Is the data writeable?
        if !arg_ws.inplace_move
            @dagdebug tid :spawn_datadeps "($(repr(value(f))))[$(idx-1)] Skipped copy-to (non-writeable)"
            remote_args[idx] = arg
            continue
        end

        # Is the source of truth elsewhere?
        arg_remote = get_or_generate_slot!(state, our_space, arg)
        for di in arg_deps_range(arg_ws)
            dep = deps_vec[di]
            arg_w = dep.arg_w
            dep_mod = arg_w.dep_mod
            # A replica that is still current here needs no copy: copies only
            # add replicas, and only writes make them stale (see `add_writer!`).
            # The write history cannot tell, because it records each copy as a
            # write in its destination space, so a read-only tile read on
            # workers 3, 4 and 3 again was copied back and forth between them.
            # The reader still waits on the copy that filled this replica, and
            # is still registered as its reader, so later writes wait for it.
            current = get(state.arg_current, arg_w, nothing)
            remainder = if current !== nothing && our_space in current
                NoAliasing()
            else
                first(compute_remainder_for_arg!(state, our_space, arg_w, write_num))
            end
            if remainder isa MultiRemainderAliasing
                enqueue_remainder_copy_to!(state, our_space, arg_w, remainder, value(f), idx, our_scope, task, write_num)
            elseif remainder isa FullCopy
                enqueue_copy_to!(state, our_space, arg_w, value(f), idx, our_scope, task, write_num)
            else
                @assert remainder isa NoAliasing "Expected NoAliasing, got $(typeof(remainder))"
                @dagdebug tid :spawn_datadeps "($(repr(value(f))))[$(idx-1)][$dep_mod] Skipped copy-to (up-to-date): $our_space"
            end
        end
        remote_args[idx] = arg_remote
    end
    write_num += 1

    # Validate that we're not accidentally performing a copy
    for (idx, arg_ws) in enumerate(task_arg_ws)
        arg = remote_args[idx]

        # Check that any mutable and written arguments are already in the correct space
        # N.B. We only do this check when the argument supports in-place
        # moves, because for the moment, we are not guaranteeing updates or
        # write-back of results
        if arg_ws.may_alias && arg_ws.inplace_move &&
           any(di->deps_vec[di].writedep, arg_deps_range(arg_ws))
            arg_space = memory_space(arg)
            @assert arg_space == our_space "($(repr(value(f))))[$(idx-1)] Tried to pass $(typeof(arg)) from $arg_space to $our_space"
        end
    end

    # Calculate this task's syncdeps
    if spec.options.syncdeps === nothing
        spec.options.syncdeps = take_syncdeps_set!()
    end
    # N.B. Queried once per task and reused below: each call is a task-local
    # acceleration lookup plus a dynamic dispatch, and it cannot change while
    # planning a single task.
    uniform = uniform_execution()
    if spec.options.tag === nothing && uniform
       spec.options.tag = to_tag()
    end
    syncdeps = spec.options.syncdeps
    for (idx, arg_ws) in enumerate(task_arg_ws)
        (arg_ws.may_alias && arg_ws.inplace_move) || continue
        for di in arg_deps_range(arg_ws)
            dep = deps_vec[di]
            arg_w = dep.arg_w
            ainfo = aliasing!(state, our_space, arg_w)
            dep_mod = arg_w.dep_mod
            if dep.writedep
                @dagdebug tid :spawn_datadeps "($(repr(value(f))))[$(idx-1)][$dep_mod] Syncing as writer"
                get_write_deps!(state, our_space, ainfo, write_num, syncdeps)
            else
                @dagdebug tid :spawn_datadeps "($(repr(value(f))))[$(idx-1)][$dep_mod] Syncing as reader"
                get_read_deps!(state, our_space, ainfo, write_num, syncdeps)
            end
        end
    end
    @dagdebug tid :spawn_datadeps "($(repr(value(f)))) Task has $(length(syncdeps)) syncdeps"

    # Launch user's task
    # N.B. Always as an untyped Vector{Argument} spec: the task's return type
    # was already inferred (and stored in options) at the original eager_spawn,
    # and eager_launch! would only convert a typed tuple straight back to
    # Vector{Argument} — building the heterogeneous TypedArgument tuple here
    # cost ~50 allocations per task for nothing.
    new_fargs = Argument[Argument(task_arg_ws[idx].pos, remote_args[idx]) for idx in 1:length(task_arg_ws)]
    new_spec = DTaskSpec(new_fargs, spec.options)
    new_spec.options.scope = our_scope
    new_spec.options.exec_scope = our_scope
    new_spec.options.writes = written_positions(task_arg_ws, deps_vec)
    if uniform
        new_spec.options.occupancy = Dict(Any=>0)
    end
    ctx = Sch.eager_context()
    @logstart ctx LogDatadepsExecute LogDatadepsExecuteId(task.uid) nothing
    enqueue!(queue.upper_queue, DTaskPair(new_spec, task))
    # N.B. `task_arg_ws`/`remote_args` are per-task scratch buffers, so the
    # logged payload snapshots them (only evaluated when logging is enabled)
    @logfinish ctx LogDatadepsExecute LogDatadepsExecuteId(task.uid) (;space=our_space, deps=logged_task_args(deps_vec, task_arg_ws), args=copy(remote_args))

    # Reclaim the syncdeps set when the (synchronous) submission above has
    # already consumed it — see `syncdeps_consumed` for the guard rationale.
    # Under deferred submission (launch_wait / batched hierarchical enqueue)
    # the guard fails and the set stays with the spec.
    let sd = new_spec.options.syncdeps
        if sd !== nothing && syncdeps_consumed(sd)
            new_spec.options.syncdeps = nothing
            return_syncdeps_set!(sd)
        end
    end

    # Update read/write tracking for arguments
    for (idx, arg_ws) in enumerate(task_arg_ws)
        (arg_ws.may_alias && arg_ws.inplace_move) || continue
        for di in arg_deps_range(arg_ws)
            dep = deps_vec[di]
            arg_w = dep.arg_w
            ainfo = aliasing!(state, our_space, arg_w)
            dep_mod = arg_w.dep_mod
            if dep.writedep
                @dagdebug tid :spawn_datadeps "($(repr(value(f))))[$(idx-1)][$dep_mod] Task set as writer"
                add_writer!(state, arg_w, our_space, ainfo, task, write_num)
            else
                add_reader!(state, arg_w, our_space, ainfo, task, write_num)
            end
        end
    end

    # Hierarchical scheduling only: publish this task as the new authoritative
    # owner of each shared backing chunk it writes, so later cross-partition
    # consumers pull the up-to-date version from here.
    if ownership !== nothing
        _commit_ownership!(state, ownership, our_space, task, task_arg_ws)
    end

    write_num += 1

    DATADEPS_CURRENT_TASK[] = nothing

    return write_num
end
