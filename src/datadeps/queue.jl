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
    # The async wrapper changes submission only; the caller retains ownership
    # of the existing task vector and graph for the duration of planning.
    DataDepsTaskQueue(upper_queue, queue::DataDepsTaskQueue{Scheduler}) where {Scheduler} =
        new{Scheduler}(upper_queue, queue.seen_tasks, queue.g, queue.task_to_id, queue.scheduler)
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
    wait_all(; check_errors=true) do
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
                owner_computes_region!(queue) && return
                distribute_timed_region!(queue, hierarchical)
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

@inline function _plan_datadeps_region!(queue, hierarchical::Bool)
    return hierarchical ? distribute_tasks_hierarchical!(queue) : distribute_tasks!(queue)
end
"""
    DATADEPS_FLAT_ASYNC_MIN

Smallest region (in tasks) that the flat planner submits through an
[`AsyncEnqueueQueue`](@ref), so that planning the next tasks overlaps with
turning the previous ones into scheduler thunks. Without it the planner submits
each task itself, one after the other: planning (~70 us/task) and submission
(~100+ us on our cluster) then add up on one thread. Not used under
uniform execution (see `AsyncEnqueueQueue`) or on a single thread. Regions
below the threshold (e.g. the few-task steps of iterative solvers) stay
synchronous, because buffered tasks cannot start before their batch is handed
over.
"""
const DATADEPS_FLAT_ASYNC_MIN = 256
# Lets a region take the async path regardless of its size and the thread count. Only the
# precompile workload (single-threaded, tiny region) and the tests use it, to exercise the path.
const DATADEPS_FLAT_ASYNC_FORCE = ScopedValue{Bool}(false)
# Number of flat regions of this process that took the async path (read by the tests)
const DATADEPS_FLAT_ASYNC_REGIONS = Threads.Atomic{Int}(0)

function distribute_tasks!(queue::DataDepsTaskQueue)
    if !uniform_execution() && (DATADEPS_FLAT_ASYNC_FORCE[] ||
        (length(queue.seen_tasks) >= DATADEPS_FLAT_ASYNC_MIN && Threads.nthreads() > 1))
        Threads.atomic_add!(DATADEPS_FLAT_ASYNC_REGIONS, 1)
        aeq = AsyncEnqueueQueue(queue.upper_queue, ReentrantLock())
        aqueue = DataDepsTaskQueue(aeq, queue)
        try
            # N.B. Copy and free tasks are spawned through the *scoped* task queue; routing them through
            # the async queue as well keeps them behind the compute tasks whose thunks they depend on
            with_options(; task_queue=aeq) do
                _distribute_tasks_flat!(aqueue, aeq)
            end
        finally
            close_submitter!(aeq)
        end
        return
    end
    return _distribute_tasks_flat!(queue, nothing)
end

# N.B. Function barrier: `DTaskPair.spec` has an abstract type, so reading `spec.fargs` (a custom
# `getproperty`) and dispatching `distribute_task!` on it from the loop are dynamic dispatches on every
# task; with one dispatch here the body sees the concrete spec (see `eager_launch!`)
_distribute_one!(queue, state, all_procs, all_scope, spec::DTaskSpec, task, proc_to_scope_lfu, write_num) =
    distribute_task!(queue, state, all_procs, all_scope, spec, task, spec.fargs, proc_to_scope_lfu, write_num)

# A task whose argument is the result of an earlier task of the region needs that task to exist
# (`populate_task_info!` fetches it), so everything handed to the async submitter must be submitted first
_unlaunched_dtask_arg(_arg) = (v = first(unwrap_inout(value(_arg))); v isa DTask && !istaskstarted(v))
function _flush_for_value_deps!(aeq, spec)
    fargs = spec.fargs
    for idx in 1:length(fargs)
        if _unlaunched_dtask_arg(fargs[idx])
            flush_batch!(aeq)
            return
        end
    end
    return
end

function _distribute_tasks_flat!(queue::DataDepsTaskQueue, aeq)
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

    # Round-robin assign tasks to processors
    upper_queue = get_options(:task_queue)

    # Start launching tasks and necessary copies
    state = DataDepsState()
    write_num = 1
    proc_to_scope_lfu = BasicLFUCache{Processor,AbstractScope}(1024)
    # Timed like the hierarchical planner's phases (`@hier_phase`), when timing is on
    hier_log!(LogHierPhase, 0x00, LogHierPhaseId(:schedule), nothing)
    for pair in queue.seen_tasks
        spec = pair.spec
        task = pair.task
        aeq === nothing || _flush_for_value_deps!(aeq, spec)
        write_num = _distribute_one!(queue, state, all_procs, all_scope, spec, task, proc_to_scope_lfu, write_num)
    end
    hier_log!(LogHierPhase, 0x01, LogHierPhaseId(:schedule), nothing)

    hier_log!(LogHierPhase, 0x00, LogHierPhaseId(:epilogue), nothing)
    # Copy args from remote to local
    # N.B. We sort the keys to ensure a deterministic order for uniformity
    @check_uniform(length(state.arg_owner))
    for arg_w in sort(collect(keys(state.arg_owner)); by=arg_w->arg_w.hash)
        @check_uniform(arg_w)
        arg = arg_w.arg
        origin_space = state.arg_origin[arg]
        # When the origin still holds a fully-current replica (the argument was
        # only read, or copies merely propagated it), the write-back is elided.
        # `compute_remainder_for_arg!` makes the same check, mid-region too (see
        # the comment there); it is repeated here only to skip the call.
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
            enqueue_copy_from!(state, origin_space, arg_w, remainder, origin_scope, write_num)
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
            free_syncdeps = Set{ThunkSyncdep}()
            buf_ainfo = stored_value_ainfo(obj_cache, remote_space, ainfo)
            gather_free_syncdeps!(state, remote_space, buf_ainfo, remote_arg, write_num, chunk_to_ainfos, free_syncdeps)
            # Dependency tracking orders nothing on an identity-less copy, so
            # wait for every task that used its slot instead.
            ainfo isa CopyKey && push_copy_users_syncdeps!(state, ainfo, free_syncdeps)
            # `tag` keeps the free task rank-uniform under MPI/uniform execution.
            Dagger.@spawn scope=free_scope syncdeps=free_syncdeps tag=datadeps_task_tag() Dagger.unsafe_free!(remote_arg)
        end
    end
    hier_log!(LogHierPhase, 0x01, LogHierPhaseId(:epilogue), nothing)

    # Report (and drain) this region's timing events, so they do not end up in the next region's report
    report_hier_stats(length(queue.seen_tasks), length(state.arg_owner), 1; planner=:flat)
    return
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
            writes = something(writes, Int[])
            push!(writes, npos)
        end
    end
    return something(writes, Int[])
end

# Time since `t0` as `section` of `distribute_task!` (a `LogHierSection` event, summed per region by
# `report_hier_stats`); returns the start of the next section. Callers check `HIER_TIMING[]` first, so a
# disabled timer never reads the clock.
@inline function hier_section!(section::Symbol, t0::UInt64)
    t = time_ns()
    hier_log!(LogHierSection, 0x01, LogHierSectionId(section), t - t0)
    return t
end

# Every processor of a memory space gets an equal union scope (the scope does not depend on `our_proc`
# beyond its space), but `get!` builds one object per processor. The scheduler's compatible-set lookup
# then compares up to 64 member-by-member equal scopes (22 us at 64 threads on our cluster) where one shared
# object is a pointer comparison. Sharing is best-effort: bound the scan so a
# new space never searches every unrelated worker/device scope in the cache.
const SCOPE_SHARE_SCAN_LIMIT = 16
function share_equal_scope(cache, scope)
    checked = 0
    for existing in values(cache.cache)
        checked >= SCOPE_SHARE_SCAN_LIMIT && break
        existing === scope && return existing
        checked += 1
    end
    return scope
end

function distribute_task!(queue::DataDepsTaskQueue, state::DataDepsState, all_procs, all_scope, spec::DTaskSpec{typed}, task::DTask, fargs, proc_to_scope_lfu, write_num::Int; ownership=nothing, pre_proc=nothing) where typed
    @specialize spec fargs

    if typed
        fargs::Tuple
    else
        fargs::Vector{Argument}
    end

    DATADEPS_CURRENT_TASK[] = task
    timing = hier_timing_enabled()
    tm = timing ? time_ns() : UInt64(0)

    task_scope = localize_scope(current_acceleration(),
        @something(spec.options.compute_scope, spec.options.scope, DefaultScope()))
    scheduler = queue.scheduler
    # `pre_proc` is the processor `schedule_slot_window!` already chose for this
    # task (the scheduler is stateless, so asking early gives the same answer).
    our_proc = pre_proc === nothing ?
        datadeps_schedule_task(scheduler, state, all_procs, all_scope, task_scope, spec, task) :
        pre_proc
    @assert our_proc in all_procs
    our_space = only(memory_spaces(our_proc))
    @check_uniform(our_proc)
    @check_uniform(our_space)
    timing && (tm = hier_section!(:schedule, tm))

    # Query once per task: this is also used for tags and occupancy below.
    uniform = uniform_execution()

    # Find the scope for this task (and its copies)
    # N.B. `task_scope` was already computed above for scheduling; the scope a
    # task is scheduled under and the scope its copies run under are the same.
    if uniform
        # Preserve the planner's deterministic thread choice. Widening to the
        # memory space loses it: the uniform scheduler ignores local capacity
        # and always picks the first usable processor, and MPI cannot steal.
        proc_scope = get!(proc_to_scope_lfu, our_proc) do
            ExactScope(our_proc)
        end
        our_scope = proc_in_scope(our_proc, task_scope) ? proc_scope :
                    InvalidScope(proc_scope, task_scope)
    elseif task_scope === DefaultScope()
        # Optimize for the common case (no user-specified scope), and cache the
        # proc=>scope mapping. `DefaultScope()` is a shared singleton, so `===`
        # identifies it exactly; the cached value is the same
        # `constrain(<our procs>, task_scope)` the general branch computes, and
        # it depends only on `our_proc` (via `our_space`) and the region-wide
        # `all_procs`, both of which are fixed for this cache's lifetime.
        our_scope = get!(proc_to_scope_lfu, our_proc) do
            our_procs = filter(proc->proc in all_procs, collect(processors(our_space)))
            return share_equal_scope(proc_to_scope_lfu, constrain(UnionScope(map(ExactScope, our_procs)...), DefaultScope()))
        end
    else
        # Use the provided scope and constrain it to the available processors
        our_procs = filter(proc->proc in all_procs, collect(processors(our_space)))
        our_scope = constrain(UnionScope(map(ExactScope, our_procs)...), task_scope)
    end
    if our_scope isa InvalidScope
        throw(Sch.SchedulingException("Scopes are not compatible: $(our_scope.x), $(our_scope.y)"))
    end

    timing && (tm = hier_section!(:scope, tm))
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
    timing && (tm = hier_section!(:populate, tm))

    # Truncate the history for each argument
    for arg_ws in task_arg_ws
        for di in arg_deps_range(arg_ws)
            truncate_history!(state, deps_vec[di].arg_w)
        end
    end

    timing && (tm = hier_section!(:history, tm))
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
            remainder, _ = compute_remainder_for_arg!(state, our_space, arg_w, write_num)
            if remainder isa MultiRemainderAliasing
                enqueue_remainder_copy_to!(state, our_space, arg_w, remainder, value(f), idx, our_scope, task, write_num)
            elseif remainder isa FullCopy
                enqueue_copy_to!(state, our_space, arg_w, remainder, value(f), idx, our_scope, task, write_num)
            else
                @assert remainder isa NoAliasing "Expected NoAliasing, got $(typeof(remainder))"
                @dagdebug tid :spawn_datadeps "($(repr(value(f))))[$(idx-1)][$dep_mod] Skipped copy-to (up-to-date): $our_space"
            end
        end
        remote_args[idx] = arg_remote
    end
    write_num += 1
    timing && (tm = hier_section!(:copy_to, tm))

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
    timing && (tm = hier_section!(:syncdeps, tm))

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
    # the set stays with the spec. Never inspect or recycle it after handing it
    # to an async queue: the submitter can consume the last entry while the
    # planner is testing it, and may still hold the set when it is reused.
    let sd = new_spec.options.syncdeps
        if !(queue.upper_queue isa AsyncEnqueueQueue) && sd !== nothing && syncdeps_consumed(sd)
            new_spec.options.syncdeps = nothing
            return_syncdeps_set!(sd)
        end
    end

    timing && (tm = hier_section!(:spec_enqueue, tm))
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
    timing && hier_section!(:track, tm)

    DATADEPS_CURRENT_TASK[] = nothing

    return write_num
end
