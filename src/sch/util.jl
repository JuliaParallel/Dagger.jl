"Like `errormonitor`, but tracks how many outstanding tasks are running."
function errormonitor_tracked(name::String, t::Task)
    errormonitor(t)
    @safe_lock_spin1 ERRORMONITOR_TRACKED tracked begin
        push!(tracked, name => t)
        if length(tracked) >= ERRORMONITOR_SWEEP_AT[]
            sweep_finished_tasks!(tracked)
            ERRORMONITOR_SWEEP_AT[] = max(ERRORMONITOR_SWEEP_MIN, 2 * length(tracked))
        end
    end
    return t
end

# Removes finished entries in place. Not `filter!`: on a `Vector` it also
# shrinks the capacity (`sizehint!`), so every sweep would be followed by the
# list reallocating its way back up to the sweep threshold.
function sweep_finished_tasks!(tracked::Vector{Pair{String,Task}})
    j = 0
    for i in eachindex(tracked)
        entry = tracked[i]
        istaskdone(last(entry)) && continue
        j += 1
        tracked[j] = entry
    end
    resize!(tracked, j)
    return tracked
end

# Finished entries are swept out of `ERRORMONITOR_TRACKED` by the push that
# finds the list has doubled since the previous sweep. That is amortized O(1)
# per push, keeps the list within twice its live size (or the minimum), and
# needs no task of its own. Failures are still reported by the `errormonitor`
# attached to each task; the list only records which tasks to interrupt and
# drop when Dagger's precompile workload ends.
#
# Do not replace this with a periodic reaper task. Its `sleep` timer keeps
# libuv's event loop alive, and Julia writes a package image only once that
# loop is idle (`jl_task_wait_empty`). A precompile workload that runs any
# Dagger task (Dagger's own, or a downstream package's) leaves the eager
# scheduler's tasks tracked, so such a reaper never stops and precompilation
# waits forever, printing "waiting for IO to finish" (Julia 1.10-1.12) or
# "Waiting for background task / IO / timer to finish" (1.13 and later).
const ERRORMONITOR_SWEEP_MIN = 64
const ERRORMONITOR_SWEEP_AT = Ref{Int}(ERRORMONITOR_SWEEP_MIN)

function errormonitor_tracked_set!(name::String, t::Task)
    lock(ERRORMONITOR_TRACKED) do tracked
        for idx in 1:length(tracked)
            if tracked[idx][2] === t
                tracked[idx] = name => t
                return
            end
        end
        error("Task not found in tracked list")
    end
end
const ERRORMONITOR_TRACKED = LockedObject(Pair{String,Task}[])

"""
    unwrap_nested_exception(err::Exception) -> Bool

Extracts the "core" exception from a nested exception."
"""
unwrap_nested_exception(err::CapturedException) =
    unwrap_nested_exception(err.ex)
unwrap_nested_exception(err::RemoteException) =
    unwrap_nested_exception(err.captured)
unwrap_nested_exception(err::DTaskFailedException) =
    unwrap_nested_exception(err.ex)
unwrap_nested_exception(err::TaskFailedException) =
    unwrap_nested_exception(err.t.exception)
unwrap_nested_exception(err::LoadError) =
    unwrap_nested_exception(err.error)
unwrap_nested_exception(err) = err

"Gets a `NamedTuple` of options propagated from `options`."
function get_propagated_options(options::Options)
    # FIXME: Just use an Options as output?
    nt = NamedTuple()
    if options.propagates === nothing
        return nt
    end
    for key in options.propagates
        value = if hasfield(Options, key)
            getfield(options, key)
        else
            throw(ArgumentError("Can't propagate unknown key: $key"))
        end
        nt = merge(nt, (key=>value,))
    end
    return nt
end

has_result(state, thunk) = thunk.cache_ref !== nothing
function load_result(state, thunk)
    @assert (@atomic thunk.finished) "Thunk[$(thunk.id)] is not yet finished"
    return something(thunk.cache_ref)
end
"""
    store_result!(state, thunk, value; error=false)

Store `value` as the result of `thunk` and mark it finished. Uses a
single-finisher CAS on `thunk.finished` so that duplicate or racing
completions (cancellation, worker fault) are silently dropped — only the
first caller proceeds. Returns `true` if this call won the race, `false`
if another finisher already stored a result.
"""
function store_result!(state, thunk, value; error::Bool=false)
    # CAS: exactly one finisher proceeds. `@atomicreplace` returns (old, success).
    _, won = @atomicreplace thunk.finished false => true
    won || return false
    if error && value isa Exception && !(value isa DTaskFailedException)
        thunk.cache_ref = Some{Any}(DTaskFailedException(thunk, thunk, value))
    else
        thunk.cache_ref = Some{Any}(value)
    end
    @atomic thunk.errored = error
    error && task_failed!(thunk, value)
    return true
end

"""
    task_failed!(thunk, value)

Called once, by whoever recorded the failure of `thunk` (its own error or an
upstream's), while the scheduler lock is held. Accelerations whose other
processes cannot see this failure on their own override it for the tasks they
need to tell; it must not block. Does nothing by default.
"""
function task_failed!(thunk, value)
    opts = thunk.options
    # Failure propagation can visit a thunk whose optional execution metadata
    # is absent. It has no acceleration to notify; still finish its futures.
    opts === nothing && return
    accel = opts.acceleration
    accel === nothing || task_failed!(accel, thunk, value)
    return
end
task_failed!(::Dagger.Acceleration, thunk, value) = nothing

function clear_result!(state, thunk)
    @assert islocked(state.lock)
    thunk.cache_ref = nothing
    @atomic thunk.finished = false
    @atomic thunk.errored = false
end

"Seals the futures Treiber list on `thunk` and fulfills all registered futures with its result."
function fill_registered_futures!(state, thunk, failed)
    head = futures_seal!(thunk)
    head === nothing && return
    result = load_result(state, thunk)
    @dagdebug thunk :finish "Notifying futures"
    node = head
    while node !== nothing
        put!(node.future, result; error=failed)
        # The walk owns the chain exclusively after the seal (double-seal
        # returns nothing), so the drained node can be recycled
        next = @atomic node.next
        Dagger.recycle_future_node!(node)
        node = next
    end
end


"""
Seal the dependents Treiber list on `thunk` and, for each captured downstream:
- Atomically decrement its `pending_deps` counter.
- If the counter just hit zero and `failed` is false, append the dependent to
  `ready_out` (the caller schedules it *after* releasing `state.lock`; see
  `schedule_ready!`).
- If `failed` is true or the dependent is already errored, propagate failure
  immediately (regardless of how many other upstreams remain).

This function only *collects* newly-ready dependents; it never calls
`schedule_one!` itself. This is what keeps `state.lock` from being held across
`schedule_one!` (Fix A): the lock-protected finish bookkeeping collects ready
thunks into `ready_out`, and the caller drains that buffer outside the lock so
placement runs lock-free and concurrently across threads.
"""
function schedule_dependents!(state, thunk, failed, ready_out::Vector{Thunk})
    @dagdebug thunk :finish "Checking dependents"
    head = deps_seal!(thunk)
    head === nothing && return
    ctr = 0
    node = head
    while node !== nothing
        dep = node.thunk::Thunk
        # The walk owns the chain exclusively after the seal; take next and
        # recycle the drained node before processing the dependent
        next_node = @atomic node.next
        Dagger.recycle_dep_node!(node)
        node = next_node
        if !failed
            # Push our result into `dep`'s input slots now, while it is still
            # alive, so deferred scheduling of `dep` (Fix A) does not race with
            # delete_unused_task! clearing this thunk's result below.
            resolve_finished_input!(state, dep, thunk)
        end
        n = @atomic dep.pending_deps -= 1   # n = new value after decrement
        # Dataflow invariant check: the counter must never go negative.
        # A negative value means more decrements than increments were issued,
        # which would indicate a bug in the submission-guard protocol.
        @assert n >= 0 "BUG: pending_deps underflow on Thunk[$(dep.id)]: n=$n after decrement by $(thunk.id)"
        if failed || (@atomic dep.errored)
            # Propagate failure immediately — don't wait for the counter to
            # reach zero (mirrors the old DFS semantics in set_failed!).
            ctr += 1
            @dagdebug dep :schedule "Dependent has transitively failed"
            (@atomic dep.finished) || set_failed!(state, thunk, dep)
        elseif n == 0
            # This was the last pending upstream; the dependent is now ready.
            ctr += 1
            @dagdebug dep :schedule "Dependent is now ready"
            # Invariant: if we reached n==0 and are about to schedule,
            # the counter should still be 0 (not driven negative by another
            # concurrent decrement, which would be a protocol error).
            n_now = @atomic dep.pending_deps
            @assert n_now == 0 "Thunk[$(dep.id)] pending_deps drifted from 0 to $n_now between ready decision and schedule_one!"
            if !(@atomic dep.finished)
                # Count `dep` as running *before* the caller decrements
                # `running_count` for the thunk that just freed it (see
                # `finish_task!`), so that no lock-free reader of
                # `running_count` can ever observe a transient 0 while `dep`
                # is still waiting to be fired.
                Threads.atomic_add!(state.running_count, 1)
                push!(ready_out, dep)
            end
        end
    end
    @dagdebug thunk :finish "Marked $ctr dependents as $(failed ? "failed" : "ready")"
end

"""
Prepares the scheduler to schedule `thunk`. Wires dataflow edges and appends any
task that becomes immediately ready to `ready_out`. The caller schedules the
collected thunks *after* releasing `state.lock` (see `schedule_ready!`), so that
`schedule_one!` never runs under the caller's lock.
"""
function reschedule_syncdeps!(state, thunk, ready_out::Vector{Thunk}, seen=nothing)
    Dagger.maybe_take_or_alloc!(RESCHEDULE_SYNCDEPS_SEEN_CACHE[], seen) do seen
        #=FIXME:REALLOC=#
        to_visit = Thunk[thunk]
        while !isempty(to_visit)
            cur = pop!(to_visit)
            push!(seen, cur)

            # Skip thunks that are already registered, running, or done.
            if (@atomic cur.valid)
                continue
            end
            if (@atomic cur.finished) || (@atomic cur.running)
                continue
            end

            # Submission-guard: hold pending_deps at ≥1 while we wire edges
            # so that no upstream can drive it to zero prematurely.
            @atomic cur.pending_deps = 1

            errored_input = nothing
            if cur.options !== nothing && cur.options.syncdeps !== nothing
                for input in Dagger.syncdeps_iterator(cur)
                    if (@atomic input.errored)
                        # Record the first errored upstream; process remaining
                        # edges so we don't skip incrementing for others (they
                        # will be undone by set_failed! if needed).
                        errored_input = input
                        continue
                    end

                    if !(@atomic input.finished)
                        # Register cur as a downstream dependent of input.
                        @atomic cur.pending_deps += 1
                        pushed = deps_push!(input, cur)
                        if !pushed
                            # input finished between our check and the push;
                            # undo the +1 (the seal-swap already happened) and
                            # resolve the slots ourselves, exactly as for an
                            # input that was already finished on entry.
                            @atomic cur.pending_deps -= 1
                            resolve_finished_input!(state, cur, input)
                        end

                        # DFS into input only if we haven't visited it yet and
                        # it is not already registered or running.
                        if !(input in seen) &&
                                !(@atomic input.running) && !(@atomic input.valid)
                            push!(to_visit, input)
                        end
                    else
                        # A finished (non-errored) input contributes no pending
                        # dep -- and gets no dependents entry either, so
                        # `input`'s own `schedule_dependents!` has been and gone
                        # and will never push its result into `cur`'s input
                        # slots. Resolve them here instead, while `input` is
                        # still alive and holding its result.
                        #
                        # This is not an optimization: from here on `cur`
                        # references `input` only *weakly*, and a finished dep
                        # is deliberately never marked `sch_accessible` (see
                        # `eager_submit_internal!`), so dropping the user's
                        # `DTask` lets `unref_thunk!` delete and recycle the
                        # Thunk. The recycled object is handed back out with a
                        # fresh id, `unwrap_weak` starts returning `nothing`,
                        # and the next `collect_task_inputs!` for `cur` trips
                        # the `unwrap_weak_checked` assertion -- inside a
                        # completion handler, on a pooled task whose error
                        # handler only logs, so the dependent is never
                        # scheduled and the scheduler hangs.
                        resolve_finished_input!(state, cur, input)
                    end
                end
            end

            # Release the guard reference.
            n = @atomic cur.pending_deps -= 1   # n = new value after decrement

            if errored_input !== nothing
                # At least one upstream was already errored: fail this thunk.
                # set_failed! calls schedule_dependents!(cur, true) which seals
                # cur.dependents_head, so the schedule_one! below is skipped.
                set_failed!(state, errored_input, cur)
            elseif n == 0 && !(@atomic cur.errored) && !(@atomic cur.finished)
                # All upstream edges satisfied and no error: collect for the
                # caller to schedule outside state.lock. Count it as running
                # immediately (see the matching comment in
                # `schedule_dependents!`) so `running_count` never has a
                # window where it looks like 0 while `cur` awaits firing.
                Threads.atomic_add!(state.running_count, 1)
                push!(ready_out, cur)
            end
        end
    end
end
# N.B. Vector is faster than Set for small collections (which are probably most common)
const RESCHEDULE_SYNCDEPS_SEEN_CACHE = TaskLocalValue{ReusableCache{Set{Thunk},Nothing}}(()->ReusableCache(Set{Thunk}, nothing, 1))

"Marks `thunk` (and all transitive dependents) as failed, then propagates."
function set_failed!(state, origin::Thunk, thunk::Thunk=origin; ex=nothing)
    @assert islocked(state.lock)
    has_result(state, thunk) && return
    @dagdebug thunk :finish "Setting as failed"

    if origin === thunk && ex !== nothing
        store_result!(state, thunk, ex; error=true)
    elseif !has_result(state, thunk)
        origin_ex = load_result(state, origin)
        if origin_ex isa RemoteException
            origin_ex = origin_ex.captured
        end
        if origin_ex isa DTaskFailedException
            origin_ex = origin_ex.ex
        end
        store_result!(state, thunk, DTaskFailedException(thunk, origin, origin_ex); error=true)
    end

    fill_registered_futures!(state, thunk, true)
    thunk.sch_accessible = false

    # Seal the dependents list and propagate failure transitively.
    # schedule_dependents! with failed=true immediately calls set_failed! for
    # each captured dependent, regardless of their pending_deps counter value,
    # mirroring the DFS semantics of the old waiting_data traversal.
    # The failure path never produces newly-*ready* thunks (failed dependents
    # are propagated, not scheduled), so `failed_ready` stays empty; it exists
    # only to satisfy schedule_dependents!'s out-parameter contract.
    failed_ready = Thunk[]
    schedule_dependents!(state, thunk, true, failed_ready)
    @assert isempty(failed_ready) "set_failed! produced ready thunks on the failure path"

    # Only now: each dependent above read this thunk's error with load_result
    delete_unused_task!(state, thunk)
end

"Internal utility, useful for debugging scheduler state."
function print_sch_status(state, thunk; kwargs...)
    iob = IOBuffer()
    print_sch_status(iob, state, thunk; kwargs...)
    seek(iob, 0)
    write(stderr, iob)
end
function print_sch_status(io::IO, state, thunk; offset=0, limit=5, max_inputs=3)
    function status_string(node)
        status = ""
        if (@atomic node.errored)
            status *= "E"
        end
        if (@atomic node.running)
            status *= "R"
        elseif has_result(state, node)
            status *= "C"
        elseif (@atomic node.valid) && !(@atomic node.finished)
            status *= "w"  # waiting (pending_deps > 0 or in proc queue)
        else
            status *= "?"
        end
        status
    end
    if offset == 0
        println(io, "Running ($(state.running_count[])): (use thunk.running to inspect individual tasks)")
        print(io, "($(status_string(thunk))) ")
    end
    println(io, "$(thunk.id): $(thunk.f)")
    # Load the syncdeps set exactly once: datadeps detaches and recycles the
    # pooled set (resetting the field to `nothing`) concurrently with this
    # debug printer, so a re-read between the check and the loop could see
    # `nothing`. Entries are `ThunkSyncdep`s — unwrap the `WeakThunk` form and
    # skip planner-form (`ThunkID`) entries.
    syncdeps = thunk.options.syncdeps
    syncdeps === nothing && return
    for (idx, syncdep) in enumerate(syncdeps)
        input = syncdep.thunk
        if input isa WeakThunk
            input = Dagger.unwrap_weak(input)
            if input === nothing
                println(io, repeat(' ', offset+2), "(???)")
                continue
            end
        end
        input isa Thunk || continue
        if idx > max_inputs
            println(io, repeat(' ', offset+2), "…")
            break
        end
        status = status_string(input)
        let pd = @atomic thunk.pending_deps
            pd > 0 && (status *= "W")  # thunk still has unresolved upstreams
        end
        let dh = @atomic input.dependents_head
            if !(dh isa Sealed) && dh !== nothing
                status *= "w"  # input has registered (not-yet-notified) dependents
            end
        end
        let fh = @atomic input.futures_head
            if !(fh isa Sealed) && fh !== nothing
                status *= "f(?)"  # Treiber list — count not tracked; just signal presence
            end
        end
        print(io, repeat(' ', offset+2), "($status) ")
        if limit > 0
            print_sch_status(io, state, input; offset=offset+2, limit=limit-1)
        else
            println(io, "…")
        end
    end
end

function fetch_report(task)
    try
        fetch(task)
    catch err
        @static if VERSION < v"1.7-rc1"
            stk = Base.catch_stack(task)
        else
            stk = Base.current_exceptions(task)
        end
        err, frames = stk[1]
        rethrow(CapturedException(err, frames))
    end
end

function report_catch_error(err, desc=nothing)
    iob = IOContext(IOBuffer(), :color=>true)
    if desc !== nothing
        println(iob, desc)
    end
    Base.showerror(iob, err)
    Base.show_backtrace(iob, catch_backtrace())
    println(iob)
    seek(iob.io, 0)
    write(stderr, iob)
end

chunktype(x) = typeof(x)
function signature(state, task::Thunk)
    # Memoized: only valid once inputs are resolved (signature() throws
    # otherwise, so we never cache a premature result). A benign write race
    # can only store equal values.
    sig = task.sig
    sig === nothing || return sig
    sig = signature(task.inputs[1], @view task.inputs[2:end])
    task.sig = sig
    return sig
end
function signature(f, args)
    n_pos = count(Dagger.ispositional, args)
    any_kw = any(!Dagger.ispositional, args)
    kw_extra = any_kw ? 2 : 0
    sig = Vector{Any}(undef, 1+n_pos+kw_extra)
    sig[1+kw_extra] = chunktype(f)
    # N.B. The kwarg accumulators are only allocated when there actually are
    # kwargs (the common case has none), so the loop is split on `any_kw`.
    local sig_kwarg_names, sig_kwarg_types
    if any_kw
        #=FIXME:REALLOC_N=#
        sig_kwarg_names = Symbol[]
        sig_kwarg_types = []
    end
    for idx in 1:length(args)
        arg = args[idx]
        value = Dagger.value(arg)
        if value isa Dagger.DTask
            # Only occurs via manual usage of signature
            value = fetch(value; move_value=false, unwrap=false)
        end
        if istask(value)
            throw(ConcurrencyViolationError("Must call `collect_task_inputs!(state, task)` before calling `signature`"))
        end
        T = chunktype(value)
        if Dagger.ispositional(arg)
            sig[1+idx+kw_extra] = T
        else
            push!(sig_kwarg_names, Dagger.pos_kw(arg))
            push!(sig_kwarg_types, T)
        end
    end
    if any_kw
        NT = NamedTuple{(sig_kwarg_names...,), Base.to_tuple_type(sig_kwarg_types)}
        sig[2] = NT
        @static if isdefined(Core, :kwcall)
            sig[1] = typeof(Core.kwcall)
        else
            f_instance = chunktype(f).instance
            kw_f = Core.kwfunc(f_instance)
            sig[1] = typeof(kw_f)
        end
    end
    #=FIXME:UNIQUE=#
    return Signature(sig)
end

function can_use_proc(state, task, gproc, proc, opts, scope)
    # Check against proclist
    if opts.proclist !== nothing
        @warn "The `proclist` option is deprecated, please use scopes instead\nSee https://juliaparallel.org/Dagger.jl/stable/scopes/ for details" maxlog=1
        if opts.proclist isa Function
            if !Base.invokelatest(opts.proclist, proc)
                @dagdebug task :scope "Rejected $proc: proclist(proc) == false"
                return false, scope
            end
            scope = constrain(scope, Dagger.ExactScope(proc))
        elseif opts.proclist isa Vector
            if !(typeof(proc) in opts.proclist)
                @dagdebug task :scope "Rejected $proc: !(typeof(proc) in proclist) ($(opts.proclist))"
                return false, scope
            end
            scope = constrain(scope,
                              Dagger.UnionScope(map(Dagger.ProcessorTypeScope, opts.proclist)))
        else
            throw(SchedulingException("proclist must be a Function, Vector, or nothing"))
        end
        if scope isa Dagger.InvalidScope
            @dagdebug task :scope "Rejected $proc: Not contained in task scope ($scope)"
            return false, scope
        end
    end

    # Check against single
    if opts.single !== nothing
        @warn "The `single` option is deprecated, please use scopes instead\nSee https://juliaparallel.org/Dagger.jl/stable/scopes/ for details" maxlog=1
        if root_worker_id(gproc) != opts.single
            @dagdebug task :scope "Rejected $proc: gproc root_worker_id ($(root_worker_id(gproc))) != single ($(opts.single))"
            return false, scope
        end
        scope = constrain(scope, Dagger.ProcessScope(opts.single))
        if scope isa Dagger.InvalidScope
            @dagdebug task :scope "Rejected $proc: Not contained in task scope ($scope)"
            return false, scope
        end
    end

    # Check against scope
    if !Dagger.proc_in_scope(proc, scope)
        @dagdebug task :scope "Rejected $proc: Not contained in task scope ($scope)"
        return false, scope
    end

    # Check against function and arguments
    Tf = chunktype(task.f)
    if !Dagger.iscompatible_func(proc, opts, Tf)
        @dagdebug task :scope "Rejected $proc: Not compatible with function type ($Tf)"
        return false, scope
    end
    for arg in task.inputs[2:end]
        value = unwrap_weak_checked(Dagger.value(arg))
        if value isa Thunk
            value = load_result(state, value)
        end
        Targ = chunktype(value)
        if !Dagger.iscompatible_arg(proc, opts, Targ)
            @dagdebug task :scope "Rejected $proc: Not compatible with argument type ($Targ)"
            return false, scope
        end
    end

    @label accept

    @dagdebug task :scope "Accepted $proc"
    return true, scope
end

function has_capacity(state, p, gp, time_util, alloc_util, occupancy, sig)
    T = typeof(p)
    sig_hash = sig isa Dagger.Signature ? sig.hash : Dagger.signature_hash(sig)
    worker_id = gp isa Int ? gp : (gp isa OSProc ? gp.pid : myid())
    # Estimates come from the running per-signature summary, not the bounded
    # per-task cache: a region larger than that cache's bound evicts every
    # sample of the signatures before it, and the placeholder below then
    # decides placement (see `CostSummary`). Reading the summary is a few
    # dictionary lookups; the cache needed a snapshot and a scan per task.
    summary = global_cost_summary()
    # FIXME: MaxUtilization
    est_time_util = if time_util !== nothing && haskey(time_util, T)
        round(UInt64, time_util[T] * 1000^3)::UInt64
    else
        runtime = runtime_estimate(summary, sig_hash, T)
        runtime !== nothing ? runtime : UInt64(1000^3)
    end
    est_alloc_util = if alloc_util !== nothing && haskey(alloc_util, T)
        (alloc_util[T])::UInt64
    else
        alloc = alloc_estimate(summary, sig_hash, p)
        alloc !== nothing ? alloc : UInt64(0)
    end
    est_occupancy::UInt32 = typemax(UInt32)
    if occupancy !== nothing
        occ = nothing
        if haskey(occupancy, T)
            occ = occupancy[T]
        elseif haskey(occupancy, Any)
            occ = occupancy[Any]
        end
        if occ !== nothing
            # Clamp to 0-1, and scale between 0 and `typemax(UInt32)`
            est_occupancy = Base.unsafe_trunc(UInt32, clamp(occ, 0, 1) * typemax(UInt32))
        end
    end
    #= FIXME: Estimate if cached data can be swapped to storage
    storage = storage_resource(p)
    real_alloc_util = state.worker_storage_pressure[gp][storage]
    real_alloc_cap = state.worker_storage_capacity[gp][storage]
    if est_alloc_util + real_alloc_util > real_alloc_cap
        return false, est_time_util, est_alloc_util
    end
    =#
    return true, est_time_util, est_alloc_util, est_occupancy
end

# Both placement paths reserve through this operation so completion always
# releases the exact counter and estimate that placement credited.
function reserve_pressure!(state, task_id::Int, counter_ref::Threads.Atomic{UInt64}, est::UInt64)
    Threads.atomic_add!(counter_ref, est)
    lock(state.running_pressure_refs)
    try
        Dagger.payload(state.running_pressure_refs)[task_id] = (counter_ref, est)
    finally
        unlock(state.running_pressure_refs)
    end
    return counter_ref
end

"Like `sum`, but replaces `nothing` entries with the average of non-`nothing` entries."
function impute_sum(xs)
    total = 0
    nothing_count = 0
    something_count = 0
    for x in xs
        if isnothing(x)
            nothing_count += 1
        else
            something_count += 1
            total += x
        end
    end

    something_count == 0 && return 0
    return total + nothing_count * total / something_count
end

"Collects all arguments for `task`, converting Thunk inputs to Chunks."
collect_task_inputs!(state, task::Thunk) =
    collect_task_inputs!(state, task.inputs)
function collect_task_inputs!(state, inputs)
    for idx in 1:length(inputs)
        input = unwrap_weak_checked(Dagger.value(inputs[idx]))
        if istask(input)
            # N.B. The resolved result is stored STRONGLY: the consumer is now
            # the owner keeping it alive until its own teardown. (It was
            # previously wrap_weak'd, which relied on `equiv_chunks` pinning
            # every result — but that pin was immortal, leaking all results;
            # with weak equiv_chunks values, a weak slot could expire between
            # the producer's teardown and this task firing.)
            inputs[idx].value = load_result(state, input)
        end
    end
    return
end

"""
Push the (already-available) result of a just-finished upstream `up` into every
input slot of `dep` that references it, replacing the `Thunk` reference with the
resolved `Chunk`/value.

This is the dataflow "result push" that makes deferred scheduling safe:
because `schedule_one!`/`collect_task_inputs!` for a freed dependent runs
*after* the finishing node's `finish_task!` (which may `delete_unused_task!` the
node and clear its `cache_ref`), the dependent can not rely on the
upstream surviving until it is scheduled. By resolving the slot here — under
`state.lock`, while `up`'s result is still present — the dependent's later
`collect_task_inputs!` sees a `Chunk` (not a `Thunk`) and never calls
`load_result` on the (possibly deleted) upstream.
"""
function resolve_finished_input!(state, dep::Thunk, up::Thunk)
    inputs = dep.inputs
    for idx in 1:length(inputs)
        # N.B. Use the non-asserting `unwrap_weak`: we only act on the slot that
        # references `up` (which is alive — it just finished). A *sibling* slot's
        # weak `Thunk` ref may already have been collected (returns `nothing`),
        # and that's fine: it can't be `up`, so we skip it. `unwrap_weak_checked`
        # would instead assert and crash the completion worker.
        input = unwrap_weak(Dagger.value(inputs[idx]))
        if input === up
            # Stored strongly — see collect_task_inputs! for rationale
            inputs[idx].value = load_result(state, up)
        end
    end
    return
end

"""
Estimates the cost of scheduling `task` on each processor in `procs`. Considers
current estimated per-processor compute pressure, and transfer costs for each
`Chunk` argument to `task`. Returns `(procs, costs)`, with `procs` sorted in
order of ascending cost.
"""
function estimate_task_costs(state, procs, task; sig=nothing)
    sorted_procs = Vector{Processor}(undef, length(procs))
    costs = Dict{Processor,Float64}()
    estimate_task_costs!(sorted_procs, costs, state, procs, task; sig)
    return sorted_procs, costs
end
const DEFAULT_TRANSFER_RATE = UInt64(1_000_000)
const EMPTY_TRANSFER_RATES = Dict{Processor,UInt64}()

# The candidates are a `Vector{Processor}`, so every call on an element (`get_parent`,
# `root_worker_id`, a lookup keyed by it) is a dynamic dispatch; at 1-2 us apiece on a
# slow core that was most of the per-candidate cost. Nearly always all candidates have
# one concrete type (every thread of a process): pass it as a function barrier, so the
# loops below are compiled for it. Mixed candidates use `Processor` and stay dynamic.
function candidate_type(procs)
    P = typeof(@inbounds procs[1])
    for idx in 2:length(procs)
        typeof(@inbounds procs[idx]) === P || return Processor
    end
    return P
end

function fill_pressures!(pressures, procs, wtp, ::Type{P}) where {P}
    last_pid = -1
    local proc_map
    for idx in eachindex(procs)
        proc = (@inbounds procs[idx])::P
        pid = Dagger.root_worker_id(get_parent(proc))
        if pid != last_pid
            proc_map = get(wtp, pid, nothing)
            last_pid = pid
        end
        if proc_map === nothing
            @inbounds pressures[idx] = UInt64(0)
            continue
        end
        counter_ref = get(proc_map, proc, nothing)
        @inbounds pressures[idx] = counter_ref === nothing ? UInt64(0) : counter_ref[]
    end
    return
end

# Returns whether every candidate costs the same
function fill_costs!(cost_vec, procs, summary, sig_hash, pressures, tx_costs, have_chunks, ::Type{P}) where {P}
    first_cost = 0.0
    all_equal = true
    for idx in eachindex(procs)
        proc = (@inbounds procs[idx])::P
        gproc = get_parent(proc)
        pid = Dagger.root_worker_id(gproc)
        runtime = runtime_estimate(summary, sig_hash, typeof(proc))
        est_time_util = runtime !== nothing ? runtime : UInt64(1000^3)
        # Add fixed cost for cross-worker task transfer (esimated at 1ms)
        # TODO: Actually estimate/benchmark this
        task_xfer_cost = pid != myid() ? 1_000_000 : 0 # 1ms

        # N.B. `tx_rate` is in bytes per *second* (see the `transfer_rate`
        # metadata `do_task` reports, which divides by a nanosecond
        # duration scaled by 10^9), so `bytes/tx_rate` comes out in
        # seconds while every other term here is in nanoseconds. Scale it
        # up, or transfer cost is discounted by a factor of a billion and
        # data locality never affects the choice of processor.
        tx_cost = if have_chunks
            rate = transfer_rate_estimate(summary, proc, pid)
            tx_rate = rate !== nothing ? rate : DEFAULT_TRANSFER_RATE
            (tx_costs[gproc]/tx_rate) * 1e9
        else
            0.0
        end
        cost = est_time_util + @inbounds(pressures[idx]) + tx_cost + task_xfer_cost
        @inbounds cost_vec[idx] = cost
        if idx == 1
            first_cost = cost
        elseif cost != first_cost
            all_equal = false
        end
    end
    return all_equal
end

# How many of the cheapest candidates `order_candidates!` ranks exactly.
const PLACEMENT_SELECT = 4

# The scheduler tries candidates in order and nearly always takes the first, so a
# full shuffle plus a full sort (O(np log np) per task, growing with the thread
# count) is more than it needs. Rotate by a random offset (fair for equal costs)
# and select only the cheapest few into the front; the tail keeps rotation order.
# Reservoir sampling gives each tied minimum equal probability even when the
# minima are separated by different numbers of higher-cost candidates.
# N.B. A plain function: inside the `@reusable` block `best`/`bc` were captured
# and reassigned, i.e. boxed, and every comparison became a dynamic dispatch.
function order_candidates!(P::Vector{Int}, cost_vec::Vector{Float64}, all_equal::Bool)
    np = length(P)
    off = rand(1:np)
    @inbounds for idx in 1:np
        k = off + idx
        P[idx] = k > np ? k - np : k
    end
    all_equal && return
    @inbounds for j in 1:min(np - 1, PLACEMENT_SELECT)
        best = j
        bc = cost_vec[P[j]]
        ties = 1
        for k in (j+1):np
            ck = cost_vec[P[k]]
            if ck < bc
                best = k
                bc = ck
                ties = 1
            elseif ck == bc
                ties += 1
                rand(1:ties) == 1 && (best = k)
            end
        end
        P[j], P[best] = P[best], P[j]
    end
    return
end

# With many candidates that are all threads of one process, the cost of a candidate is its
# reserved pressure and nothing else (same-worker transfers are free, `est_time_util` is the
# same for every candidate), so ranking all of them reads every counter, shuffles and sorts:
# O(threads) work per task that grew to ~50 us at 64 threads on our cluster. The scheduler only
# needs a good first choice, because idle runners steal what is queued behind a busy one.
# Choose the less loaded of two random candidates instead ("power of two choices": the
# maximum load stays within O(log log n) of the mean), and keep the rest in rotation order as
# fallbacks for the capacity checks.
const TWO_CHOICES_MIN = 8   # candidates

# The pid shared by every candidate, or -1
function single_worker_pid(procs, ::Type{P}) where {P}
    pid = Dagger.root_worker_id(@inbounds(procs[1])::P)
    for idx in 2:length(procs)
        Dagger.root_worker_id(@inbounds(procs[idx])::P) == pid || return -1
    end
    return pid
end

# Compute-only ranking is valid for same-worker CPU threads. Other processor
# kinds may have distinct memory spaces and transfer costs even on one worker.
two_choices_pid(procs) = candidate_type(procs) === Dagger.ThreadProc ?
    single_worker_pid(procs, Dagger.ThreadProc) : -1

function place_two_choices!(sorted_procs, state, procs, np::Int, pid::Int)
    i1 = rand(1:np)
    i2 = rand(1:np-1)
    i2 >= i1 && (i2 += 1)
    p1 = @inbounds procs[i1]
    p2 = @inbounds procs[i2]
    # One acquisition for both counters. N.B. Explicit lock/unlock, and the result returned
    # from the `try`, so nothing is captured and reassigned (which would box it).
    lock(state.worker_time_pressure)
    c1, c2 = try
        wtp = Dagger.payload(state.worker_time_pressure)
        proc_map = get(wtp, pid, nothing)
        if proc_map === nothing
            (UInt64(0), UInt64(0))
        else
            r1 = get(proc_map, p1, nothing)
            r2 = get(proc_map, p2, nothing)
            (r1 === nothing ? UInt64(0) : r1[], r2 === nothing ? UInt64(0) : r2[])
        end
    finally
        unlock(state.worker_time_pressure)
    end
    first_idx, second_idx = c2 < c1 ? (i2, i1) : (i1, i2)
    @inbounds sorted_procs[1] = procs[first_idx]
    @inbounds sorted_procs[2] = procs[second_idx]
    pos = 3
    off = rand(1:np)
    for k in 1:np
        j = off + k
        j > np && (j -= np)
        (j == first_idx || j == second_idx) && continue
        @inbounds sorted_procs[pos] = procs[j]
        pos += 1
    end
    return
end

"""
    estimate_task_costs!(sorted_procs, costs, state, procs, task; sig=nothing)

Fill `sorted_procs` with `procs`, selecting the cheapest four candidates first.
The remaining candidates retain a random rotation order, so a fallback beyond
those four need not choose the next cheapest processor. `costs` is an optional
`Dict{Processor,Float64}` that receives the estimate of each processor; the scheduler
passes `nothing`, because a dictionary keyed by an abstractly typed, isbits processor
allocates a box for every insertion and is looked up again by the sort.

N.B. Everything is kept in vectors aligned with `procs`, and what is the same for every
candidate is computed once: this runs for every task with several candidate processors
(any unscoped task on a multi-threaded process), where the dictionaries and per-
candidate lookups cost about 130 us for 16 threads and grew with the thread count.
"""
@reuse_scope function estimate_task_costs!(sorted_procs, costs, state, procs, task; sig=nothing)
    np = length(procs)
    np == 0 && return   # nothing to rank: the caller reports "No processors available"
    if np == 1
        # Nothing to rank: the costs only exist to order the candidates, and a
        # scan of the task's chunks to order one of them is pure overhead. This
        # is the common shape for Datadeps, which pins every task to one space.
        proc = procs[1]
        sorted_procs[1] = proc
        costs === nothing || (costs[proc] = 0.0)
        return
    end

    if costs === nothing && np > TWO_CHOICES_MIN
        pid = two_choices_pid(procs)
        if pid >= 0
            place_two_choices!(sorted_procs, state, procs, np, pid)
            return
        end
    end

    # Find all Chunks
    chunks = @reusable_vector :estimate_task_costs_chunks Union{Chunk,Nothing} nothing 32
    for input in task.inputs
        # `isa` on the value, not `<:` on its runtime type: `Chunk` is parametric, and the
        # subtype query went through the type-matching machinery for every input of
        # every scheduled task
        v = Dagger.value(input)
        v isa Chunk && push!(chunks, v)
    end
    have_chunks = !isempty(chunks)

    # Estimate the cost of executing the task itself. Unlike the old
    # signature-keyed cache, MetricsTracker records a runtime per (signature,
    # processor), so this is resolved per candidate in the cost loop below --
    # that per-processor split is what lets the scheduler prefer a processor
    # type that is actually faster for this signature.
    if sig === nothing
        sig = signature(task.f, task.inputs)
    end
    sig_hash = sig isa Dagger.Signature ? sig.hash : Dagger.signature_hash(sig)
    # Runtimes and transfer rates come from the running summary (see
    # `CostSummary`): a few dictionary lookups per candidate, and the
    # estimates survive the per-task cache's bound.
    summary = global_cost_summary()

    # Estimate network transfer cost per *parent* processor. Chunks are located
    # per worker, so this depends only on `get_parent(proc)`, and `procs` is
    # commonly every thread of a single worker -- computing it per processor
    # would redo identical work (a scan of every chunk) once per thread. With no
    # Chunk argument there is nothing to transfer and the table stays empty.
    # N.B. We treat same-worker transfers as having zero transfer cost
    # TODO: For non-Chunk, model cost from scheduler to worker
    # TODO: Measure and model processor move overhead
    tx_costs = @reusable_dict :estimate_task_costs_tx_costs Processor Float64 OSProc() 0.0 8
    if have_chunks
        for proc in procs
            gproc = get_parent(proc)
            haskey(tx_costs, gproc) && continue
            chunks_filt = Iterators.filter(c->get_parent(processor(c)) != gproc, chunks)
            tx_costs[gproc] = impute_sum(datasize(chunk) for chunk in chunks_filt)
        end
    end
    empty!(chunks)

    # Look up each candidate processor's currently-reserved compute pressure
    # (tasks already scheduled to it but not yet finished), so that busy
    # processors are considered costlier than idle ones.
    # N.B. This is inherently *per-processor*: folding it into a single sum
    # added to every candidate is a constant offset that cancels out of the
    # comparison, leaving the scheduler blind to which processors are idle.
    # Gathered in its own pass so `worker_time_pressure` is locked once, and
    # not nested inside the `worker_transfer_rate` hold below. The per-worker
    # table is looked up once per run of candidates of the same worker.
    pressures = @reusable_vector :estimate_task_costs_pressures UInt64 UInt64(0) 32
    resize!(pressures, np)
    P = candidate_type(procs)
    lock(state.worker_time_pressure) do wtp
        fill_pressures!(pressures, procs, wtp, P)
    end

    # Estimate total cost for executing this task on each candidate processor.
    # The transfer-rate table is taken once rather than once per processor.
    # N.B. `all_equal` is returned from the locked block rather than assigned
    # to a captured outer local, which would Core.Box it.
    cost_vec = @reusable_vector :estimate_task_costs_costs Float64 0.0 32
    resize!(cost_vec, np)
    all_equal = fill_costs!(cost_vec, procs, summary, sig_hash, pressures, tx_costs, have_chunks, P)
    empty!(tx_costs)
    empty!(pressures)

    # Shuffle procs around, so equally-costly procs are equally considered, then
    # sort the shuffled indices by lowest cost first (stable, so ties keep their
    # random order). The sort is skipped when every processor costs the same (the
    # usual single-worker case), where the shuffle already gives the arbitrary-
    # but-fair order that sorting would leave us with anyway.
    @reusable :estimate_task_costs_P Vector{Int} 0 4 np P begin
        resize!(P, np)
        if costs === nothing
            order_candidates!(P, cost_vec, all_equal)
        else
            copyto!(P, 1:np)
            randperm!(P)
            all_equal || sort!(P, by=i->@inbounds(cost_vec[i]))
        end
        for idx in 1:np
            @inbounds sorted_procs[idx] = procs[P[idx]]
        end
    end
    if costs !== nothing
        for idx in 1:np
            costs[procs[idx]] = cost_vec[idx]
        end
    end
    empty!(cost_vec)
    return
end

"""
    walk_data(f, x)

Walks the data contained in `x` in DFS fashion, and executes `f` at each object
that hasn't yet been seen.
"""
function walk_data(f, @nospecialize(x))
    action = f(x)
    if action !== missing
        return action
    end

    seen = IdDict{Any,Nothing}()
    to_visit = Any[x]

    while !isempty(to_visit)
        y = pop!(to_visit)
        if !walk_data_inner(f, y, seen, to_visit)
            return false
        end
    end

    return true
end
function walk_data_inner(f, x, seen, to_visit)
    if !isstructtype(typeof(x))
        return true
    end
    for field in fieldnames(typeof(x))
        isdefined(x, field) || continue
        next = getfield(x, field)
        if !haskey(seen, next)
            seen[next] = nothing
            action = f(next)
            if action === false
                return false
            elseif action === missing
                push!(to_visit, next)
            end
        end
    end
    return true
end
function walk_data_inner(f, x::Union{Array,Tuple}, seen, to_visit)
    for idx in firstindex(x):lastindex(x)
        if x isa Array
            isassigned(x, idx) || continue
        end
        next = x[idx]
        if !haskey(seen, next)
            seen[next] = nothing
            action = f(next)
            if action === false
                return false
            elseif action === missing
                push!(to_visit, next)
            end
        end
    end
    return true
end
walk_data_inner(f, ::DataType, seen, to_visit) = true

"Walks `x` and returns a `Bool` indicating whether `x` is safe to serialize."
function walk_storage_safe(@nospecialize(x))
    safe = Ref{Bool}(true)
    walk_data(x) do y
        action = storage_safe(y)
        if action === false
            safe[] = false
        end
        return action
    end
    safe[]
end

storage_safe(::T) where T = storage_safe_type(T)

function storage_safe_type(::Type{T}) where T
    isprimitivetype(T) && return true
    isabstracttype(T) && return missing
    if T isa Union
        for S in Base.uniontypes(T)
            action = storage_safe_type(S)
            if action !== true
                return action
            end
        end
    end
    return true
end
storage_safe_type(::Type{A}) where {A<:Array{T}} where {T} =
    storage_safe_type(T)

storage_safe_type(::Type{Thunk}) = false
storage_safe_type(::Type{Dagger.DTask}) = false
storage_safe_type(::Type{<:Chunk}) = false
storage_safe_type(::Type{MemPool.DRef}) = false
storage_safe_type(::Type{<:Ptr}) = false
storage_safe_type(::Type{<:Core.LLVMPtr}) = false
