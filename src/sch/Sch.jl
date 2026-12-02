module Sch

import Preferences: @load_preference
if @load_preference("distributed-package") == "DistributedNext"
    import DistributedNext: Future, ProcessExitedException, RemoteChannel, RemoteException, myid, remote_do, remotecall_fetch, remotecall_wait, workers
else
    import Distributed: Future, ProcessExitedException, RemoteChannel, RemoteException, myid, remote_do, remotecall_fetch, remotecall_wait, workers
end

import MemPool
import MemPool: DRef, StorageResource
import MemPool: poolset, storage_capacity, storage_utilized
import Random: randperm, randperm!
import Base: @invokelatest

import ..Dagger
import ..Dagger: Context, Processor, SchedulerOptions, Options, Thunk, WeakThunk, ThunkFuture, ThunkID, DTaskFailedException, Chunk, WeakChunk, OSProc, AnyScope, DefaultScope, InvalidScope, LockedObject, Argument, Signature
import ..Dagger: Sealed, SEALED, FutureNode, futures_push!, futures_seal!
import ..Dagger: DepNode, deps_push!, deps_seal!
import ..Dagger: order, dependents, noffspring, istask, inputs, unwrap_weak, unwrap_weak_checked, wrap_weak, tochunk, timespan_start, timespan_finish, procs, move, chunktype, default_enabled, processor, get_processors, get_parent, execute!, rmprocs!, task_processor, constrain, cputhreadtime, maybe_take_or_alloc!
import ..Dagger: datasize, root_worker_id, is_local_processor, fire_order_key, short_name, select_processors_uniform!, processor_order_key, uniform_execution, current_acceleration, set_task_acceleration!, scheduling_ignore_capacity, scheduling_task_occupancy, schedule_argument_move, argument_move_may_inline, sched_move, bind_moved_argument
import ..Dagger: @dagdebug, @safe_lock_spin1, @maybelog, @take_or_alloc!
import ..Dagger: LogCompute, LogComputeId, LogMove, LogMoveId, LogTake, LogTakeId
import ..Dagger: LogProcRunWait, LogProcRunWaitId, LogProcRunFetch, LogProcRunFetchId
import ..Dagger: LogEnqueue, LogEnqueueId, LogSchedule, LogScheduleId, LogFire, LogFireId, LogFinish, LogFinishId
import TimespanLogging: @logstart, @logfinish
import DataStructures: PriorityQueue

import ..Dagger: ReusableCache, ReusableLinkedList, ReusableDict
import ..Dagger: @reusable, @reusable_dict, @reusable_vector, @reusable_tasks, @reuse_scope, @reuse_defer_cleanup

import TimespanLogging

import TaskLocalValues: TaskLocalValue
import ScopedValues: ScopedValue, @with, with

import ..Dagger: SignatureMetric, ProcessorMetric, WorkerMetric, TransferSizeMetric, TransferTimeMetric, TransferRateMetric
import ..Dagger: execute_metrics_spec, metrics_lookup_runtime, metrics_lookup_alloc, metrics_lookup_transfer_rate
import ..Dagger: global_cost_summary, runtime_estimate, alloc_estimate, transfer_rate_estimate
import ..Dagger: collect_task_metrics, apply_task_metrics!, records_metrics
import ..Dagger.MetricsTracker as MT


include("util.jl")
include("fault-handler.jl")
include("dynamic.jl")

struct TaskResult
    pid::Int
    proc::Processor
    thunk_id::Int
    result::Any
    metadata::Union{NamedTuple,Nothing}
end

const AnyTaskResult = Union{RescheduleSignal, TaskResult}

"""
    ComputeState

The internal state-holding struct of the scheduler.

Fields:
- `uid::UInt64` - Unique identifier for this scheduler instance
- `initial_ready::Vector{Thunk}` - Bootstrap buffer: thunks that became ready during `start_state` wiring (before workers are online). Drained once in `scheduler_init` via `schedule_one!`; empty for the lifetime of the scheduler loop.
- `ctx::Context` - The scheduler context; stored here so `schedule_one!` and friends can access it without threading `ctx` through every call site.
- `sch_options::SchedulerOptions` - Scheduler-wide options; stored for the same reason as `ctx`.
- `running_count::Threads.Atomic{Int}` - Number of `Thunk`s that are running *or* have become ready but are not yet fired (replaces `running::Set{Thunk}`; per-thunk state lives on `thunk.running` and `thunk.running_on`). A thunk is credited here the moment it's placed into a `ready_out` buffer (`schedule_dependents!`/`reschedule_syncdeps!`/`start_state`), not when `fire_tasks!` actually dispatches it — this way, whenever a finishing thunk's decrement frees up a new ready dependent, the corresponding increment always happens first, so the counter never has a transient window where it looks like 0 while replacement work is still pending. Every code path that removes a thunk from a `ready_out` buffer without ultimately running it through `finish_task!` (the scheduling-inconsistency and no-processors-available/invalid-scope branches in `schedule_one!`) must release its credit with a matching decrement.
- `thunk_dict::LockedObject{Dict{Int, WeakThunk}}` - Maps from thunk IDs to a `Thunk`; has its own lock so it can be accessed independently of `state.lock`
- `node_order::Any` - Function that returns the order of a thunk
- `equiv_chunks::LockedObject{WeakKeyDict{DRef,WeakRef}}` - Cache mapping from `DRef` to a `Chunk` which contains it (held weakly; a strong `Chunk` value would root its own key and leak every entry); has its own lock
- `worker_time_pressure::LockedObject{Dict{Int,Dict{Processor,Threads.Atomic{UInt64}}}}` - Maps from worker ID to per-processor pressure counters (atomic leaves, own lock for membership changes; capture-the-ref invariant: hold the Atomic object across reserve→release)
- `worker_storage_pressure::LockedObject{Dict{Int,Dict{Union{StorageResource,Nothing},UInt64}}}` - Maps from worker ID to storage resource pressure (own lock)
- `worker_storage_capacity::LockedObject{Dict{Int,Dict{Union{StorageResource,Nothing},UInt64}}}` - Maps from worker ID to storage resource capacity (own lock)
- `worker_loadavg::LockedObject{Dict{Int,NTuple{3,Float64}}}` - Worker load average (own lock)
- `worker_chans::Dict{Int, Tuple{RemoteChannel,RemoteChannel}}` - Communication channels between the scheduler and each worker
- `running_pressure_refs::LockedObject{Dict{Int,Tuple{Threads.Atomic{UInt64},UInt64}}}` - Maps running thunk IDs to their captured pressure counter ref and reserved estimate; used for symmetric atomic release on completion; own lock for thread-safe access from concurrent `schedule_one!` calls
- `halt::Base.Event` - Event indicating that the scheduler is halting
- `lock::ReentrantLock` - Lock around operations which modify the state
- `thunks_to_delete::Set{Thunk}` - The list of `Thunk`s ready to be deleted upon completion.
- `chan::RemoteChannel{Channel{AnyTaskResult}}` - Channel for receiving completed thunks.

Note: `errored`, `valid`, `running`, and `running_on` per-thunk state now live directly on
`Thunk` fields (`thunk.errored`, `thunk.valid`, `thunk.running`, `thunk.running_on`).
Per-thunk futures use the Treiber list `thunk.futures_head` (`futures_push!`/`futures_seal!`).
Per-thunk dependency tracking uses `thunk.pending_deps` (dataflow counter) and
`thunk.dependents_head` (downstream Treiber list, `deps_push!`/`deps_seal!`).
`initial_ready` replaces `ready`; `schedule_one!` is called inline from the
completion handler (via `schedule_dependents!`) so there is no central ready queue.
"""
# Cache of compatible-processor sets keyed by (accel, scope, procs).
# `compatible_processors` rebuilds ProcessScopes/ExactScopes and a Set per
# call, but its inputs are steady across tasks (datadeps exec scopes are
# LFU-cached per processor), so a bounded LFU makes it a lookup. The cached
# Sets are shared and must not be mutated by callers.
# N.B. The scope is keyed by objectid — content-equal but distinct scope
# instances just recompute — because structural UnionScope hashing/equality
# box tuple elements on every Dict probe, which was hot. Datadeps exec scopes
# come from a per-processor LFU cache and are identity-stable. The procs
# vector is fresh per call, so it is verified by contents on a hit.
# The entry retains the scope object itself: hits require `===`, which both
# guards against objectid reuse after GC and keeps the scope alive so its id
# cannot be recycled while the entry lives.
# One cached (accel, scope, procs) lookup. `ordered` is the same set in the
# acceleration's canonical order, built on first use by uniform placement. It is
# filled without the cache lock, so it is atomic: the release store publishes the
# fully built vector to a thread that reads it with an acquire load.
mutable struct CompatEntry
    const generation::UInt
    const scope::Any
    const procs::Vector{Processor}
    const compat::Set{Processor}
    @atomic ordered::Union{Nothing,Vector{Processor}}
    # The local fast path's view of this set (`missing` until first asked; see fastpath.jl)
    @atomic fast::Any
end
const COMPAT_PROCS_GENERATION = Threads.Atomic{UInt}(0)
const COMPAT_PROCS_CACHE = LockedObject(Dagger.BasicLFUCache{Tuple{UInt,UInt},CompatEntry}(256))
# Drop all cached compatible-processor sets. Called whenever the processor
# hierarchy changes (add/delete_processor_callback!) — a callback change alters
# `get_processors(::OSProc)` without changing the (accel, scope, procs) key, so
# existing entries would otherwise serve stale sets (e.g. missing a processor
# type registered by a just-loaded extension, like PythonExt's
# PythonProcessor). This also flushes entries baked into the pkgimage by the
# precompile workload (both cache-key objectids are content-stable across
# sessions): `__init__`'s per-thread callback registrations trigger it.
function invalidate_compat_procs_cache!()
    @safe_lock_spin1 COMPAT_PROCS_CACHE cache begin
        Threads.atomic_add!(COMPAT_PROCS_GENERATION, UInt(1))
        empty!(cache)
    end
    invalidate_fast_index!()
    return
end
# Cache key of a scope. `objectid` of a union scope hashes every member (one `ExactScope` per
# thread for the scopes Datadeps hands out), O(threads) work per task: 40 us at 64 threads.
# A large union is keyed by its length and its first and last member instead: still a function of
# the *contents*, so the equal union a later Datadeps region builds finds the entry of the earlier
# one (a key by address does not: every region would add 64 never-hit entries, and once the
# frequency-ordered cache is full the new, frequency-1 keys are evicted at once, so every task of
# the region misses). The hit test `entry.scope === scope` compares the members, and a collision
# of two different unions only replaces the entry. A small union, or any other scope, keeps `objectid`.
const SCOPE_KEY_UNION_MIN = 8
scope_key(scope) = objectid(scope)
function scope_key(scope::Dagger.UnionScope)
    scopes = scope.scopes
    n = length(scopes)
    n > SCOPE_KEY_UNION_MIN || return objectid(scope)
    return hash(n, hash(objectid(@inbounds(scopes[1])), UInt(objectid(@inbounds(scopes[n])))))
end
function compat_entry(accel, scope, procs::Vector{<:Processor})
    key = (objectid(accel), scope_key(scope))
    while true
        generation, cached = @safe_lock_spin1 COMPAT_PROCS_CACHE cache begin
            generation = COMPAT_PROCS_GENERATION[]
            entry = get(cache.cache, key, nothing)
            if entry !== nothing && entry.scope === scope && entry.procs == procs
                cache.freq[key] += 1
                (generation, entry)
            else
                (generation, nothing)
            end
        end
        cached !== nothing && return cached::CompatEntry
        compat = Dagger.compatible_processors(accel, scope, procs)
        entry = CompatEntry(generation, scope, Vector{Processor}(procs), compat, nothing, missing)
        published = @safe_lock_spin1 COMPAT_PROCS_CACHE cache begin
            # Invalidation may have run while compatible_processors computed.
            # Never put its pre-invalidation answer back into either cache.
            if generation != COMPAT_PROCS_GENERATION[]
                nothing
            elseif haskey(cache.cache, key)
                cache.cache[key] = entry
            else
                get!(()->entry, cache, key)
            end
        end
        published !== nothing && return published::CompatEntry
    end
end
compatible_processors_cached(accel, scope, procs::Vector{<:Processor}) =
    compat_entry(accel, scope, procs).compat

"""
    compatible_processors_ordered(accel, scope, procs) -> Vector{Processor}

The compatible processors in `accel`'s canonical order (see
`Dagger.sort_processors_canonical!`), cached with the compatible set so uniform
placement sorts a given candidate set once, not once per task. The returned
vector is shared: callers must not mutate it.
"""
function compatible_processors_ordered(accel, scope, procs::Vector{<:Processor})
    # The lock-free snapshot of the local fast path (see fastpath.jl) instead of the cache behind one lock:
    # every placing thread of every task took that lock, 12-29 us per task at 64 threads on our cluster.
    # Same entries, same canonical order; a miss falls through to `compat_entry`.
    entry = fast_compat_entry(accel, scope, procs)
    ordered = @atomic :acquire entry.ordered
    if ordered === nothing
        # Two threads may both get here and sort the same set; the result is
        # deterministic, so whichever store lands last is equal to the other.
        ordered = Dagger.sort_processors_canonical!(Vector{Processor}(collect(entry.compat)), accel)
        @atomic :release entry.ordered = ordered
    end
    return ordered
end

include("fastpath.jl")

# N.B. `mutable` (with no field ever assigned) so the 23-field struct has a
# stable heap identity and is passed by pointer; as an immutable struct it was
# stored inline in closures and re-boxed (~200B) on every dynamic call.
mutable struct ComputeState
    uid::UInt64
    initial_ready::Vector{Thunk}
    ctx::Context
    sch_options::SchedulerOptions
    running_count::Threads.Atomic{Int}
    thunk_dict::LockedObject{Dict{Int, WeakThunk}}
    node_order::Any
    equiv_chunks::LockedObject{WeakKeyDict{DRef,WeakRef}}
    worker_time_pressure::LockedObject{Dict{Int,Dict{Processor,Threads.Atomic{UInt64}}}}
    worker_storage_pressure::LockedObject{Dict{Int,Dict{Union{StorageResource,Nothing},UInt64}}}
    worker_storage_capacity::LockedObject{Dict{Int,Dict{Union{StorageResource,Nothing},UInt64}}}
    worker_loadavg::LockedObject{Dict{Int,NTuple{3,Float64}}}
    worker_chans::Dict{Int, Tuple{RemoteChannel,RemoteChannel}}
    running_pressure_refs::LockedObject{Dict{Int,Tuple{Threads.Atomic{UInt64},UInt64}}}
    halt::Base.Event
    # Set when the scheduler is being halted as a result of a cancellation
    # (`cancel!(...; halt_sch=true)`), so that teardown resolves any still-pending
    # futures with an `InterruptException` (reflecting the cancellation) rather
    # than the generic `SchedulingException` used for other scheduler exits.
    halt_cancelled::Threads.Atomic{Bool}
    lock::ReentrantLock
    thunks_to_delete::Set{Thunk}
    chan::RemoteChannel{Channel{AnyTaskResult}}
    # Strong references to eager-submitted thunks, held from submission until the
    # thunk reaches a terminal state and is removed via `task_delete!`. The
    # `thunk_dict` holds only *weak* refs (to allow fire-and-forget GC of results
    # once consumed), and an unfinished eager thunk's only other strong ref is the
    # MemPool datastore entry behind its result `DRef` — which is dropped the
    # instant the user releases the `DTask`. Without this set, dropping a `DTask`
    # before its thunk runs (e.g. intermediate layers in a wide DAG) lets GC
    # collect a thunk that still has pending dependents, whose `pending_deps`
    # then never decrements -> scheduler deadlock. Mutated only under `lock`.
    strong_thunks::Set{Thunk}
end

const UID_COUNTER = Threads.Atomic{UInt64}(1)

"""
    SCHEDULER_STATES

Process-local registry mapping a scheduler `uid` to its `ComputeState`. Used by
the in-process completion fast-path (`DoTaskSpec`) to reach the owning
`ComputeState` and run `handle_result!` locally instead of round-tripping the
result through `state.chan`. Only ever populated on the process that runs the
scheduler (which is the same process as any in-process worker thread), so a
lookup succeeds exactly when the local fast-path is applicable.
"""
const SCHEDULER_STATES = LockedObject(Dict{UInt64,ComputeState}())

function register_scheduler_state!(state::ComputeState)
    lock(SCHEDULER_STATES) do d
        d[state.uid] = state
    end
end
function deregister_scheduler_state!(state::ComputeState)
    lock(SCHEDULER_STATES) do d
        delete!(d, state.uid)
    end
end
function lookup_scheduler_state(uid::UInt64)
    lock(SCHEDULER_STATES) do d
        get(d, uid, nothing)
    end
end

function start_state(deps::Dict, node_order, chan, ctx::Context, sch_options::SchedulerOptions)
    state = ComputeState(Threads.atomic_add!(UID_COUNTER, UInt64(1)),
                         Vector{Thunk}(undef, 0),
                         ctx,
                         sch_options,
                         Threads.Atomic{Int}(0),
                         LockedObject(Dict{Int, WeakThunk}()),
                         node_order,
                         LockedObject(WeakKeyDict{DRef,WeakRef}()),
                         LockedObject(Dict{Int,Dict{Processor,Threads.Atomic{UInt64}}}()),
                         LockedObject(Dict{Int,Dict{Union{StorageResource,Nothing},UInt64}}()),
                         LockedObject(Dict{Int,Dict{Union{StorageResource,Nothing},UInt64}}()),
                         LockedObject(Dict{Int,NTuple{3,Float64}}()),
                         Dict{Int, Tuple{RemoteChannel,RemoteChannel}}(),
                         LockedObject(Dict{Int,Tuple{Threads.Atomic{UInt64},UInt64}}()),
                         Base.Event(),
                         Threads.Atomic{Bool}(false),
                         ReentrantLock(),
                         Set{Thunk}(),
                         chan,
                         Set{Thunk}())

    # Initialize per-thunk dataflow counters and dependents lists.
    # Process in node_order so upstreams are seen before downstreams (allowing
    # deps_push! to always succeed since nothing has run yet).
    for k in sort(collect(keys(deps)), by=node_order)
        istask(k) || continue
        # Submission-guard: start pending_deps at 1 so no upstream can drive it
        # to zero while we are still wiring edges.
        @atomic k.pending_deps = 1
        if k.options !== nothing && k.options.syncdeps !== nothing
            for upstream in Dagger.syncdeps_iterator(k)
                @atomic k.pending_deps += 1
                deps_push!(upstream, k)   # always true at init (nothing finished yet)
            end
        end
        # Release the guard; if no upstreams remain, k is immediately ready.
        n = @atomic k.pending_deps -= 1   # n = new value after decrement
        if n == 0
            # Workers aren't online yet; buffer in initial_ready for scheduler_init.
            # Count it as running now (this runs single-threaded, before
            # scheduler_run's loop starts reading `running_count`, so there's
            # no race here) so `fire_tasks!` doesn't need to increment it later.
            Threads.atomic_add!(state.running_count, 1)
            push!(state.initial_ready, k)
        end
        @atomic k.valid = true
    end
    state
end

# Eager scheduling
include("eager.jl")

const WORKER_MONITOR_LOCK = Threads.ReentrantLock()
const WORKER_MONITOR_TASKS = Dict{Int,Task}()
const WORKER_MONITOR_CHANS = Dict{Int,Dict{UInt64,RemoteChannel}}()
function init_proc(state, p, log_sink)
    ctx = Context(Int[]; log_sink)
    pid = Dagger.root_worker_id(p)
    @maybelog ctx timespan_start(ctx, :init_proc, (;uid=state.uid, worker=pid), nothing)
    # Initialize pressure and capacity.
    # N.B. Key by `root_worker_id(p)` (== `pid`) rather than `p.pid`; MPI
    # processors carry no `pid` field but report a root worker id.
    gproc = OSProc(pid)
    lock(state.worker_time_pressure) do wtp
        wtp[pid] = Dict{Processor,Threads.Atomic{UInt64}}()
    end
    lock(state.worker_storage_pressure) do wsp
        wsp[pid] = Dict{Union{StorageResource,Nothing},UInt64}()
    end
    lock(state.worker_storage_capacity) do wsc
        wsc[pid] = Dict{Union{StorageResource,Nothing},UInt64}()
    end
    lock(state.worker_loadavg) do wla
        wla[pid] = (0.0, 0.0, 0.0)
    end
    if pid != 1
        lock(WORKER_MONITOR_LOCK) do
            wid = pid
            if !haskey(WORKER_MONITOR_TASKS, wid)
                t = Threads.@spawn begin
                    try
                        # Wait until this connection is terminated
                        remotecall_fetch(sleep, wid, typemax(UInt64))
                    catch err
                        # TODO: Report other kinds of errors? IOError, etc.
                        #if !(err isa ProcessExitedException)
                        #end
                    finally
                        lock(WORKER_MONITOR_LOCK) do
                            d = WORKER_MONITOR_CHANS[wid]
                            for uid in keys(d)
                                try
                                    put!(d[uid], TaskResult(wid, OSProc(wid), 0, ProcessExitedException(wid), nothing))
                                catch
                                end
                            end
                            empty!(d)
                            delete!(WORKER_MONITOR_CHANS, wid)
                            delete!(WORKER_MONITOR_TASKS, wid)
                        end
                    end
                end
                errormonitor_tracked("worker monitor $wid", t)
                WORKER_MONITOR_TASKS[wid] = t
                WORKER_MONITOR_CHANS[wid] = Dict{UInt64,RemoteChannel}()
            end
            WORKER_MONITOR_CHANS[wid][state.uid] = state.chan
        end
    end

    # Setup worker-to-scheduler channels
    inp_chan = RemoteChannel(pid)
    out_chan = RemoteChannel(pid)
    lock(state.lock) do
        state.worker_chans[pid] = (inp_chan, out_chan)
    end

    # Setup dynamic listener
    dynamic_listener!(ctx, state, pid)

    @maybelog ctx timespan_finish(ctx, :init_proc, (;uid=state.uid, worker=pid), nothing)
end
function _cleanup_proc(uid, log_sink)
    empty!(CHUNK_CACHE) # FIXME: Should be keyed on uid!
    states = proc_states(uid)
    for (proc, state) in (@atomic states.snap)
        istate = state.state
        istate.done[] = true
        notify(istate.reschedule)
    end
    MemPool.lock(states.lock) do
        empty!(states.dict)
        @atomic states.snap = Dict{Processor,ProcessorState}()
        Threads.atomic_add!(states.version, 1)
        states.retired[] = true
    end
end
function cleanup_proc(state, p, log_sink)
    ctx = Context(Int[]; log_sink)
    wid = root_worker_id(p)
    @maybelog ctx timespan_start(ctx, :cleanup_proc, (;uid=state.uid, worker=wid), nothing)
    lock(WORKER_MONITOR_LOCK) do
        if haskey(WORKER_MONITOR_CHANS, wid)
            delete!(WORKER_MONITOR_CHANS[wid], state.uid)
        end
    end

    # If the worker process is still alive, clean it up
    if wid in workers()
        try
            remotecall_wait(_cleanup_proc, wid, state.uid, log_sink)
        catch ex
            # We allow ProcessExitedException's, which means that the worker
            # shutdown halfway through cleanup.
            if !(ex isa ProcessExitedException)
                rethrow()
            end
        end
    end

    @maybelog ctx timespan_finish(ctx, :cleanup_proc, (;uid=state.uid, worker=wid), nothing)
end

"Process-local condition variable (and lock) indicating task completion."
const TASK_SYNC = Threads.Condition()

"Process-local set of running task IDs."
const TASKS_RUNNING = Set{Int}()

"Process-local dictionary tracking per-processor total time utilization."
const PROCESSOR_TIME_UTILIZATION = Dict{UInt64,Dict{Processor,Ref{UInt64}}}()

# TODO: "Process-local count of actively-executing Dagger tasks per processor type."

"""
    MaxUtilization

Indicates a thunk that uses all processors of a given type.
"""
struct MaxUtilization end

function compute_dag(ctx::Context, d::Thunk, options=SchedulerOptions())
    if options.restore !== nothing
        try
            result = options.restore()
            if result isa Chunk
                return result
            elseif result !== nothing
                throw(ArgumentError("Invalid restore return type: $(typeof(result))"))
            end
        catch err
            report_catch_error(err, "Scheduler restore failed")
        end
    end

    chan = RemoteChannel(()->Channel{AnyTaskResult}(typemax(Int)))
    deps = dependents(d)
    ord = order(d, noffspring(deps))

    node_order = x -> -get(ord, x, 0)
    state = start_state(deps, node_order, chan, ctx, options)

    master = Dagger.default_processor()

    # Register so in-process completions can find this state
    register_scheduler_state!(state)

    @maybelog ctx timespan_start(ctx, :scheduler_init, (;uid=state.uid), master)
    try
        scheduler_init(ctx, state, d, options, deps)
    finally
        @maybelog ctx timespan_finish(ctx, :scheduler_init, (;uid=state.uid), master)
    end

    value, errored = try
        scheduler_run(ctx, state, d, options)
    finally
        # Always try to tear down the scheduler
        @maybelog ctx timespan_start(ctx, :scheduler_exit, (;uid=state.uid), master)
        try
            scheduler_exit(ctx, state, options)
        catch err
            @error "Error when tearing down scheduler" exception=(err,catch_backtrace())
        finally
            deregister_scheduler_state!(state)
            @maybelog ctx timespan_finish(ctx, :scheduler_exit, (;uid=state.uid), master)
        end
    end

    if errored
        throw(value)
    end
    return value
end

function scheduler_init(ctx, state::ComputeState, d::Thunk, options::SchedulerOptions, deps)
    # setup thunk_dict mappings
    lock(state.thunk_dict) do d
        for node in filter(istask, keys(deps))
            d[node.id] = WeakThunk(node)
            for dep in deps[node]
                d[dep.id] = WeakThunk(dep)
            end
        end
    end

    # Initialize workers
    procs = procs_to_use(ctx, options)
    @sync for p in procs
        Threads.@spawn begin
            try
                init_proc(state, p, ctx.log_sink)
            catch err
                @error "Error initializing worker $p" exception=(err,catch_backtrace())
                remove_dead_proc!(ctx, state, p, options)
            end
        end
    end

    # All workers are online; now schedule the bootstrap-ready thunks.
    # These were buffered in state.initial_ready during start_state's edge-wiring
    # because workers weren't initialized yet at that point.
    for thunk in state.initial_ready
        schedule_one!(state, thunk, procs)
    end
    empty!(state.initial_ready)

    # Halt scheduler on Julia exit
    atexit() do
        notify(state.halt)
    end

    # Listen for new workers
    Threads.@spawn begin
        try
            monitor_procs_changed!(ctx, state, options)
        catch err
            @error "Error assigning workers" exception=(err,catch_backtrace())
        end
    end
end

function update_cost_model!(state, pid, proc, sig, metadata)
    lock(state.signature_time_cost) do stc
        stc[sig] = (metadata.threadtime + get(stc, sig, 0)) ÷ 2
    end
    lock(state.signature_alloc_cost) do sac
        sac[sig] = (metadata.gc_allocd + get(sac, sig, 0)) ÷ 2
    end
    if metadata.transfer_rate !== nothing
        lock(state.worker_transfer_rate) do wtr
            old_rate = get(get(wtr, pid, Dict{Processor,UInt64}()), proc, UInt64(0))
            proc_map = get!(wtr, pid) do; Dict{Processor,UInt64}(); end
            proc_map[proc] = old_rate == 0 ? metadata.transfer_rate :
                                             (old_rate + metadata.transfer_rate) ÷ 2
        end
    end
    return
end


# The `state.lock` critical section of `handle_result!`. Returns `nothing` when
# the result was dropped (untracked task, lost single-finisher CAS), else the
# task's signature (`missing` without metadata) for the cost-model update.
# A function, not a `do` block, so nothing is captured and boxed.
function finish_result_locked!(ctx, state::ComputeState, thunk_id, res, metadata, ready::Vector{Thunk}, pid, proc)
    lock(state.lock)
    try
        thunk_failed = false
        if res isa Exception
            # A non-fault task error. In allow-errors mode we propagate it to the
            # task's dependents/futures; otherwise we abort the (batch) scheduler.
            # Note: the local fast-path never routes exceptions here (it forwards
            # them over the channel), so this throw always unwinds on the master's
            # scheduler_run task, preserving batch-mode error semantics.
            if something(state.sch_options.allow_errors, false)
                thunk_failed = true
            else
                throw(res)
            end
        end
        node = lock(state.thunk_dict) do d
            haskey(d, thunk_id) ? unwrap_weak(d[thunk_id]) : nothing
        end
        if node === nothing
            # A result arrived for a task that is no longer tracked.
            # Two known-safe reasons:
            #   1. Cancellation posted a duplicate result after finish_task! ran.
            #   2. The user dropped their DTask reference (fire-and-forget), the
            #      Thunk was GC'd, and the result arrived just after.
            # Ignore it rather than crashing the scheduler.
            @dagdebug thunk_id :take "Ignoring result for untracked or GC'd task"
            return nothing
        end
        # The signature is memoized on the node, which is recycled by
        # `finish_task!` below: read it now, fold it into the cost model after
        # unlocking.
        sig = metadata !== nothing ? signature(state, node) : missing
        if metadata !== nothing && metadata.metrics !== nothing
            apply_task_metrics!(MT.global_metrics_cache(), thunk_id,
                                metadata.metrics::Dagger.TaskMetrics,
                                sig, proc, pid)
        end
        won = store_result!(state, node, res; error=thunk_failed)
        if !won
            # The single-finisher CAS lost: another path (cancellation,
            # fault recovery) already stored a result. Discard this one.
            @dagdebug thunk_id :take "Ignoring duplicate result for already-finished task"
            return nothing
        end
        if node.options !== nothing && node.options.checkpoint !== nothing
            try
                @invokelatest node.options.checkpoint(node, res)
            catch err
                report_catch_error(err, "Thunk checkpoint failed")
            end
        end

        @logstart ctx LogFinish LogFinishId(state.uid, thunk_id) (;thunk_id, result=res)
        finish_task!(ctx, state, node, thunk_failed, ready)
        @logfinish ctx LogFinish LogFinishId(state.uid, thunk_id) (;thunk_id, result=res)
        return sig
    finally
        unlock(state.lock)
    end
end

"""
    handle_result!(ctx, state, pid, proc, thunk_id, res, metadata)

Handle one completed task end-to-end: release its reserved pressure, fold its
cost-model metadata back in, store its result (single-finisher CAS), run its
checkpoint, finish it (`finish_task!`), and schedule any newly-ready dependents
**outside** `state.lock` (via `schedule_ready!`).

This is the runner-callable finish entry point. It is invoked both:
- from `scheduler_run` for results that travel over `state.chan` (cross-worker
  results, cancellation signals), and
- directly on the producing worker thread for in-process results (the local
  fast-path in `DoTaskSpec`), so N worker threads can finish N tasks
  concurrently.

The only serialized region is the brief `state.lock` critical section; the
dependent placement runs lock-free and in parallel. `ProcessExitedException`
(worker death) is *not* handled here — it arrives only over the channel and is
handled by `scheduler_run`.
"""
function handle_result!(ctx, state::ComputeState, pid, proc, thunk_id, res, metadata)
    ready = Thunk[]
    # Work that touches only its own locked maps (not task state) runs before
    # `state.lock` is taken, so it neither lengthens the critical section nor
    # waits behind other finishers.
    #
    # Release the reserved pressure via the captured counter ref
    # (capture-the-ref invariant: same Atomic object as was atomic_add!'d
    # at schedule time, stable even if the worker was removed between
    # reserve and release). `pop!` makes a double release (cancellation
    # also releases) harmless.
    entry = lock(state.running_pressure_refs) do rpr
        pop!(rpr, thunk_id, nothing)
    end
    if entry !== nothing
        counter_ref, est = entry
        Threads.atomic_sub!(counter_ref, est)
    end
    if res isa Chunk && res.handle isa DRef
        lock(state.equiv_chunks) do ec
            existing = get(ec, res.handle, nothing)
            if existing === nothing || existing.value === nothing
                # N.B. The value is a WeakRef: a strong Chunk value would
                # root its own key (chunk.handle === key), making the
                # WeakKeyDict entry — and the result data behind the DRef —
                # immortal
                ec[res.handle] = WeakRef(res)
            end
        end
    end
    sig = finish_result_locked!(ctx, state, thunk_id, res, metadata, ready, pid, proc)
    sig === nothing && return
    # Cost-model feedback, before the dependents are placed (they may share
    # the signature). Own locks only.
    sig === missing || update_cost_model!(state, pid, proc, sig, metadata)

    # Schedule newly-ready dependents with NO state.lock held — concurrent
    # finishers place their freed dependents in parallel.
    schedule_ready!(state, ready)

    # Termination wake (B.5): in batch `compute_dag` mode the master's
    # scheduler_run blocks on `take!(state.chan)`. When the final task finishes
    # in-process (local fast-path) and drives `running_count` to 0, no further
    # channel traffic would arrive, so nudge the master to re-check its loop
    # condition and exit. (In eager mode the long-lived eager root thunk keeps
    # running_count >= 1, so this never fires spuriously.) `schedule_ready!`
    # above has already run synchronously (inline for the common case; see
    # `INLINE_SCHEDULE_FANOUT_THRESHOLD`), and any dependent it discovered was
    # already credited to `running_count` before this thunk's own decrement
    # in `finish_task!`, so a read of 0 here is never a false negative.
    if state.running_count[] == 0
        try
            put!(state.chan, RescheduleSignal())
        catch
            # Channel may already be closed during teardown; ignore.
        end
    end
    return
end

function scheduler_run(ctx, state::ComputeState, d::Thunk, options::SchedulerOptions)
    @dagdebug nothing :global "Initializing scheduler" uid=state.uid

    safepoint(state)

    # Loop while any thunks are still running. Scheduling now happens
    # inline from the completion handler (finish_task! → schedule_dependents! →
    # schedule_one!), so there is no central schedule! call here. The bootstrap-
    # ready set is drained in scheduler_init before this loop starts.
    while state.running_count[] > 0
        check_workers_available(ctx, options)

        @logstart ctx LogTake LogTakeId(state.uid) nothing
        @dagdebug nothing :take "Waiting for results"
        tresult = take!(state.chan) # get result of completed thunk
        @logfinish ctx LogTake LogTakeId(state.uid) nothing
        if tresult isa RescheduleSignal
            continue
        end

        tresult::TaskResult
        pid = tresult.pid
        proc = tresult.proc
        thunk_id = tresult.thunk_id
        res = tresult.result

        @dagdebug thunk_id :take "Got finished task"
        safepoint(state)

        # Fault path: a worker death (ProcessExitedException) is reported only
        # over the channel — local, in-process completions never produce it — so
        # it is handled here on the master, not in handle_result!.
        if res isa Exception && unwrap_nested_exception(res) isa ProcessExitedException
            gproc = OSProc(pid)
            fault_ready = Thunk[]
            lock(state.lock) do
                @warn "Worker $(pid) died, rescheduling work"

                # Remove dead worker from procs list
                @maybelog ctx timespan_start(ctx, :remove_procs, (;uid=state.uid, worker=pid), nothing)
                remove_dead_proc!(ctx, state, gproc, options)
                @maybelog ctx timespan_finish(ctx, :remove_procs, (;uid=state.uid, worker=pid), nothing)

                @maybelog ctx timespan_start(ctx, :handle_fault, (;uid=state.uid, worker=pid), nothing)
                handle_fault(ctx, state, gproc, fault_ready)
                @maybelog ctx timespan_finish(ctx, :handle_fault, (;uid=state.uid, worker=pid), nothing)
            end
            # Reschedule the dead worker's orphaned thunks outside state.lock.
            schedule_ready!(state, fault_ready)
            tresult = nothing
            res = nothing
            safepoint(state)
            continue
        end

        # Normal completion (or a non-fault task error). Handle it end-to-end,
        # including scheduling newly-ready dependents outside state.lock.
        handle_result!(ctx, state, pid, proc, thunk_id, res, tresult.metadata)

        # Allow data to be GC'd
        tresult = nothing
        res = nothing

        safepoint(state)
    end

    # Final value is ready
    value = load_result(state, d)
    errored = (@atomic d.errored)
    if !errored
        if options.checkpoint !== nothing
            try
                options.checkpoint(value)
            catch err
                report_catch_error(err, "Scheduler checkpoint failed")
            end
        end
    end
    return value, errored
end
function scheduler_exit(ctx, state::ComputeState, options::SchedulerOptions)
    @dagdebug nothing :global "Tearing down scheduler" uid=state.uid

    @sync for p in procs_to_use(ctx, options)
        Threads.@spawn cleanup_proc(state, p, ctx.log_sink)
    end

    lock(state.lock) do
        close(state.chan)
        notify(state.halt)

        # Notify any waiting tasks. If the scheduler is halting because of a
        # cancellation, surface that as an `InterruptException` (the result a
        # caller expects from a cancelled task) rather than a generic
        # `SchedulingException`.
        teardown_ex = state.halt_cancelled[] ? InterruptException() :
                                               SchedulingException("Scheduler exited")
        lock(state.thunk_dict) do d
            for (_, wt) in d
                t = unwrap_weak(wt)
                t === nothing && continue
                # Seal this thunk's futures list (no-op if already sealed by finish_task!).
                # Any futures remaining in the captured list were never fulfilled normally.
                head = futures_seal!(t)
                head === nothing && continue
                node = head
                while node !== nothing
                    put!(node.future, teardown_ex; error=true)
                    node = @atomic node.next
                end
            end
        end
    end

    # Let the context procs handler clean itself up
    lock(ctx.proc_notify) do
        notify(ctx.proc_notify)
    end

    @dagdebug nothing :global "Tore down scheduler" uid=state.uid
end

function procs_to_use(ctx::Context, options::SchedulerOptions)
    return if options.single !== nothing
        @assert options.single in vcat(1, workers()) "Sch option `single` must specify an active worker ID."
        OSProc[OSProc(options.single)]
    else
        procs(ctx)
    end
end

check_workers_available(ctx, options) = @assert !isempty(procs_to_use(ctx, options)) "No remaining workers available."

struct SchedulingException <: Exception
    reason::String
end
function Base.show(io::IO, se::SchedulingException)
    print(io, "SchedulingException ($(se.reason))")
end

const CHUNK_CACHE = Dict{Chunk,Dict{Processor,Any}}()

struct ScheduleTaskLocation
    gproc::Processor
    proc::Processor
end
struct ScheduleTaskSpec
    task::Thunk
    scope::Dagger.AbstractScope
    est_time_util::UInt64
    est_alloc_util::UInt64
    est_occupancy::UInt32
end
"""
    INLINE_SCHEDULE_FANOUT_THRESHOLD

Maximum number of newly-ready dependents to schedule inline (on the calling
thread) in `schedule_ready!`. When more than this many dependents become ready
at once, additional ones are dispatched via `Threads.@spawn` so that a single
wide fan-out does not serialize all of its placements on one thread.
"""
const INLINE_SCHEDULE_FANOUT_THRESHOLD = 8

"""
    schedule_ready!(state, ready[, procs])

Drain a buffer of newly-ready thunks (collected under `state.lock` by
`schedule_dependents!` / `reschedule_syncdeps!`) by placing each onto a
processor via `schedule_one!`. **The caller must NOT hold `state.lock`** —
placement (cost estimation, optimistic pressure
reservation, queue insertion) runs lock-free and concurrently across threads.

The first `INLINE_SCHEDULE_FANOUT_THRESHOLD` thunks are scheduled inline on the
calling thread; any beyond that are dispatched via `Threads.@spawn` so a single
wide fan-out doesn't serialize all placements on one thread. `ready` is emptied
on return.
"""
function schedule_ready!(state, ready::Vector{Thunk}, procs=nothing)
    n = length(ready)
    n == 0 && return
    # Computed lazily (copies ctx.procs) so empty completions stay free
    procs = @something(procs, procs_to_use(state.ctx, state.sch_options))
    @inbounds for i in 1:n
        t = ready[i]
        if i <= INLINE_SCHEDULE_FANOUT_THRESHOLD
            schedule_one_guarded!(state, t, procs)
        else
            tt = t
            Threads.@spawn schedule_one_guarded!(state, tt, procs)
        end
    end
    empty!(ready)
    return
end

"""
    schedule_one_guarded!(state, task, procs)

Run `schedule_one!`, converting an escaping error into a *failure of `task`*.

Placement runs on whatever thread completed an upstream: usually a pooled
completion task, whose error handler only logs (`reusable_task_loop`), or — past
the fan-out threshold above — a detached `Threads.@spawn` whose exception nobody
ever fetches. `task` has already been credited to `running_count` by the time it
reaches here, so an error that escapes loses the thunk *silently*: it is never
fired, never finished, its credit is never released, and every `fetch` on it —
plus `compute_dag`'s termination check, which waits for `running_count` to reach
zero — blocks forever. A scheduler bug should surface as a failed task, not as a
hung session.

Only a thunk that was never dispatched is failed here. If `schedule_one!` threw
after `fire_tasks!` handed the task off, the task is already running and will
finish (or fail) through the usual path, which owns both its result and its
`running_count` credit — releasing it again here would corrupt the counter.
"""
function schedule_one_guarded!(state, task::Thunk, procs)
    try
        schedule_one!(state, task, procs)
    catch err
        bt = catch_backtrace()
        @lock state.lock begin
            if (@atomic task.running) || (@atomic task.finished)
                @error "Scheduling failed after task was dispatched" thunk_id=task.id exception=(err, bt)
            else
                # `CapturedException` keeps the backtrace attached, so the
                # `DTaskFailedException` a `fetch`er sees shows where the
                # scheduling actually broke.
                set_failed!(state, task; ex=CapturedException(err, bt))
                # Release the `running_count` credit `task` received when it
                # entered `ready_out` (see the `set_failed!` call sites in
                # `schedule_one!` for why this is necessary).
                Threads.atomic_sub!(state.running_count, 1)
            end
        end
    end
    return
end

# Build the failure diagnostic from metadata. Rendering a callable or a scope can
# execute user code before set_failed! has signaled the waiting task.
function scheduling_name(name::Symbol)
    limit = 96
    # A symbol's null-terminated spelling can be arbitrarily long. Copy only the
    # prefix and retain complete UTF-8 characters.
    GC.@preserve name begin
        ptr = Base.unsafe_convert(Ptr{UInt8}, name)
        for i in 1:limit
            iszero(unsafe_load(ptr, i)) && return unsafe_string(ptr, i - 1)
        end
        n = limit
        iszero(unsafe_load(ptr, n + 1)) && return unsafe_string(ptr, n)
        while n > 0 && (unsafe_load(ptr, n + 1) & 0xc0) == 0x80
            n -= 1
        end
        return unsafe_string(ptr, n) * "…"
    end
end

function scheduling_function_name(@nospecialize(f))
    T = f isa Chunk ? getfield(f, :chunktype) : typeof(f)
    return T isa DataType ? scheduling_name(nameof(T)) : "callable"
end

function scheduling_scope_name(@nospecialize(scope))
    name = scheduling_name(nameof(typeof(scope)))
    if scope isa Dagger.ExactScope
        proc = scope.processor
        if proc isa Dagger.ThreadProc
            return "$name(worker=$(proc.owner), thread=$(proc.tid))"
        end
        return "$name(worker=$(scope.parent.wid), processor=$(scheduling_name(nameof(typeof(proc)))))"
    elseif scope isa Dagger.ProcessScope
        return "$name(worker=$(scope.wid))"
    elseif scope isa Dagger.UnionScope
        return "$name($(length(scope.scopes)) members)"
    end
    return name
end

"""
    schedule_one!(state, task[, procs])

Schedule a single `task` onto the best available processor. This is the
per-thunk equivalent of the former central `schedule!` loop: it computes
scope, estimates costs, performs an optimistic pressure reservation
(`atomic_add!` + recheck), and calls `fire_tasks!` to push the `TaskSpec`
into the chosen processor's queue.

Called from `schedule_ready!` (which drains the ready buffers collected by
`schedule_dependents!` / `reschedule_syncdeps!`) and from `scheduler_init` for
the bootstrap-ready set. It acquires `state.lock` internally for its brief
Phase 1 / Phase 3 critical sections; **callers must not already hold
`state.lock`**, so that Phase 2 runs genuinely lock-free and
concurrently across threads.
"""
@reuse_scope function schedule_one!(state, task, procs=procs_to_use(state.ctx, state.sch_options))
    # Phase 1 — brief state.lock hold: resolve inputs and bail early if already done.
    # The expensive work (cost estimation, processor selection, pressure reservation)
    # is deferred to Phase 2 so that concurrent submissions don't serialize through it.
    # N.B. Phase 1 results are returned from the locked block rather than
    # assigned to captured outer locals, which would Core.Box them.
    ctx = state.ctx

    p1_resolved, procs_filt = lock(state.lock) do
        safepoint(state)

        # Remove processors that aren't yet initialized
        procs_filt = filter(p -> haskey(state.worker_chans, Dagger.root_worker_id(p)), procs)
        if isempty(procs_filt)
            return (true, procs_filt)
        end
        @dagdebug task :schedule "Scheduling task"
        @logstart ctx LogSchedule LogScheduleId(state.uid, task.id) (;thunk_id=task.id)

        if has_result(state, task)
            if (@atomic task.errored)
                # An error was eagerly propagated to this task
                @dagdebug task :schedule "Task received upstream error, finishing"
                set_failed!(state, task)
            else
                # This shouldn't have happened
                @dagdebug task :schedule "Scheduling inconsistency: Task being scheduled is already cached!"
                iob = IOBuffer()
                println(iob, "Scheduling inconsistency: Task being scheduled is already cached!")
                println(iob, "  Task: $(task.id)")
                println(iob, "  Cache Entry: $(typeof(something(task.cache_ref)))")
                ex = SchedulingException(String(take!(iob)))
                store_result!(state, task, ex; error=true)
            end
            # `task` was already credited to `running_count` when it was placed
            # into a `ready_out` buffer, but it neither reaches `fire_tasks!`
            # nor `finish_task!` on this path — release that credit now so the
            # counter doesn't leak (which would otherwise hang the scheduler).
            Threads.atomic_sub!(state.running_count, 1)
            @logfinish ctx LogSchedule LogScheduleId(state.uid, task.id) (;thunk_id=task.id)
            return (true, procs_filt)
        end

        # Resolve Thunk-typed inputs to their cached Chunk results.
        # After this call all values in task.inputs are Chunks or plain values.
        collect_task_inputs!(state, task)
        return (false, procs_filt)
    end

    p1_resolved && return

    # Phase 2 — NO state.lock held: expensive scheduling work.
    # collect_task_inputs! above ensures all task inputs are resolved, so:
    # - signature() is safe (throws if any input is still a Thunk)
    # - scope calculation only needs task.inputs (now Chunks/values), not state.cache
    # - estimate_task_costs! / has_capacity acquire their own fine-grained locks

    # Calculate signature
    sig = signature(state, task)

    # Merge scheduler options and populate defaults
    options = task.options
    Dagger.options_merge!(options, state.sch_options)
    Dagger.populate_defaults!(options, sig)
    accel = something(options.acceleration, current_acceleration())

    # `accel` drives uniform (e.g. MPI) scheduling: it filters compatible
    # processors, imposes a deterministic processor order, and (under uniform
    # execution) makes selection ignore rank-local capacity/occupancy so every
    # rank picks the same processor for this task.
    # Lightweight placement for a task that certainly runs on a thread of this process
    # (fastpath.jl); anything it does not handle takes the general path below.
    scheduled = false
    no_proc_diag = ""   # filled only when no processor could be chosen, to say why in the exception
    local best_loc, best_spec
    fast_cand = local_fast_candidates(task, options, procs_filt, accel)
    if fast_cand !== nothing
        placed = local_fast_place!(state, task, options, sig, fast_cand[1], fast_cand[2])
        if placed !== nothing
            best_loc, best_spec = placed
            scheduled = true
        end
    end

    if !scheduled
        # Calculate scope.  Errors are stored in `scope_ex` and applied in Phase 3.
        local scope
        local scope_ex = nothing
        if options.exec_scope !== nothing
            # Bypass scope calculation if it's been done for us already
            scope = options.exec_scope
        else
            scope = constrain(Dagger.localize_scope(accel, @something(options.compute_scope, options.scope, DefaultScope())),
                              Dagger.localize_scope(accel, @something(options.result_scope, AnyScope())))
            if scope isa InvalidScope
                scope_ex = SchedulingException("compute_scope and result_scope are not compatible: $(scope.x), $(scope.y)")
            else
                for arg in task.inputs
                    scope_ex === nothing || break
                    value = unwrap_weak_checked(Dagger.value(arg))
                    # After collect_task_inputs!, Thunk inputs are resolved to Chunks.
                    @assert !istask(value)
                    chunk = if value isa Chunk
                        value
                    else
                        nothing
                    end
                    chunk isa Chunk || continue
                    scope = constrain(scope, chunk.scope)
                    if scope isa InvalidScope
                        scope_ex = SchedulingException("Current scope and argument Chunk scope are not compatible: $(scope.x), $(scope.y)")
                    end
                end
            end
        end

        if scope_ex === nothing
            preplaced = Dagger.preplaced_scope(accel, options)
            if preplaced !== nothing
                scope = constrain(scope, preplaced)
                scope isa InvalidScope && (scope_ex = SchedulingException("Preplaced processor is outside the task scope"))
            end
        end

        if scope_ex !== nothing
            # scope is invalid — fail the task under state.lock (set_failed! requires it)
            lock(state.lock) do
                set_failed!(state, task; ex=scope_ex)
                # Release the `running_count` credit `task` received when it
                # entered `ready_out` (see comment at the other `set_failed!`
                # call sites in this function for why this is necessary).
                Threads.atomic_sub!(state.running_count, 1)
                @logfinish ctx LogSchedule LogScheduleId(state.uid, task.id) (;thunk_id=task.id)
            end
            return
        end

        sorted_procs = @reusable_vector :schedule_one!_sorted_procs Processor OSProc() 32
        if uniform_execution(accel)
            # Measured costs are rank-local, so under uniform execution the
            # candidates are ordered by a deterministic, acceleration-dispatched key
            # instead and the cost estimate would be discarded unread. Start from
            # the cached canonical order of the candidate set and apply only the
            # per-task part (owner preference and rotation).
            ordered = compatible_processors_ordered(accel, scope, procs_filt)
            resize!(sorted_procs, length(ordered))
            copyto!(sorted_procs, ordered)
            Dagger.place_processors_uniform!(sorted_procs, accel, task, state)
        else
            input_procs = @reusable_vector :schedule_one!_input_procs Processor OSProc() 32
            compat = compatible_processors_cached(accel, scope, procs_filt)
            # N.B. `compat` is a `Set`: its elements are already unique
            append!(input_procs, compat)
            resize!(sorted_procs, length(input_procs))
            estimate_task_costs!(sorted_procs, nothing, state, input_procs, task; sig)
            empty!(input_procs)
        end

        # Select the best available processor and reserve time pressure optimistically.
        # These operations use their own fine-grained locks — no state.lock needed.
        for proc in sorted_procs
            gproc = get_parent(proc)
            can_use, scope = can_use_proc(state, task, gproc, proc, options, scope)
            if can_use
                has_cap, est_time_util, est_alloc_util, est_occupancy =
                    has_capacity(state, proc, root_worker_id(gproc), options.time_util, options.alloc_util, options.occupancy, sig)
                # Under uniform execution capacity is rank-local; every rank must
                # take the first usable processor in the deterministic order.
                if has_cap || scheduling_ignore_capacity(accel)
                    # Optimistic reservation: capture-the-ref, atomic_add!
                    counter_ref = lock(state.worker_time_pressure) do wtp
                        proc_map = get!(wtp, root_worker_id(gproc)) do
                            Dict{Processor,Threads.Atomic{UInt64}}()
                        end
                        get!(proc_map, proc) do
                            Threads.Atomic{UInt64}(UInt64(0))
                        end
                    end
                    reserve_pressure!(state, task.id, counter_ref, est_time_util)
                    @dagdebug task :schedule "Scheduling to $gproc -> $proc (pressure: $(counter_ref[]))"
                    # Uniform execution overlaps communicating tasks on a processor
                    # (rank-local shares); avoid serializing them into wait cycles.
                    est_occupancy = scheduling_task_occupancy(accel, est_occupancy)
                    best_loc = ScheduleTaskLocation(gproc, proc)
                    best_spec = ScheduleTaskSpec(task, scope, est_time_util, est_alloc_util, est_occupancy)
                    scheduled = true
                    break
                end
            end
        end
        if !scheduled
            no_proc_diag = string(" for task ", task.id, " (", scheduling_function_name(task.f), "): ", length(sorted_procs),
                                 " candidate processor(s) after scope ", scheduling_scope_name(scope),
                                 ", ", length(procs_filt), " processor(s) known to this scheduler")
        end
        empty!(sorted_procs)
    end


    # Phase 3 — brief state.lock hold: fire or fail the task.
    # `restore_ready` only becomes non-empty if a task completes synchronously
    # via its `restore` callback inside fire_tasks!; those dependents are
    # scheduled after the lock is released.
    restore_ready = Thunk[]
    # N.B. Explicit lock/try/finally rather than a `do`-closure: the closure
    # captured `scheduled`/`best_loc`/`best_spec` (all assigned in the loop
    # above), which forced a Core.Box for each per call.
    # Keep the thunk alive until its execution spec has copied all inputs and
    # options. Cancellation can finish and recycle a running thunk under this
    # same lock, so publishing `running` before releasing it is insufficient.
    lock(state.lock)
    try
        if scheduled
            fire_tasks!(ctx, best_loc, [best_spec], state, restore_ready)
        else
            ex = SchedulingException("No processors available, try widening scope" * no_proc_diag)
            set_failed!(state, task; ex)
            @dagdebug task :schedule "No processors available, skipping"
            # `task` was already credited to `running_count` when it entered
            # `ready_out`, but `set_failed!` here never routes it through
            # `finish_task!` — release that credit now to avoid leaking it.
            Threads.atomic_sub!(state.running_count, 1)
        end
        @logfinish ctx LogSchedule LogScheduleId(state.uid, task.id) (;thunk_id=task.id)
    finally
        unlock(state.lock)
    end
    schedule_ready!(state, restore_ready, procs)
end

"""
Monitors for workers being added/removed to/from `ctx`, sets up or tears down
per-worker state, and notifies the scheduler so that work can be reassigned.
"""
function monitor_procs_changed!(ctx, state, options)
    # Load current set of procs
    old_ps = procs_to_use(ctx, options)

    while !state.halt.set
        # Wait for the notification that procs have changed
        lock(ctx.proc_notify) do
            wait(ctx.proc_notify)
        end

        @maybelog ctx timespan_start(ctx, :assign_procs, (;uid=state.uid), nothing)

        # Load new set of procs
        new_ps = procs_to_use(ctx, options)

        # Initialize new procs
        diffps = setdiff(new_ps, old_ps)
        for p in diffps
            init_proc(state, p, ctx.log_sink)

            # Force reschedule
            put!(state.chan, RescheduleSignal())
        end

        # Cleanup removed procs
        diffps = setdiff(old_ps, new_ps)
        for p in diffps
            cleanup_proc(state, p, ctx.log_sink)
        end

        @maybelog ctx timespan_finish(ctx, :assign_procs, (;uid=state.uid), nothing)
        old_ps = new_ps
    end
end

function remove_dead_proc!(ctx, state, proc, options)
    pid = root_worker_id(proc)
    @assert options.single !== pid "Single worker failed, cannot continue."
    rmprocs!(ctx, [pid])
    # COW-style membership removal: lock each map and delete the worker's entry.
    # Any in-flight tasks that captured a counter ref from this worker will still
    # release via atomic_sub! on the (now-orphaned) Atomic object — harmless.
    # N.B. Key by `root_worker_id` (MPI processors have no `pid` field).
    lock(state.worker_time_pressure) do wtp; delete!(wtp, pid); end
    lock(state.worker_storage_pressure) do wsp; delete!(wsp, pid); end
    lock(state.worker_storage_capacity) do wsc; delete!(wsc, pid); end
    lock(state.worker_loadavg) do wla; delete!(wla, pid); end
    delete!(state.worker_chans, pid)
end

function finish_task!(ctx, state, node, thunk_failed, ready::Vector{Thunk})
    @dagdebug node :finish "Finishing with $(thunk_failed ? "error" : "result")"
    @atomic node.running = false
    node.running_on = nothing
    if thunk_failed
        # The result (error) was already stored by the scheduler loop via
        # store_result! before this function was called.  We cannot delegate to
        # set_failed! here because set_failed! guards against double-processing
        # with `has_result(state, thunk) && return`, which would be true at this
        # point and would skip fill_registered_futures!, leaving DTask futures
        # permanently unresolved.  Handle the three steps directly instead.
        fill_registered_futures!(state, node, true)
        node.sch_accessible = false
        # Dependents read this error with load_result, so propagate before
        # the result can be deleted
        schedule_dependents!(state, node, true, ready)
        delete_unused_task!(state, node)
    else
        # Success path: seal dependents (collecting newly-ready ones into
        # `ready` for the caller to schedule outside state.lock), fulfill
        # futures, mark no longer needed.
        schedule_dependents!(state, node, false, ready)
        fill_registered_futures!(state, node, false)
        node.sch_accessible = false
        # Both Treiber lists were sealed and drained just above, so the thunk
        # may be recycled if this deletes it
        delete_unused_task!(state, node; recycle=true)
    end
    # Decrement `running_count` for `node` *last*, only after
    # `schedule_dependents!` has already credited any newly-freed dependents
    # (see the comments there). Since increments for freed dependents always
    # happen first (while `node` itself is still counted), this final
    # decrement is the only operation that can bring the counter to its true
    # new value, and it does so in one atomic step — no lock-free reader can
    # ever observe an intermediate (spuriously low) count.
    Threads.atomic_sub!(state.running_count, 1)
    #evict_all_chunks!(ctx, to_evict)
end

function delete_unused_task!(state, thunk; recycle::Bool=false)
    if has_result(state, thunk) && !thunk.eager_accessible && !thunk.sch_accessible
        # Will not be accessed further, delete all cached data
        task_delete!(state, thunk; recycle)
        return true
    else
        return false
    end
end
# `recycle=true` returns the Thunk to the global pool. Only callers for whom
# the futures AND dependents Treiber lists are already sealed-and-drained may
# pass it (success-path finish_task! and unref_thunk!): a recycled thunk's
# re-SEALED dependents head would silently skip failure propagation.
function task_delete!(state, thunk; recycle::Bool=false)
    clear_result!(state, thunk)
    @atomic thunk.valid = false
    @atomic thunk.errored = false
    lock(state.thunk_dict) do d
        delete!(d, thunk.id)
    end
    # Release the scheduler's strong reference (see `ComputeState.strong_thunks`).
    delete!(state.strong_thunks, thunk)
    recycle && Dagger.recycle_thunk!(thunk)
    return
end

function evict_all_chunks!(ctx, options, to_evict)
    if !isempty(to_evict)
        @sync for w in map(p->root_worker_id(p), procs_to_use(ctx, options))
            Threads.@spawn remote_do(evict_chunks!, w, ctx.log_sink, to_evict)
        end
    end
end
function evict_chunks!(log_sink, chunks::Set{Chunk})
    # Need worker id or else Context might use Processors which user does not want us to use.
    # In particular workers which have not yet run using Dagger will cause the call below to throw an exception
    ctx = Context([myid()]; log_sink)
    for chunk in chunks
        lock(TASK_SYNC) do
            @maybelog ctx timespan_start(ctx, :evict, (;worker=myid()), (;data=chunk))
            haskey(CHUNK_CACHE, chunk) && delete!(CHUNK_CACHE, chunk)
            @maybelog ctx timespan_finish(ctx, :evict, (;worker=myid()), (;data=chunk))
        end
    end
    nothing
end

"""
A serializable description of a `Thunk` to be executed.

N.B. Mutable so that these can be pooled per-processor (see
`ProcessorInternalState.spec_pool`): one `TaskSpec` + its `data` vector + the
`Argument` cells within it are allocated per fired task, and all of them die
deterministically at the end of `DoTaskSpec()`. The reference-holding fields are
`Union{...,Nothing}` so that a pooled (at-rest) spec pins nothing; they are only
`nothing` while sitting in a pool, never while a spec is in flight, so use sites
type-assert to keep inference.
"""
mutable struct TaskSpec
    thunk_id::Int
    est_time_util::UInt64
    est_alloc_util::UInt64
    est_occupancy::UInt32
    scope::Union{Dagger.AbstractScope,Nothing}
    Tf::Type
    data::Vector{Argument}
    options::Union{Options,Nothing}
    ctx_vars::Union{NamedTuple,Nothing}
    sch_handle::Union{SchedulerHandle,Nothing}
    sch_uid::UInt64
    # Conservative opt-out from pooling for specs whose function may outlive
    # `DoTaskSpec` (currently: streaming functions)
    may_recycle::Bool
end
TaskSpec() = TaskSpec(0, UInt64(0), UInt64(0), UInt32(0),
                      nothing, Nothing, Argument[], nothing, nothing, nothing,
                      UInt64(0), true)
Base.hash(task::TaskSpec, h::UInt) = hash(task.thunk_id, hash(TaskSpec, h))

"Maximum number of `TaskSpec`s retained per processor for reuse."
const TASKSPEC_POOL_MAX = 32

"""
    reset_task_spec!(task::TaskSpec)

Drops every reference held by `task` (including the values in its `data`
`Argument` cells, which are themselves kept for reuse) so that a pooled spec
pins no user data or scheduler state.
"""
function reset_task_spec!(task::TaskSpec)
    data = task.data
    for idx in 1:length(data)
        if isassigned(data, idx)
            @inbounds data[idx].value = nothing
        end
    end
    task.thunk_id = 0
    task.est_time_util = UInt64(0)
    task.est_alloc_util = UInt64(0)
    task.est_occupancy = UInt32(0)
    task.scope = nothing
    task.Tf = Nothing
    task.options = nothing
    task.ctx_vars = nothing
    task.sch_handle = nothing
    task.sch_uid = UInt64(0)
    task.may_recycle = true
    return task
end

# The caller holds state.lock until every spec owns its inputs and options.
@reuse_scope function fire_tasks!(ctx, task_loc::ScheduleTaskLocation, task_specs::Vector{ScheduleTaskSpec}, state, ready::Vector{Thunk})
    gproc, proc = task_loc.gproc, task_loc.proc
    to_send = @reusable_vector :fire_tasks!_to_send Union{TaskSpec,Nothing} nothing 1024

    # Borrow recycled `TaskSpec`s from the destination processor's pool.
    # N.B. Only for local fires: remote fires serialize the spec, and we'd have
    # to keep the local copy alive/untouched for the duration of the send.
    # The pool lives under `istate.queue`'s lock, and the whole batch is
    # borrowed in a single acquisition (rather than one per task).
    pooled = @reusable_vector :fire_tasks!_spec_pool TaskSpec nothing 32
    fire_istate = nothing
    if root_worker_id(gproc) == myid()
        pstate = maybe_proc_state(state.uid, proc)
        # N.B. `nothing` when this is the first task fired at `proc` (the
        # `ProcessorState` is created by `do_tasks`) — just allocate fresh
        if pstate !== nothing
            let istate = pstate.state
                fire_istate = istate
                lock(istate.queue) do _
                    pool = istate.spec_pool
                    for _ in 1:min(length(pool), length(task_specs))
                        push!(pooled, pop!(pool))
                    end
                end
            end
        end
    end

    for task_spec in task_specs
        thunk = task_spec.task
        @atomic thunk.running = true
        thunk.running_on = gproc
        # N.B. `running_count` was already incremented for `thunk` when it was
        # placed into a `ready_out` buffer (see `schedule_dependents!` /
        # `reschedule_syncdeps!` / `start_state`) — not here — so that the
        # increment always happens-before the decrement of whatever finishing
        # thunk made `thunk` ready, closing a race where `running_count` could
        # transiently read as 0 while `thunk` was still awaiting firing.
        @assert !has_result(state, thunk)
        if thunk.options.restore !== nothing
            try
                result = @invokelatest thunk.options.restore(thunk)
                if result isa Chunk
                    store_result!(state, thunk, result)
                    # Restore completed the task immediately; collect any newly-
                    # ready dependents into `ready` for the caller to schedule
                    # outside state.lock.
                    finish_task!(ctx, state, thunk, false, ready)
                    # The task finished via restore — release the pressure
                    # that was reserved in schedule_one! without a TaskResult
                    # ever arriving from the worker.
                    entry = lock(state.running_pressure_refs) do rpr
                        pop!(rpr, thunk.id, nothing)
                    end
                    if entry !== nothing
                        counter_ref, est = entry
                        Threads.atomic_sub!(counter_ref, est)
                    end
                    continue
                elseif result !== nothing
                    throw(ArgumentError("Invalid restore return type: $(typeof(result))"))
                end
            catch err
                report_catch_error(err, "Thunk restore failed")
            end
        end

        # Duplicate options and clear un-serializable fields
        # Unwrap any weak arguments
        # N.B. The copy exists because `do_task` mutates `arg.value` in place
        # (argument moves); when reusing a pooled spec we reuse its `data`
        # vector and its `Argument` cells rather than allocating them.
        spec = isempty(pooled) ? nothing : pop!(pooled)::TaskSpec
        inputs = thunk.inputs::Vector{Argument}
        ninputs = length(inputs)
        args = (spec === nothing ? Vector{Argument}(undef, ninputs) : spec.data)::Vector{Argument}
        if spec !== nothing
            # Null any cells we're about to drop: `resize!` may keep them
            # physically alive (and thus `isassigned`) past the new length,
            # where `reset_task_spec!` would no longer reach them
            for idx in (ninputs+1):length(args)
                if isassigned(args, idx)
                    @inbounds args[idx].value = nothing
                end
            end
            resize!(args, ninputs)
        end
        for idx in 1:ninputs
            src = @inbounds inputs[idx]
            # TODO: Only for non-delayed: @assert Dagger.isweak(Dagger.value(src)) "Non-weak argument: $(src)"
            new_value = unwrap_weak_checked(Dagger.value(src))
            if isassigned(args, idx)
                arg = @inbounds args[idx]
                arg.pos = src.pos
                arg.value = new_value
            else
                @inbounds args[idx] = Argument(src.pos, new_value)
            end
        end
        Tf = chunktype(first(args))
        # Conservative: streaming functions may hand this spec (via TLS) to
        # longer-lived consumers, so never recycle those
        may_recycle = !(Dagger.value(first(args)) isa Dagger.StreamingFunction)

        pid = root_worker_id(gproc)
        # N.B. The Options copy exists to strip syncdeps before serialization;
        # locally, nothing on the execution path reads or mutates syncdeps
        # (populate_defaults! already ran in place during scheduling), so the
        # spec can share the thunk's Options.
        options = thunk.options
        if pid != myid()
            options = copy(options)
            options.syncdeps = nothing
        end
        @assert (options.single === nothing) || (pid == options.single)
        # TODO: Set `sch_handle.tid.ref` to the right `DRef`
        sch_handle = SchedulerHandle(ThunkID(thunk.id, nothing), state.worker_chans[pid]...)

        # TODO: De-dup common fields (log_sink, uid, etc.)
        ctx_vars = (log_sink=ctx.log_sink, profile=ctx.profile)
        if spec === nothing
            push!(to_send, TaskSpec(
                thunk.id,
                task_spec.est_time_util, task_spec.est_alloc_util, task_spec.est_occupancy,
                task_spec.scope, Tf, args, options,
                ctx_vars,
                sch_handle, state.uid, may_recycle))
        else
            # `spec.data === args` already
            spec.thunk_id = thunk.id
            spec.est_time_util = task_spec.est_time_util
            spec.est_alloc_util = task_spec.est_alloc_util
            spec.est_occupancy = task_spec.est_occupancy
            spec.scope = task_spec.scope
            spec.Tf = Tf
            spec.options = options
            spec.ctx_vars = ctx_vars
            spec.sch_handle = sch_handle
            spec.sch_uid = state.uid
            spec.may_recycle = may_recycle
            push!(to_send, spec)
        end
    end

    # N.B. These must be migratable. Otherwise they pile up on whichever thread
    # is submitting work: a submitter that runs a long stretch of
    # `schedule_one!` without yielding (e.g. Datadeps planning a whole region)
    # holds off every fire task it just created, so nothing starts executing
    # until planning finishes. Letting them migrate is what allows execution to
    # overlap submission.
    if !isempty(to_send)
        if root_worker_id(gproc) == myid()
            @reusable_tasks :fire_tasks!_task_cache 32 Dagger.set_task_migratable! "fire_tasks!" FireTaskSpec(proc, state.chan, to_send)
        else
            # N.B. We don't batch these because we might get a deserialization
            # error due to something not being defined on the worker, and then we don't
            # know which task failed.
            for task_spec in to_send
                @reusable_tasks :fire_tasks!_task_cache 32 Dagger.set_task_migratable! "fire_tasks!" FireTaskSpec(proc, state.chan, task_spec)
            end
        end
    end

    # Return any specs we borrowed but didn't use (e.g. restored thunks)
    if !isempty(pooled) && fire_istate !== nothing
        let istate = fire_istate::ProcessorInternalState
            lock(istate.queue) do _
                pool = istate.spec_pool
                for spec in pooled
                    length(pool) >= TASKSPEC_POOL_MAX && break
                    push!(pool, spec)
                end
            end
        end
    end
    empty!(pooled)
    empty!(to_send)
end

# Number of batches whose `do_tasks` threw (reported to the scheduler as a failure of the batch's first task). Read by tests.
const FIRE_FAILURES = Threads.Atomic{Int}(0)

struct FireTaskSpec
    init_proc::Processor
    return_chan::RemoteChannel
    tasks::Vector{TaskSpec}
end
FireTaskSpec(init_proc::Processor, return_chan::RemoteChannel, task::TaskSpec) =
    FireTaskSpec(init_proc, return_chan, [task])
function (ets::FireTaskSpec)()
    tasks = ets.tasks
    first_task = first(tasks)
    ctx_vars = first_task.ctx_vars::NamedTuple
    ctx = Dagger.log_context(ctx_vars.log_sink, ctx_vars.profile)
    uid = first_task.sch_uid
    # Read before `do_tasks` hands the specs over: afterwards the first one may already be recycled
    # (its `thunk_id` reset to 0, or reused by another task), and a failure must be reported under the id it belongs to.
    first_thunk_id = first_task.thunk_id

    proc = ets.init_proc
    chan = ets.return_chan
    pid = Dagger.root_worker_id(proc)

    @logstart ctx LogFire LogFireId(uid, pid) nothing
    try
        if pid == myid()
            do_tasks(proc, chan, tasks)
        else
            remotecall_wait(do_tasks, pid, proc, chan, tasks);
        end
    catch err
        bt = catch_backtrace()
        # FIXME: Catch the correct task ID (this is the first of the batch, not necessarily the one that failed)
        Threads.atomic_add!(FIRE_FAILURES, 1)
        if isopen(chan)
            put!(chan, TaskResult(pid, proc, first_thunk_id, CapturedException(err, bt), nothing))
        end
    finally
        @logfinish ctx LogFire LogFireId(uid, pid) nothing
    end
    return
end

@static if VERSION >= v"1.9"
const Doorbell = Base.Event
else
# We need a sticky, resetable signal
mutable struct Doorbell
    waiter::Union{Task,Nothing}
    @atomic sleeping::Int
    Doorbell() = new(nothing, 0)
end
function Base.wait(db::Doorbell)
    db.waiter = current_task()
    while true
        _, succ = @atomicreplace db.sleeping 0 => 1
        if succ
            # No messages, wait for someone to wake us
            wait()
        end
        _, succ = @atomicreplace db.sleeping 2 => 0
        if succ
            # We had a notification
            return
        end
    end
end
function Base.notify(db::Doorbell)
    while true
        if (@atomic db.sleeping) == 2
            # Doorbell already rung
            return
        end

        _, succ = @atomicreplace db.sleeping 0 => 2
        if succ
            # Task was definitely busy, we're done
            return
        end

        _, succ = @atomicreplace db.sleeping 1 => 2
        if succ
            # Task was sleeping, wake it and wait for it to awaken
            waiter = db.waiter
            @assert waiter !== nothing
            waiter::Task
            schedule(waiter)
            while true
                sleep_value = @atomic db.sleeping
                if sleep_value == 0 || sleep_value == 2
                    return
                end
                #if waiter._state === Base.task_state_runnable && t.queue === nothing
                #    schedule(waiter)
                #else
                    yield()
                #end
            end
        end
    end
end
end

"""
    QueueKey(occupancy, priority)

Ordering key of a processor's task queue: the smaller `occupancy` first, as before, and among equal
occupancies the higher `priority` (`Options.priority`; `0` by default). The tie used to be left to the
heap, i.e. an arbitrary task of equal occupancy ran next.
"""
struct QueueKey
    occupancy::UInt32
    priority::Int       # compare directly: negating typemin(Int) would overflow
end
Base.isless(a::QueueKey, b::QueueKey) =
    a.occupancy < b.occupancy || (a.occupancy == b.occupancy && a.priority > b.priority)

mutable struct ProcessorInternalState
    # Refreshed by `do_tasks` on every batch so the long-lived runner observes
    # log-sink toggles (`enable_logging!`/`disable_logging!`); all other fields
    # are set once at construction.
    ctx::Context
    proc::Processor
    return_queue::RemoteChannel
    queue::LockedObject{PriorityQueue{TaskSpec, QueueKey, Base.Order.ForwardOrdering}}
    reschedule::Doorbell
    tasks::Dict{Int,Task}
    task_specs::Dict{Int,TaskSpec}
    proc_occupancy::Base.RefValue{UInt32}
    time_pressure::Base.RefValue{UInt64}
    cancelled::Set{Int}
    cancel_tokens::Dict{Int,Dagger.CancelToken}
    done::Base.RefValue{Bool}
    # Free-list of reset `TaskSpec`s (with their `data` vectors and `Argument`
    # cells) for reuse by `fire_tasks!`. Guarded by `queue`'s lock.
    spec_pool::Vector{TaskSpec}
    # The scheduler's queued-task counter (`ProcessorStateDict.queued`, shared by all runners of
    # one scheduler), kept here so the hot paths read a field instead of taking the
    # states-dict lock to find it
    queued::Threads.Atomic{Int}
    # True from the moment the runner starts looking for work until it takes a task: `do_tasks` wakes
    # only runners that are parked, because one that is not will look at the queues again by itself
    parked::Threads.Atomic{Bool}
end
struct ProcessorState
    state::ProcessorInternalState
    runner::Task
end

# Both tables below are read on every task (several times: placement, enqueue, completion) by every thread, and written
# only when a scheduler or a processor appears or goes away. A read lock is an atomic read-modify-write on one shared
# cache line, so with many threads the readers queued behind each other (Fulda, gemm 4096/128, 64 threads: 600 of 618
# samples of `do_tasks` were in `maybe_proc_state`, and 64 threads were slower than 32). Readers therefore take no lock:
# writers (under `lock`, as before) build a new immutable-by-convention Dict and publish it with one atomic store.
const PROCESSOR_TASK_STATE_LOCK = ReentrantLock()      # writers of PROCESSOR_TASK_STATE only
mutable struct ProcessorStateDict
    lock::MemPool.ReadWriteLock                        # writers of `dict` / `snap` (readers use `snap`)
    dict::Dict{Processor,ProcessorState}               # the writers' master copy
    @atomic snap::Dict{Processor,ProcessorState}       # published copy for lock-free readers; never mutated after publishing
    # Bumped on every insert into `dict`; lets hot paths (steal/kick loops)
    # cache a values snapshot and re-collect only when membership changed
    version::Threads.Atomic{Int}
    # Thunk IDs cancelled by the fallback before do_tasks ran.
    # do_tasks and the proc runner check this set and skip the task
    # (without incrementing proc_occupancy) if the ID is present.
    pre_cancelled::Set{Int}
    pre_cancelled_lock::ReentrantLock
    # Number of tasks waiting in the processor queues of this scheduler (incremented
    # after a push, decremented after every removal, all under the queue's lock). A
    # runner with nothing of its own skips the steal scan while it is zero: the scan
    # locks every other queue, O(threads) per idle wake-up.
    queued::Threads.Atomic{Int}
    # Retired schedulers may be omitted from the next registry snapshot.
    retired::Threads.Atomic{Bool}
    ProcessorStateDict() = new(MemPool.ReadWriteLock(), Dict{Processor,ProcessorState}(), Dict{Processor,ProcessorState}(),
                               Threads.Atomic{Int}(0), Set{Int}(), ReentrantLock(),
                               Threads.Atomic{Int}(0), Threads.Atomic{Bool}(false))
end
mutable struct ProcessorStateTable
    @atomic table::Dict{UInt64,ProcessorStateDict}
end
const PROCESSOR_TASK_STATE = ProcessorStateTable(Dict{UInt64,ProcessorStateDict}())

function proc_states(uid::UInt64=Dagger.get_tls().sch_uid)
    states = get(@atomic(PROCESSOR_TASK_STATE.table), uid, nothing)
    states === nothing || return states
    return lock(PROCESSOR_TASK_STATE_LOCK) do
        cur = @atomic PROCESSOR_TASK_STATE.table
        existing = get(cur, uid, nothing)
        existing === nothing || return existing
        dict = ProcessorStateDict()
        # Retain active scheduler entries only. Without pruning, every batch
        # startup recopies every UID ever used by this worker.
        new = Dict{UInt64,ProcessorStateDict}()
        sizehint!(new, length(cur) + 1)
        for (old_uid, old_states) in cur
            old_states.retired[] || (new[old_uid] = old_states)
        end
        new[uid] = dict
        @atomic PROCESSOR_TASK_STATE.table = new
        return dict
    end
end
function proc_states_values(uid::UInt64=Dagger.get_tls().sch_uid)
    states = proc_states(uid)
    return collect(values(@atomic states.snap))
end

"""
    StatesCache

Steal/kick-loop snapshot of a `ProcessorStateDict`'s values, re-collected only
when the dict's version changes. Hot wakeup paths previously collected a fresh
Vector (plus a `randperm` copy) on every attempt, which dominated allocations
under multithreaded execution.
"""
mutable struct StatesCache
    version::Int
    values::Vector{ProcessorState}
end
StatesCache() = StatesCache(-1, ProcessorState[])
function states_snapshot!(cache::StatesCache, states::ProcessorStateDict)
    version = states.version[]
    if cache.version != version
        cache.values = collect(values(@atomic states.snap))
        cache.version = version
    end
    return cache.values
end

# Task-local snapshot cache for the steal/kick paths (do_tasks runs on pooled
# tasks, and each processor runner is one long-lived task, so the cache
# amortizes across wakeups)
const STATES_CACHE_TLV = Dagger.TaskLocalValue{StatesCache}(()->StatesCache())
function proc_state!(f, uid::UInt64, proc::Processor)
    states = proc_states(uid)
    state = get(@atomic(states.snap), proc, nothing)
    if state === nothing
        state = MemPool.lock(states.lock) do
            existing = get(states.dict, proc, nothing)
            existing !== nothing && return existing
            new_state = f()::ProcessorState
            states.dict[proc] = new_state
            @atomic states.snap = copy(states.dict)
            Threads.atomic_add!(states.version, 1)
            return new_state
        end
    end
    return state
end
proc_state!(f, proc::Processor) = proc_state!(f, Dagger.get_tls().sch_uid, proc)
function maybe_proc_state(uid::UInt64, proc::Processor)
    states = proc_states(uid)
    return get(@atomic(states.snap), proc, nothing)
end
maybe_proc_state(proc::Processor) = maybe_proc_state(Dagger.get_tls().sch_uid, proc)
proc_state(uid::UInt64, proc::Processor) = something(maybe_proc_state(uid, proc))
proc_state(proc::Processor) = proc_state(Dagger.get_tls().sch_uid, proc)

task_tid_for_processor(::Processor) = nothing
task_tid_for_processor(proc::Dagger.ThreadProc) = proc.tid
"""
    task_tid_for_processor(proc, task)

Return `nothing` for a migratable task, or the fixed thread assigned to `proc`.
An acceleration wrapping a `ThreadProc` can opt individual tasks into that
processor's pinned launch path. Every non-`nothing` result for a given processor
must name the same thread: pooled tasks are pinned once and reused.
"""
task_tid_for_processor(proc::Processor, task) = task_tid_for_processor(proc)

stealing_permitted(::Processor) = true
stealing_permitted(proc::Dagger.ThreadProc) = proc.owner != 1 || proc.tid != 1

proc_has_occupancy(proc_occupancy, task_occupancy) =
    UInt64(task_occupancy) + UInt64(proc_occupancy) <= typemax(UInt32)

# The head of `queue` if `to_proc` may run it and has room for it; the caller holds the lock
function steal_from_queue!(queue, to_proc, proc_occupancy_cached, queued_counter)
    length(queue) == 0 && return nothing
    task, occupancy = first(queue)
    scope = task.scope::Dagger.AbstractScope
    accel = something((task.options::Options).acceleration, Dagger.DistributedAcceleration())
    if Dagger.proc_in_scope(to_proc, scope) && Dagger.accel_matches_proc(accel, to_proc) &&
       typemax(UInt32) - proc_occupancy_cached >= occupancy
        # Compatible, steal this task
        result = popfirst!(queue)
        Threads.atomic_sub!(queued_counter, 1)
        return result
    end
    return nothing
end

function start_processor_runner!(istate::ProcessorInternalState, uid::UInt64, return_queue::RemoteChannel, start_event::Base.Event)
    to_proc = istate.proc
    proc_run_task = @task begin
        # Wait for our ProcessorState to be configured
        wait(start_event)

        tasks = istate.tasks
        proc_occupancy = istate.proc_occupancy
        time_pressure = istate.time_pressure
        queued_counter = istate.queued

        wid = root_worker_id(to_proc)
        work_to_do = false
        while isopen(return_queue)
            # Re-read each iteration: `do_tasks` refreshes `istate.ctx` when
            # the log sink changes, so runner-level events follow
            # `enable_logging!`/`disable_logging!` instead of being frozen at
            # runner creation
            ctx = istate.ctx

            # From here until a task is taken, this runner is looking for work: a task enqueued
            # from now on is seen by the dequeue/steal attempt below or wakes the doorbell
            istate.parked[] = true

            # Wait for new tasks
            if !work_to_do
                @dagdebug nothing :processor "Waiting for tasks"
                @logstart ctx LogProcRunWait LogProcRunWaitId(uid, wid, to_proc) nothing
                wait(istate.reschedule)
                @static if VERSION >= v"1.9"
                    reset(istate.reschedule)
                end
                @logfinish ctx LogProcRunWait LogProcRunWaitId(uid, wid, to_proc) nothing
                if istate.done[]
                    return
                end
            end

            # Fetch a new task to execute
            @dagdebug nothing :processor "Trying to dequeue"
            @logstart ctx LogProcRunFetch LogProcRunFetchId(uid, wid, to_proc) nothing
            # N.B. Results are returned from the locked block rather than
            # assigned to captured outer locals (which would Core.Box them on
            # every wakeup)
            task_and_occupancy, work_to_do = lock(istate.queue) do queue
                # Only steal if there are multiple queued tasks, to prevent
                # ping-pong of tasks between empty queues
                if length(queue) == 0
                    @dagdebug nothing :processor "Nothing to dequeue"
                    return (nothing, false)
                end
                _, key = first(queue)
                occupancy = key.occupancy
                if !proc_has_occupancy(proc_occupancy[], occupancy)
                    @dagdebug nothing :processor "Insufficient occupancy" proc_occupancy=proc_occupancy[] task_occupancy=occupancy
                    return (nothing, false)
                end
                queue_result = popfirst!(queue)
                Threads.atomic_sub!(queued_counter, 1)
                return (queue_result, length(queue) > 0)
            end
            if task_and_occupancy === nothing
                @logfinish ctx LogProcRunFetch LogProcRunFetchId(uid, wid, to_proc) nothing

                @dagdebug nothing :processor "Failed to dequeue"

                if !stealing_permitted(to_proc)
                    continue
                end

                if proc_occupancy[] == typemax(UInt32)
                    continue
                end

                @dagdebug nothing :processor "Trying to steal"

                # Try to steal a task
                @maybelog ctx timespan_start(ctx, :proc_steal_local, (;uid, worker=wid, processor=to_proc), nothing)

                # Try to steal from local queues randomly (circular iteration
                # from a random start over a version-cached snapshot: fair
                # enough, and allocation-free per attempt)
                # TODO: Prioritize stealing from busiest processors
                # Nothing queued anywhere: no victim can have work, skip the scan
                # (it locks every other queue)
                if queued_counter[] == 0
                    @maybelog ctx timespan_finish(ctx, :proc_steal_local, (;uid, worker=wid, processor=to_proc), nothing)
                    continue
                end
                states_vec = states_snapshot!(STATES_CACHE_TLV[], proc_states(uid))
                nstates = length(states_vec)
                start_idx = nstates <= 1 ? 1 : rand(1:nstates)
                # Our own occupancy, read once per scan rather than once per victim
                # FIXME: We need to lock two queues to compare occupancies
                lock(istate.queue)
                proc_occupancy_cached = try
                    proc_occupancy[]
                finally
                    unlock(istate.queue)
                end
                task_and_occupancy = nothing
                for state_offset in 0:(nstates-1)
                    state_idx = start_idx + state_offset
                    state_idx > nstates && (state_idx -= nstates)
                    state = @inbounds states_vec[state_idx]
                    other_istate = state.state
                    if other_istate.proc === to_proc
                        continue
                    end
                    # N.B. Explicit lock/unlock: a `do` closure per victim allocated
                    lock(other_istate.queue)
                    task_and_occupancy = try
                        steal_from_queue!(Dagger.payload(other_istate.queue), to_proc, proc_occupancy_cached, queued_counter)
                    finally
                        unlock(other_istate.queue)
                    end
                    if task_and_occupancy !== nothing
                        from_proc = other_istate.proc
                        thunk_id = first(task_and_occupancy).thunk_id
                        @dagdebug thunk_id :processor "Stolen from $from_proc by $to_proc"
                        @maybelog ctx timespan_finish(ctx, :proc_steal_local, (;uid, worker=wid, processor=to_proc), (;from_proc, thunk_id))
                        # TODO: Keep stealing until we hit full occupancy?
                        @goto execute
                    end
                end
                @maybelog ctx timespan_finish(ctx, :proc_steal_local, (;uid, worker=wid, processor=to_proc), nothing)

                # TODO: Try to steal from remote queues

                continue
            end

            @label execute
            istate.parked[] = false
            task, queue_key = task_and_occupancy
            task_occupancy = queue_key.occupancy
            thunk_id = task.thunk_id
            time_util = task.est_time_util
            @logfinish ctx LogProcRunFetch LogProcRunFetchId(uid, wid, to_proc) (;thunk_id, proc_occupancy=proc_occupancy[], task_occupancy)
            @dagdebug thunk_id :processor "Dequeued task"

            # Skip tasks cancelled by the fallback (which may have fired
            # after do_tasks enqueued the task but before the proc runner reached
            # here). Checking here — before proc_occupancy is incremented — ensures
            # we never hold occupancy for a task that already finished.
            let states_ref = proc_states(uid)
                is_pre_cancelled = lock(states_ref.pre_cancelled_lock) do
                    if thunk_id in states_ref.pre_cancelled
                        delete!(states_ref.pre_cancelled, thunk_id)
                        true
                    else
                        false
                    end
                end
                if is_pre_cancelled
                    @dagdebug thunk_id :processor "Skipping pre-cancelled task in proc runner"
                    # Clean up TASKS_RUNNING so the ID doesn't leak
                    # (do_tasks may have added it before the fallback fired).
                    lock(TASK_SYNC) do
                        pop!(TASKS_RUNNING, thunk_id, nothing)
                    end
                    # Re-check for more work immediately instead of waiting on the doorbell.
                    work_to_do = true
                    continue
                end
            end

            # Set up cancellation and update task accounting.
            # task_specs is populated here (same lock as cancel_tokens and
            # proc_occupancy) so that the pre-running cancel path in
            # cancellation.jl can look up est_occupancy/est_time_util to
            # correctly decrement proc_occupancy even before the task is
            # recorded in istate.tasks at step 5.
            cancel_token = Dagger.CancelToken()
            lock(istate.queue) do _
                istate.cancel_tokens[thunk_id] = cancel_token
                istate.task_specs[thunk_id] = task
                proc_occupancy[] += task_occupancy
                time_pressure[] += time_util
            end

            # Launch the task
            # N.B. The task is recorded in `istate.tasks` via the register
            # hook, which runs BEFORE the payload is dispatched. With
            # dispatch-then-record, a short task running on another thread
            # completes before the record exists, and DoTaskSpec's cleanup
            # loop then burned a sleep(0.1) per lost race — the dominant
            # multithreaded wall-time cost for small tasks.
            # N.B. A pooled task is pinned (or made migratable) once, when its slot is created, and the
            # slot is then reused for later tasks. The thread decision can differ per task (an
            # acceleration that pins only the tasks that asked for a thread), so tasks that start
            # pinned and tasks that start migratable must not share slots: a migratable task that
            # reused a pinned slot would stay bound to that thread.
            task_tid = task_tid_for_processor(to_proc, task)
            if task_tid === nothing
                @reusable_tasks :start_processor_runner!_task_cache_migratable 32 t->Dagger.set_task_migratable!(t) "thunk" DoTaskSpec(to_proc, return_queue, task, cancel_token) t->begin
                    lock(istate.queue) do _
                        tasks[thunk_id] = t
                    end
                end
            else
                @reusable_tasks :start_processor_runner!_task_cache 32 t->Dagger.set_task_tid!(t, task_tid) "thunk" DoTaskSpec(to_proc, return_queue, task, cancel_token) t->begin
                    lock(istate.queue) do _
                        tasks[thunk_id] = t
                    end
                end
            end
        end
    end
    tid = task_tid_for_processor(to_proc)
    if tid !== nothing
        Dagger.set_task_tid!(proc_run_task, tid)
    else
        Dagger.set_task_migratable!(proc_run_task)
    end
    # This runner outlives whatever call created it (an `init_proc` during
    # scheduler startup, or a later `monitor_procs_changed!`) and every task it
    # executes descends from it, so it must not carry that call's dynamic scope
    Dagger.clear_task_scope!(proc_run_task)
    return errormonitor_tracked("processor $to_proc", schedule(proc_run_task))
end
struct DoTaskSpec
    to_proc::Processor
    chan::RemoteChannel
    task::TaskSpec
    cancel_token::Dagger.CancelToken
end

"""
    recycle_task_spec!(istate::Union{ProcessorInternalState,Nothing}, task::TaskSpec)

Returns `task` (and its `data` vector and `Argument` cells) to the executing
processor's `TaskSpec` pool, for reuse by a later `fire_tasks!` targeting that
processor. Must only be called once
`task` is provably dead: at the very end of `DoTaskSpec()`, after the cleanup
`finally` block (which removes it from `istate.tasks`/`istate.task_specs` and
nulls `DTASK_TLS`) and after the trailing local-fastpath result handling.

Fails open (drops the spec on the floor for the GC) whenever anything looks
off — the processor state is gone, the spec is still recorded in the processor
state, or the pool is full.
"""
function recycle_task_spec!(istate::Union{ProcessorInternalState,Nothing}, task::TaskSpec)
    # `nothing` if the processor was removed due to scheduler exit
    istate === nothing && return
    task.may_recycle || return
    tid = task.thunk_id
    lock(istate.queue) do _
        # Must be fully deregistered by now (DoTaskSpec's `finally`); if not,
        # something still holds this spec, so don't recycle it
        if haskey(istate.tasks, tid) || haskey(istate.task_specs, tid)
            @dagdebug tid :processor "Not recycling still-registered TaskSpec"
            return
        end
        length(istate.spec_pool) >= TASKSPEC_POOL_MAX && return
        push!(istate.spec_pool, reset_task_spec!(task))
        return
    end
    return
end
function (dts::DoTaskSpec)()
    to_proc = dts.to_proc
    task = dts.task
    tid = task.thunk_id
    Dagger.DTASK_CANCEL_TOKEN[] = dts.cancel_token

    # Execute the task and return its result
    was_cancelled = false
    # Captured for the end-of-life `recycle_task_spec!` below, so that the
    # recycle path doesn't need a second `maybe_proc_state` lookup
    recycle_istate = nothing
    result, metadata = try
        do_task(to_proc, task)
    catch err
        bt = catch_backtrace()
        (CapturedException(err, bt), nothing)
    finally
        state = maybe_proc_state(task.sch_uid, to_proc)
        # state will be nothing if processor was removed due to scheduler exit
        if state !== nothing
            istate = state.state
            recycle_istate = istate
            sleep_backoff = 0
            while true
                # Wait until the task has been recorded in the processor state
                done = lock(istate.queue) do _
                    if haskey(istate.tasks, tid)
                        delete!(istate.tasks, tid)
                        delete!(istate.task_specs, tid)
                        # Registered with `task_specs`, so dropped with it: a
                        # token left behind looks like a not-yet-started task
                        # to `cancel!`, which would "cancel" it again
                        delete!(istate.cancel_tokens, tid)
                        if !(tid in istate.cancelled)
                            istate.proc_occupancy[] -= task.est_occupancy
                            istate.time_pressure[] -= task.est_time_util
                        else
                            # Task was cancelled, so occupancy and pressure are
                            # already reduced
                            pop!(istate.cancelled, tid)
                            was_cancelled = true
                        end
                        return true
                    end
                    return false
                end
                done && break
                # Should be unreachable now that the runner records the task
                # in `istate.tasks` before dispatching it (see the register
                # hook at the dispatch site); back off gently rather than
                # stalling 100ms if some path still races.
                yield()
                sleep_backoff += 1
                sleep_backoff > 100 && sleep(0.001)
            end
            notify(istate.reschedule)
        end

        # Ensure that any spawned tasks get cleaned up
        Dagger.cancel!(dts.cancel_token)

        # Reset TLS so that reusable tasks don't inherit stale Dagger context.
        Dagger.DTASK_TLS[] = nothing
        Dagger.DTASK_CANCEL_TOKEN[] = nothing
    end
    if was_cancelled
        # A result was already posted to the return queue
        return
    end

    # Local fast-path: if this result was produced in-process (the
    # common multithreaded case), finish it directly on this worker thread via
    # handle_result! instead of round-tripping through state.chan and
    # serializing on the single scheduler_run task. This lets N worker threads
    # finish N tasks (and schedule their freed dependents) concurrently.
    #
    # We only take the fast-path for *successful* results: task errors and
    # worker-death signals must travel over the channel so the master's
    # scheduler_run can apply batch-mode error/fault semantics centrally.
    if Dagger.root_worker_id(to_proc) == myid() && !(result isa Exception)
        state = lookup_scheduler_state(task.sch_uid)
        if state !== nothing
            try
                handle_result!(state.ctx, state, myid(), to_proc, tid, result, metadata)
            catch err
                @dagdebug tid :execute "Local result handling failed" exception=(err, catch_backtrace())
                rethrow()
            end
            # N.B. `task` is dead from here on — recycle it for reuse by
            # `fire_tasks!` (see `recycle_task_spec!`)
            recycle_task_spec!(recycle_istate, task)
            return
        end
        # No registered state (scheduler torn down): fall through to the channel.
    end

    return_queue = dts.chan
    try
        put!(return_queue, TaskResult(myid(), to_proc, tid, result, metadata))
    catch err
        if unwrap_nested_exception(err) isa InvalidStateException || !isopen(return_queue)
            @dagdebug tid :execute "Return queue is closed, failing to put result" chan=return_queue exception=(err, catch_backtrace())
        else
            rethrow()
        end
    end
    recycle_task_spec!(recycle_istate, task)
    return
end

# Rotates where `do_tasks` starts looking for a runner to wake, so that the same runners are not always the thieves
const KICK_CURSOR = Threads.Atomic{Int}(0)
# Bound probes by a constant multiple of runners + tasks. This preserves
# selective waking for small batches even on very large thread pools.
const MAX_KICK_SCOPE_CHECKS = 8

# Test hook: called by `do_tasks` right after it enqueued a batch, i.e. from the moment on at which another runner may take, run and
# recycle the specs. Tests set it to a sleep to make that window wide; `nothing` (the default) costs one load and compare per batch.
const AFTER_ENQUEUE_HOOK = Ref{Any}(nothing)

"""
    do_tasks(to_proc, return_queue, tasks)

Executes a batch of tasks on `to_proc`, returning their results through
`return_queue`.
"""
function do_tasks(to_proc, return_queue, tasks)
    @dagdebug nothing :processor "Enqueuing task batch" batch_size=length(tasks)

    ctx_vars = first(tasks).ctx_vars::NamedTuple
    ctx = Dagger.log_context(ctx_vars.log_sink, ctx_vars.profile)
    uid = first(tasks).sch_uid
    start_event = nothing
    state = proc_state!(uid, to_proc) do
        # Initialize the processor state and runner
        queue = PriorityQueue{TaskSpec, QueueKey}()
        queue_locked = LockedObject(queue)
        reschedule = Doorbell()
        istate = ProcessorInternalState(ctx, to_proc, return_queue,
                                        queue_locked, reschedule,
                                        Dict{Int,Task}(),
                                        Dict{Int,Vector{Any}}(),
                                        Ref(UInt32(0)), Ref(UInt64(0)),
                                        Set{Int}(),
                                        Dict{Int,Dagger.CancelToken}(),
                                        Ref(false),
                                        TaskSpec[],
                                        proc_states(uid).queued,
                                        Threads.Atomic{Bool}(false))
        start_event = Base.Event()
        runner = start_processor_runner!(istate, uid, return_queue, start_event)
        @static if VERSION < v"1.9"
            reschedule.waiter = runner
        end
        return ProcessorState(istate, runner)
    end
    if start_event !== nothing
        notify(start_event)
    end
    istate = state.state
    queued_counter = istate.queued
    # Refresh the runner's logging Context: the runner re-reads `istate.ctx`
    # every loop iteration, so log-sink toggles take effect at the next
    # enqueued batch. Plain (non-atomic) store: a racing runner iteration
    # simply uses the previous Context once more.
    if istate.ctx !== ctx
        istate.ctx = ctx
    end
    states = proc_states(uid)
    # What the wake-up decision below needs is read here, while `do_tasks` still owns each spec. The
    # moment a spec is in the queue another runner may take it, run it and recycle it
    # (`reset_task_spec!` sets `scope` and `options` to `nothing`), so reading `tasks` again after the
    # enqueue loop saw `nothing` and stale occupancies (a `TypeError` in the `scope` assertion, on
    # few threads with many short tasks).
    kick_scopes = @reusable_vector :do_tasks_kick_scopes Dagger.AbstractScope nothing 32
    kick_accels = @reusable_vector :do_tasks_kick_accels Dagger.Acceleration nothing 32
    kick_occupancies = @reusable_vector :do_tasks_kick_occupancies UInt32 UInt32(0) 32
    lock(istate.queue) do queue
        for task in tasks
            thunk_id = task.thunk_id
            occupancy = task.est_occupancy
            @logstart ctx LogEnqueue LogEnqueueId(uid, to_proc, thunk_id) nothing

            # Skip tasks cancelled by the fallback before do_tasks ran.
            # The fallback marks thunk IDs in states.pre_cancelled so we don't
            # increment proc_occupancy for an already-finished task.
            is_pre_cancelled = lock(states.pre_cancelled_lock) do
                if thunk_id in states.pre_cancelled
                    delete!(states.pre_cancelled, thunk_id)
                    true
                else
                    false
                end
            end
            if is_pre_cancelled
                @dagdebug thunk_id :processor "Skipping pre-cancelled task in do_tasks"
                continue
            end

            should_launch = lock(TASK_SYNC) do
                # Already running; don't try to re-launch
                if !(thunk_id in TASKS_RUNNING)
                    push!(TASKS_RUNNING, thunk_id)
                    true
                else
                    false
                end
            end
            should_launch || continue
            if !(task.scope isa Dagger.ExactScope)
                push!(kick_scopes, task.scope::Dagger.AbstractScope)
                push!(kick_accels, something((task.options::Options).acceleration, Dagger.DistributedAcceleration()))
                push!(kick_occupancies, occupancy)
            end
            priority = something((task.options::Options).priority, 0)
            push!(queue, task => QueueKey(occupancy, priority))
            Threads.atomic_add!(queued_counter, 1)
            @logfinish ctx LogEnqueue LogEnqueueId(uid, to_proc, thunk_id) nothing
            @dagdebug thunk_id :processor "Enqueued task"
        end
    end
    notify(istate.reschedule)
    hook = AFTER_ENQUEUE_HOOK[]
    hook === nothing || hook()

    # Kick other processors to make them steal
    # TODO: Alternatively, automatically balance work instead of blindly enqueueing
    #
    # A task whose scope is an `ExactScope` can run on that one processor only (`proc_in_scope` is
    # `proc == scope.processor`), so nobody can steal it and a kick would be wasted. Every kick wakes
    # a runner that then scans the queues of all the others, so with T threads each enqueued task
    # cost O(T) wake-ups and O(T^2) queue probes: pinned tasks went from ~8000 to ~5500 tasks/s
    # between 32 and 64 threads.
    isempty(kick_scopes) && return nothing
    # Wake the runners that could take one of these tasks, at most one per task. Waking every
    # processor made each enqueued task cost T wake-ups, each followed by a scan that locks the
    # queues of all T processors: O(T^2) lock operations per task, which collapsed the throughput
    # of unscoped tasks at 32 threads and more. A runner that is not parked will look at the
    # queues again by itself (see `ProcessorInternalState.parked`), and one that cannot take any
    # of the tasks (scope, acceleration, free occupancy) would only go back to sleep.
    # If exact eligibility would exceed a linear probe budget, wake broadly and
    # leave compatibility checks to stealing instead.
    states_vec = states_snapshot!(STATES_CACHE_TLV[], proc_states(uid))
    nstates = length(states_vec)
    nkick = 0
    maxkick = length(kick_scopes)
    broad_kick = nstates > div(MAX_KICK_SCOPE_CHECKS * (nstates + maxkick), maxkick)
    start_idx = nstates <= 1 ? 1 : mod1(Threads.atomic_add!(KICK_CURSOR, 1), nstates)
    for state_offset in 0:(nstates-1)
        state_idx = start_idx + state_offset
        state_idx > nstates && (state_idx -= nstates)
        other_istate = (@inbounds states_vec[state_idx]).state
        other_istate.proc === to_proc && continue
        # A kick only makes the runner try to steal (see `start_processor_runner!`);
        # one that may not steal wakes up to do nothing. Under MPI that is every
        # processor of every rank, so each enqueued task would otherwise wake
        # `ranks x threads` runners on every rank.
        stealing_permitted(other_istate.proc) || continue
        other_istate.parked[] || continue
        if broad_kick
            notify(other_istate.reschedule)
            continue
        end
        free = lock(other_istate.queue) do _
            typemax(UInt32) - other_istate.proc_occupancy[]
        end
        for idx in eachindex(kick_scopes)
            scope = @inbounds kick_scopes[idx]
            accel = @inbounds kick_accels[idx]
            if Dagger.proc_in_scope(other_istate.proc, scope) && Dagger.accel_matches_proc(accel, other_istate.proc) &&
               free >= @inbounds(kick_occupancies[idx])
                notify(other_istate.reschedule)
                nkick += 1
                break
            end
        end
        nkick >= maxkick && break
    end
    empty!(kick_scopes); empty!(kick_accels); empty!(kick_occupancies)
    @dagdebug nothing :processor "Kicked processors"
end

const SCHED_MOVE = ScopedValue{Bool}(false)

"""
    move_one_argument!(arg, mctx::MoveCtx)

Moves one task argument to `mctx.to_proc` and stores the bound value on `arg`.
Runs inline for local arguments (see `argument_move_may_inline`) or on a
scheduled move task otherwise; a top-level function so the inline path
allocates no closure, taking its per-task invariants bundled in one `MoveCtx`
(a dynamic call with several isbits arguments would box each per argument).
"""
struct MoveCtx{A<:Dagger.Acceleration,P<:Processor}
    ctx::Context
    accel::A
    to_proc::P
    thunk_id::Int
    f::Any
    options::Options
end

"""
    maybe_async_move!(arg, mctx::MoveCtx) -> Union{Task,Nothing}

Decides inline-vs-async for one argument move and performs (or schedules) it.
Lives behind the `MoveCtx{A,P}` barrier so the decision and the move dispatch
on concrete acceleration/processor types (no per-argument boxing).
"""
function maybe_async_move!(arg, mctx::MoveCtx)
    if argument_move_may_inline(mctx.accel, mctx.to_proc, Dagger.value(arg))
        # Common local case: run the move inline — no closure, no Task
        move_one_argument!(arg, mctx)
        return nothing
    end
    #=FIXME:REALLOC_TASKS=#
    return schedule_argument_move(mctx.accel, mctx.thunk_id,
                                  () -> move_one_argument!(arg, mctx), mctx.options, Dagger.value(arg))
end

function move_one_argument!(arg, mctx::MoveCtx)
    ctx = mctx.ctx
    accel = mctx.accel
    to_proc = mctx.to_proc
    thunk_id = mctx.thunk_id
    f = mctx.f
    value = Dagger.value(arg)
    position = arg.pos
    @logstart ctx LogMove LogMoveId(thunk_id, position, to_proc, nothing) value
            #= FIXME: This isn't valid if x is written to (formerly used transfer_time/transfer_size stats)
            x = if x isa Chunk
                value = lock(TASK_SYNC) do
                    if haskey(CHUNK_CACHE, x)
                        Some{Any}(get!(CHUNK_CACHE[x], to_proc) do
                            # Convert from cached value
                            # TODO: Choose "closest" processor of same type first
                            cache_procs = keys(CHUNK_CACHE[x])
                            accel = something(options.acceleration, current_acceleration())
                            some_proc = minimum(cache_procs, by=p -> processor_order_key(accel, p))
                            some_x = CHUNK_CACHE[x][some_proc]
                            @dagdebug thunk_id :move "Cache hit for argument $id at $some_proc: $some_x"
                            @invokelatest move(some_proc, to_proc, some_x)
                        end)
                    else
                        nothing
                    end
                end

                if value !== nothing
                    something(value)
                else
                    # Fetch it
                    time_start = time_ns()
                    from_proc = processor(x)
                    _x = @invokelatest move(from_proc, to_proc, x)
                    time_finish = time_ns()
                    if x.handle.size !== nothing
                        Threads.atomic_add!(transfer_time, time_finish - time_start)
                        Threads.atomic_add!(transfer_size, x.handle.size)
                    end

                    @dagdebug thunk_id :move "Cache miss for argument $id at $from_proc"

                    # Update cache
                    lock(TASK_SYNC) do
                        CHUNK_CACHE[x] = Dict{Processor,Any}()
                        CHUNK_CACHE[x][to_proc] = _x
                    end

                    _x
                end
            else
            =#
    new_value = sched_move(accel, to_proc, value)
    #end
    # Acceleration decides how to bind the moved value (e.g. keep a
    # Chunk placeholder, or wrap an owner unwrap so chunktype stays
    # SPMD-uniform). Materializing for the kernel may still happen in
    # execute! when this rank only holds a placeholder.
    bound = bind_moved_argument(accel, value, new_value)
    if bound !== value
        @dagdebug thunk_id :move "Moved argument @ $position to $to_proc: $(typeof(value)) -> $(typeof(bound))"
    end
    arg.value = bound
    @logfinish ctx LogMove LogMoveId(thunk_id, position, to_proc, nothing) Dagger.value(arg)
    return
end

# Reusable per-task scratch cache for the metrics collected during `execute!`.
# Task-local: each pooled scheduler worker task owns one and resets it before
# each use, so its per-metric Dicts/Vectors are allocated once and reused rather
# than rebuilt for every thunk.
const DO_TASK_LOCAL_METRICS = TaskLocalValue{MT.MetricsCache}(() -> MT.MetricsCache())

"""
    do_task(to_proc, task::TaskSpec) -> Any

Executes a single task specified by `task` on `to_proc`.
"""
@reuse_scope function do_task(to_proc, task::TaskSpec)
    thunk_id = task.thunk_id

    ctx_vars = task.ctx_vars::NamedTuple
    ctx = Dagger.log_context(ctx_vars.log_sink, ctx_vars.profile)

    options = task.options::Options
    Dagger.set_task_acceleration!(options.acceleration)

    from_proc = Dagger.default_processor()
    data = task.data
    Tf = task.Tf
    f = isdefined(Tf, :instance) ? Tf.instance : nothing

    # Wait for required resources to become available
    propagated = get_propagated_options(options)
    to_storage = options.storage !== nothing ? fetch(options.storage) : MemPool.GLOBAL_DEVICE[]
    #to_storage_name = nameof(typeof(to_storage))
    #storage_cap = storage_capacity(to_storage)

    est_time_util = task.est_time_util
    est_alloc_util = task.est_alloc_util
    real_time_util = Ref{UInt64}(0)
    real_alloc_util = UInt64(0)
    #= FIXME: Serialize on over-memory situation
    @maybelog ctx timespan_start(ctx, :storage_wait, (;thunk_id, processor=to_proc), (;f, device=typeof(to_storage)))
    if !meta
        # Factor in the memory costs for our lazy arguments
        for arg in data[2:end]
            if Dagger.valuetype(arg) <: Chunk
                est_alloc_util += Dagger.value(arg).handle.size
            end
        end
    end
    debug_storage(msg::String) = @debug begin
        let est_alloc_util=Base.format_bytes(est_alloc_util),
            real_alloc_util=Base.format_bytes(real_alloc_util),
            storage_cap=Base.format_bytes(storage_cap)
            "[$(myid()), $thunk_id] $f($Tdata) $msg: $est_alloc_util | $real_alloc_util/$storage_cap"
        end
    end
    lock(TASK_SYNC) do
        while true
            # Get current time utilization for the selected processor
            time_dict = get!(()->Dict{Processor,Ref{UInt64}}(), PROCESSOR_TIME_UTILIZATION, task.sch_uid)
            real_time_util = get!(()->Ref{UInt64}(UInt64(0)), time_dict, to_proc)

            # Get current allocation utilization and capacity
            real_alloc_util = storage_utilized(to_storage)
            storage_cap = storage_capacity(to_storage)

            # Check if we'll go over memory capacity from running this thunk
            # Waits for free storage, if necessary
            # TODO: Implement a priority queue, ordered by est_alloc_util
            #if est_alloc_util > storage_cap
            #    debug_storage("WARN: Estimated utilization above storage capacity on $to_storage_name, proceeding anyway")
            #    break
            #end
            #if est_alloc_util + real_alloc_util > storage_cap
            #    if MemPool.externally_varying(to_storage)
            #        debug_storage("WARN: Insufficient space and allocation behavior is externally varying on $to_storage_name, proceeding anyway")
            #        break
            #    end
            #    if length(TASKS_RUNNING) <= 2 # This task + eager submission task
            #        debug_storage("WARN: Insufficient space and no other running tasks on $to_storage_name, proceeding anyway")
            #        break
            #    end
            #    # Fully utilized, wait and re-check
            #    debug_storage("Waiting for free $to_storage_name")
            #    wait(TASK_SYNC)
            #else
            #    # Sufficient free storage is available, prepare for execution
            #    debug_storage("Using available $to_storage_name")
            #    break
            #end
            # FIXME
            break
        end
    end
    @maybelog ctx timespan_finish(ctx, :storage_wait, (;thunk_id, processor=to_proc), (;f, device=typeof(to_storage)))
    =#

    @dagdebug thunk_id :execute "Moving data for $Tf"

    # Initiate data transfers for function and arguments
    # N.B. Only written by the commented-out CHUNK_CACHE block below; plain
    # zeros until that returns (was two Threads.Atomic allocations per task)
    transfer_time = UInt64(0)
    transfer_size = UInt64(0)
    _data = if something(options.meta, false)
        Argument[first(data)] # always fetch function
    else
        data
    end
    # Under uniform execution, argument moves may communicate between ranks on
    # rank-uniform tags derived from the thunk ID; they must run sequentially
    # in argument order (FIFO tag matching), with the thunk's TID in scope
    accel = something(options.acceleration, current_acceleration())
    mctx = MoveCtx(ctx, accel, to_proc, thunk_id, f, options)
    fetch_tasks = nothing
    for arg in _data
        t = maybe_async_move!(arg, mctx)
        t === nothing && continue
        if fetch_tasks === nothing
            fetch_tasks = Task[]
        end
        push!(fetch_tasks, t)
    end
    if fetch_tasks !== nothing
        for task in fetch_tasks
            fetch_report(task)
        end
    end

    f = Dagger.value(first(data))
    @assert !(f isa Chunk) "Failed to unwrap thunk function"
    fetched_args = @reusable_vector :do_task_fetched_args Any nothing 32
    fetched_kwargs = @reusable_vector :do_task_fetched_kwargs Pair{Symbol,Any} :NULL=>nothing 32
    for idx in 2:length(data)
        arg = data[idx]
        if Dagger.ispositional(arg)
            push!(fetched_args, Dagger.value(arg))
        else
            push!(fetched_kwargs, Dagger.pos_kw(arg) => Dagger.value(arg))
        end
    end

    #= FIXME: If MaxUtilization, stop processors and wait
    if (est_time_util isa MaxUtilization) && (real_time_util > 0)
        # FIXME: Stop processors
        # FIXME: Wait on processors to stop
        est_time_util = count(c->typeof(c)===typeof(to_proc), children(from_proc))
    end
    =#

    real_time_util[] += est_time_util
    @logstart ctx LogCompute LogComputeId(thunk_id, to_proc) f

    # Metrics for this task are collected by MetricsTracker (see
    # `execute_metrics_spec`), which records wall time, kernel time,
    # allocations and transfer facts under one key. `local_metrics_cache` is
    # drained into a `TaskMetrics` below, which `handle_result!` folds into
    # the scheduler's global cache.
    # Reuse this task's scratch cache rather than allocating a fresh
    # `MetricsCache` (and its per-metric storage) per thunk. `do_task` runs on a
    # pool of reusable tasks, so the same task services many thunks; `reset_pending!`
    # empties the storages while keeping their capacity.
    local_metrics_cache = DO_TASK_LOCAL_METRICS[]
    MT.reset_pending!(local_metrics_cache)
    mspec = execute_metrics_spec()
    # Asked before executing: `fetched_args` is emptied afterwards.
    keep_metrics = records_metrics(to_proc, f, fetched_args)

    @dagdebug thunk_id :execute "Executing $Tf"

    logging_enabled = !(ctx.log_sink isa TimespanLogging.NoOpLog)

    result_meta = try
        # Set TLS variables (positional form: no NamedTuple per task)
        Dagger.set_tls!(to_proc, task.sch_uid, task.sch_handle::SchedulerHandle, task,
                        Dagger.DTASK_CANCEL_TOKEN[], logging_enabled,
                        Dagger.current_acceleration(), local_metrics_cache,
                        transfer_size, transfer_time)

        result = Dagger.with_options(propagated) do
            # N.B. The facts these metrics record (transfer stats, the kernel
            # time `ThreadProc.execute!` clocks) reach them through the
            # thunk's TLS, set just above. They used to be passed in a `@with`
            # over five `ScopedValue`s, which cost ~939 allocations / 32 KB
            # per task -- more than the entire rest of the scheduler path.
            MT.with_metrics(mspec, Dagger, :execute!, thunk_id, MT.SyncInto(local_metrics_cache)) do
                # Execute
                # N.B. Splatting an empty kwargs Vector still materializes a
                # NamedTuple via merge; skip it in the common no-kwargs case
                if isempty(fetched_kwargs)
                    execute!(to_proc, f, fetched_args...)
                else
                    execute!(to_proc, f, fetched_args...; fetched_kwargs...)
                end
            end
        end

        # Check if result is safe to store
        # FIXME: Move here and below *after* timespan_finish for :compute
        device = nothing
        if !(result isa Chunk)
            @maybelog ctx timespan_start(ctx, :storage_safe_scan, (;thunk_id, processor=to_proc), (;T=typeof(result)))
            device = if walk_storage_safe(result)
                to_storage
            else
                MemPool.CPURAMDevice()
            end
            @maybelog ctx timespan_finish(ctx, :storage_safe_scan, (;thunk_id, processor=to_proc), (;T=typeof(result)))
        end

        # Construct result
        result_meta = if something(options.get_result, false) || something(options.meta, false)
            result
        else
            # TODO: Cache this Chunk locally in CHUNK_CACHE right now
            Dagger.tochunk_result(result, to_proc, @something(options.result_scope, AnyScope()),
                                  device,
                                  options.storage_root_tag,
                                  something(options.storage_leaf_tag, MemPool.Tag()),
                                  something(options.storage_retain, false))
        end
    catch ex
        bt = catch_backtrace()
        RemoteException(myid(), CapturedException(ex, bt))
    finally
        empty!(fetched_args)
        empty!(fetched_kwargs)
    end

    @logfinish ctx LogCompute LogComputeId(thunk_id, to_proc) (;f, result=result_meta)

    lock(TASK_SYNC) do
        real_time_util[] -= est_time_util
        pop!(TASKS_RUNNING, thunk_id)
        notify(TASK_SYNC)
    end

    @dagdebug thunk_id :execute "Returning $Tf with $(typeof(result_meta))"

    # TODO: debug_storage("Releasing $to_storage_name")
    collected_metrics = keep_metrics ?
        collect_task_metrics(local_metrics_cache, thunk_id) : nothing

    metadata = (
        time_pressure=real_time_util[],
        #storage_pressure=real_alloc_util,
        #storage_capacity=storage_cap,
        #loadavg=((Sys.loadavg()...,) ./ Sys.CPU_THREADS),
        metrics=collected_metrics,
    )
    return (result_meta, metadata)
end

end # module Sch
