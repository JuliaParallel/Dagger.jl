# Hierarchical scheduling for datadeps
# Spreads scheduling work across multiple threads/workers/MPI ranks via a
# 4-phase pipeline:
# Phase 1: Parallel aliasing info construction
# Phase 2: Sequential DAG construction from aliasing overlaps
# Phase 3: Data-affinity DAG partitioning (by Distributed worker or MPI rank
#          via `partition_affinity_id`)
# Phase 4: Per-partition scheduling -- under Distributed each partition runs on
#          its own task concurrently; under MPI (uniform execution) partitions
#          are scheduled sequentially in global topological order for SPMD
#          safety -- as are all multi-owner regions (see note 2 below). Each
#          partition assigns processors with its own scheduler shard, restricted
#          to just its processors.
#
# N.B. Concurrent task submission from many partition tasks used to intermittently
# hang in the core eager scheduler. The root cause was `Distributed.Future`,
# which is unsafe under concurrent same-process access; Dagger now backs task
# futures with `MemPool.DFuture` (a thread-safe, `DEvent`-based future), so
# parallel Phase 4 is safe. The actual task submission (`enqueue!`) is still
# serialized via `LockedEnqueueQueue`, but the (expensive) per-task
# `distribute_task!` preparation runs concurrently across partitions.
#
# ### Where planning time actually goes
#
# Measured with `HIER_TIMING`; Phase 4 dominates in every configuration, so the
# notes below are about it. Two configurations behave quite differently:
#
# * Distributed. Per-task planning is pure local CPU work on the calling
#   process: ~55 us/task for a trivial region (256 independent `InOut` tasks over
#   4 workers). Roughly 40% of that was the scheduler round-trip of submitting
#   the task, which `AsyncEnqueueQueue` now overlaps with planning; the rest is
#   `distribute_task!`'s own bookkeeping, of which `populate_task_info!` (its
#   aliasing lookups and slot generation) is the largest part. Slot *transfers*
#   are usually free here -- `slot_is_already_in_place` keeps them at zero for a
#   stencil sweep -- so there is little latency left to hide, and the remaining
#   cost is CPU that a coarse lock would simply re-serialize (see 2).
#
# * MPI. Per-task planning is an order of magnitude more expensive (~1 ms/task
#   for a 2-rank stencil sweep, 8 args and 14 slots per task) and it is dominated
#   by *collectives*, not CPU: about 70% of `distribute_task!` is slot
#   generation, and that splits roughly evenly between the point-to-point
#   transfer of the data and a second collective that broadcasts the resulting
#   destination chunk's aliasing info to every rank (needed because the object
#   cache is replicated and keyed by pointer spans, which only the destination
#   rank can compute). So MPI planning cost tracks the number of *new slot
#   chunks* a region creates, at ~2 rendezvous each -- which is why an iterative
#   region's second and later sweeps are so much cheaper once the slot cache
#   (`datadeps/slotcache.jl`) makes those chunks not new.
#
# ### Not-yet-parallelized work (performance only; results are unaffected)
#
# These are the known gaps between what this pipeline does and what it could do.
# Each is marked with a `# PERF(hier-N)` comment at the relevant site.
#
# 1. MPI plans entirely sequentially, and every rank plans every task. Uniform
#    execution needs rank-identical ordering for tag / `MPIRefID` allocation, and
#    aliasing may run collectives that must be ordered identically everywhere, so
#    Phase 1 uses `nchunks == 1`, `_compute_aliasing_batch` refuses to thread,
#    and Phase 4 uses `schedule_partitions_sequential!`. Replication makes
#    per-rank planning O(all tasks) while execution is O(tasks/rank), so planning
#    grows linearly with rank count: a 4096^2 stencil sweep plans in 0.4 ms at 1
#    rank, 2.5 ms at 2, and 5.6 ms at 4. Lifting this needs tags every rank can
#    compute independently and deterministically (e.g. hashed from the region id
#    plus the vertex and argument index) instead of a shared counter; only then
#    can a rank skip preparing a task it neither runs nor sources data for.
# 2. Multi-owner regions plan Phase 4 sequentially, not just MPI ones. Partitions
#    still carry worker/rank affinity, but they are planned in global topological
#    order on one shared `DataDepsState` (`use_shared_state` below). The parallel
#    per-partition path is correct only when every partition shares one memory
#    space, because `DataDepsState` keys its slot / ownership / currency
#    bookkeeping by memory *space* and cannot represent two partitions' distinct
#    slots for one chunk. Note that simply sharing one state behind one lock
#    would fix the correctness half and buy almost nothing: the measurements
#    above show this path's per-task cost is state bookkeeping, so a coarse lock
#    re-serializes exactly what it was meant to spread. Making it pay needs
#    either per-argument striped locking of the state, or the transfers to be the
#    thing being overlapped (which is the case for regions that do move data).
# 3. Planning is centralized on the calling process. Phase 1's aliasing is
#    genuinely distributed (`remotecall` per worker), but Phase 4 runs every
#    partition's `distribute_task!` locally. Workers never plan their own
#    partitions, so planning does not scale out with the cluster.
# 4. Phases 2 and 3 are single-threaded. Both are incremental and
#    order-dependent (interval-tree insertion; sequential owner/reader state),
#    so they resist naive parallelization. Cheap relative to Phases 1 and 4
#    today, but they become the ceiling once those scale.
# 5. A region's slots are allocated and freed every time it runs. An iterative
#    workload (a stencil loop, a solver) re-creates the same per-space buffers
#    each sweep, paying allocation, a populating transfer, an aliasing collective
#    under MPI, and a free task per buffer -- all for data whose contents the
#    region overwrites anyway (`generate_slot!` deliberately does not sync with
#    the owner). Reusing a slot across regions is safe for that reason, and would
#    remove most of MPI's planning cost for iterative code. It needs a cache
#    keyed on (origin chunk identity, destination space) whose entries die with
#    the origin chunk, plus an epilogue that does not free what it did not
#    allocate this time round.

struct HierarchicalTaskInfo
    arg_w::ArgumentWrapper
    readdep::Bool
    writedep::Bool
end

"""
    BatchedEnqueueQueue(inner, lock; limit=DATADEPS_BATCH_LIMIT[])

Buffers tasks locally and submits them to `inner` in batches of at most `limit`.

Submitting one task at a time costs a scheduler round-trip each; batching pays
that once per group. It also collapses the lock traffic, which matters because
every partition of the hierarchical path shares a single lock over the region's
queue -- with one acquisition per task the partitions spend most of their time
convoyed behind each other rather than preparing tasks in parallel.

`limit` trades that amortization against latency: buffered tasks cannot start
executing, so an unbounded batch would keep a partition's whole workload idle
until it finished planning, serializing planning against execution. A small
limit keeps the pipeline fed while still amortizing most of the per-submission
cost.

`flush_batch!` must additionally be called before anything outside this
partition can observe the buffered tasks (see `schedule_partition_full!`), since
a task's syncdeps must already be submitted when a dependent task is prepared.
"""
struct BatchedEnqueueQueue <: AbstractTaskQueue
    inner::AbstractTaskQueue
    lock::ReentrantLock
    pending::Vector{DTaskPair}
    limit::Int
end
BatchedEnqueueQueue(inner::AbstractTaskQueue, lock::ReentrantLock;
                    limit::Int=DATADEPS_BATCH_LIMIT[]) =
    BatchedEnqueueQueue(inner, lock, DTaskPair[], limit)
datadeps_managed_queue(q::BatchedEnqueueQueue) = datadeps_managed_queue(q.inner)
function enqueue!(beq::BatchedEnqueueQueue, pair::DTaskPair)
    push!(beq.pending, pair)
    length(beq.pending) >= beq.limit && flush_batch!(beq)
    return
end
function enqueue!(beq::BatchedEnqueueQueue, pairs::Vector{DTaskPair})
    append!(beq.pending, pairs)
    length(beq.pending) >= beq.limit && flush_batch!(beq)
    return
end
function flush_batch!(beq::BatchedEnqueueQueue)
    isempty(beq.pending) && return
    @lock beq.lock enqueue!(beq.inner, beq.pending)
    empty!(beq.pending)
    return
end

"""
    ConcurrentEnqueueQueue(inner, lock)

Submits each task as soon as it is prepared, holding `lock` only across
`inner`'s own shared bookkeeping rather than across submission itself.

This is what parallel per-partition planning (`schedule_partition_full!`) uses
instead of `BatchedEnqueueQueue`. Batching was there to collapse lock traffic,
because that path's partitions share one lock over the region's queue -- but the
lock was held across `enqueue!(inner, batch)`, i.e. across the actual scheduler
submission, so partitions still submitted strictly one at a time. Measured on a
3-D pencil FFT, `add_thunk` had `union == sum` (no two submissions ever
overlapping) in every configuration, at ~50% of wall; hierarchical planning
parallelized its own `datadeps_execute` 2.5x and then convoyed here.

Almost none of that lock is needed. Cross-partition ordering is enforced by the
`task_submitted` events in `schedule_partition_full!`, not by mutual exclusion,
and Dagger's eager submission path is already safe to call concurrently -- it is
what any user spawning from several threads does. The only genuinely shared
state is `WaitAllQueue`'s `tasks` vector, so that is all this locks.

Submitting 4000 independent tasks measures 14.9k tasks/s from one submitter
against 26.3k from four (saturating there), so this is worth ~1.76x on the
submission path. Dropping the batch also lets tasks start executing as soon as
they are prepared, rather than waiting for a batch of 16 to fill, and removes
the flush-before-`notify`/`fetch` obligations that batching imposed.

`BatchedEnqueueQueue` is still used by `schedule_partitions_sequential!`, where
a single planning thread submits and there is no concurrency to recover -- and
where, under uniform (MPI) execution, withholding submission until planning
finishes is a rank-uniformity requirement rather than an optimization.
"""
struct ConcurrentEnqueueQueue <: AbstractTaskQueue
    inner::AbstractTaskQueue
    lock::ReentrantLock
end
datadeps_managed_queue(q::ConcurrentEnqueueQueue) = datadeps_managed_queue(q.inner)
enqueue!(ceq::ConcurrentEnqueueQueue, pair::DTaskPair) =
    _enqueue_concurrent!(ceq.inner, ceq.lock, pair)
enqueue!(ceq::ConcurrentEnqueueQueue, pairs::Vector{DTaskPair}) =
    _enqueue_concurrent!(ceq.inner, ceq.lock, pairs)
# Nothing is ever buffered, so a flush has nothing to do.
flush_batch!(::ConcurrentEnqueueQueue) = nothing

# Whether `enqueue!` on this queue may be called from several threads at once.
#
# This is a whitelist, not a default: an unrecognized queue keeps the wide lock,
# since it may hold arbitrary shared state behind `enqueue!`. Getting this wrong
# in the permissive direction is a silent data race, so new queue types opt in
# deliberately.
#
# N.B. The queue reached here is whatever was ambient at `spawn_datadeps`
# (`wait_all_queue = get_options(:task_queue)`), which in practice is a
# `ContextQueue` -- *not* a `WaitAllQueue`, despite the variable's name. Both are
# handled below; dispatching on only one of them silently falls back to the wide
# lock and reintroduces exactly the serialization this queue exists to remove.
enqueue_concurrent_safe(::AbstractTaskQueue) = false
# Locks `ctx.lock` around its own `inflight`/`task_region` bookkeeping and then
# delegates outside it -- already precisely the discipline we want.
enqueue_concurrent_safe(::ContextQueue) = true
# Submits straight to the eager scheduler, which is what any user spawning from
# several threads already does.
enqueue_concurrent_safe(::DefaultTaskQueue) = true
# Safe exactly when whatever it wraps is; its own `tasks` vector is handled by
# the method below.
enqueue_concurrent_safe(q::WaitAllQueue) = enqueue_concurrent_safe(q.upper_queue)

function _enqueue_concurrent!(inner::AbstractTaskQueue, lk::ReentrantLock, pair)
    if enqueue_concurrent_safe(inner)
        enqueue!(inner, pair)
    else
        @lock lk enqueue!(inner, pair)
    end
    return
end
# `WaitAllQueue`'s `tasks` is a plain `Vector` shared by every partition, so that
# push needs the lock; the submission it wraps does not, and is the part worth
# overlapping.
function _enqueue_concurrent!(inner::WaitAllQueue, lk::ReentrantLock, pair::DTaskPair)
    @lock lk push!(inner.tasks, pair.task)
    _enqueue_concurrent!(inner.upper_queue, lk, pair)
    return
end
function _enqueue_concurrent!(inner::WaitAllQueue, lk::ReentrantLock, pairs::Vector{DTaskPair})
    @lock lk for pair in pairs
        push!(inner.tasks, pair.task)
    end
    _enqueue_concurrent!(inner.upper_queue, lk, pairs)
    return
end

"""
    AsyncEnqueueQueue(inner, lock; limit=DATADEPS_ASYNC_BATCH_LIMIT[])

`BatchedEnqueueQueue` that hands each full batch to a submitter task rather than
submitting it on the caller's thread.

Submission is about 40% of a region's per-task planning cost, and none of it
touches the planning state: it turns already-prepared specs into scheduler
thunks. Running it inline makes planning stop dead every `limit` tasks for work
that has nothing left to learn from the planner. Handing the batch off lets the
next batch be prepared while the previous one is submitted, which is worth
roughly that 40% whenever the caller has a spare thread.

Ordering is preserved (one submitter, FIFO channel), which the syncdeps
recorded during planning rely on. `flush_batch!` is a *synchronous* drain, so
the points that genuinely need a task to exist -- a value dependency's `fetch`,
and the end of the region -- still get it.

Under uniform execution (MPI) the flat planner does not use it: a rank's
submission can run collectives, and overlapping those with planning's own would
make the message order rank-dependent. The hierarchical planner streams regions
above `DATADEPS_UNIFORM_DEFER_MAX` tasks through it, which is safe because every
task's tag is fixed while it is planned, so submitting a prepared spec needs no
tag of its own (`test/mpi/streaming.jl` checks that the results agree).
"""
mutable struct AsyncEnqueueQueue <: AbstractTaskQueue
    const inner::AbstractTaskQueue
    const lock::ReentrantLock
    const pending::Vector{DTaskPair}
    const limit::Int
    # `Event`s are drain barriers: the submitter notifies one once everything
    # queued ahead of it has been submitted.
    const chan::Channel{Union{Vector{DTaskPair},Base.Event}}
    submitter::Union{Task,Nothing}
    # Set by the submitter, re-thrown on the planning task so a submission
    # failure surfaces as the region's error rather than a silent hang.
    @atomic failure::Any
end
datadeps_managed_queue(q::AsyncEnqueueQueue) = datadeps_managed_queue(q.inner)
function AsyncEnqueueQueue(inner::AbstractTaskQueue, lock::ReentrantLock;
                           limit::Int=DATADEPS_ASYNC_BATCH_LIMIT[])
    # At most one batch waits behind the active batch. put! deschedules the
    # planner under backpressure, so bounded storage does not starve submission.
    chan = Channel{Union{Vector{DTaskPair},Base.Event}}(1)
    queue = AsyncEnqueueQueue(inner, lock, DTaskPair[], limit, chan, nothing, nothing)
    queue.submitter = Threads.@spawn _async_submit_loop(queue)
    return queue
end
# Only the default queue promises that a vector has the same semantics as
# consecutive individual submissions. InOrderTaskQueue deliberately treats a
# vector as a parallel batch; custom queues may only implement the single form.
function _enqueue_async_batch!(inner::AbstractTaskQueue, pairs::Vector{DTaskPair})
    for pair in pairs
        enqueue!(inner, pair)
    end
    return
end
_enqueue_async_batch!(inner::DefaultTaskQueue, pairs::Vector{DTaskPair}) = enqueue!(inner, pairs)
function _enqueue_async_batch!(inner::WaitAllQueue, pairs::Vector{DTaskPair})
    for pair in pairs
        push!(inner.tasks, pair.task)
    end
    return _enqueue_async_batch!(inner.upper_queue, pairs)
end

function _async_submit_loop(queue::AsyncEnqueueQueue)
    for item in queue.chan
        # Nothing in here may escape: this task is the only thing that notifies
        # the drain barriers, so dying on an error would hang the planner instead
        # of reporting to it. Record the failure and keep draining; whoever waits
        # next re-throws it.
        try
            if item isa Base.Event
                notify(item)
            else
                @lock queue.lock _enqueue_async_batch!(queue.inner, item)
            end
        catch err
            (@atomic :monotonic queue.failure) === nothing &&
                (@atomic :release queue.failure = err)
            item isa Base.Event && notify(item)
        end
    end
    return
end
function _async_check_failure(queue::AsyncEnqueueQueue)
    failure = @atomic :acquire queue.failure
    failure === nothing || throw(failure)
    return
end
function enqueue!(aeq::AsyncEnqueueQueue, pair::DTaskPair)
    push!(aeq.pending, pair)
    length(aeq.pending) >= aeq.limit && _async_hand_off!(aeq)
    return
end
function enqueue!(aeq::AsyncEnqueueQueue, pairs::Vector{DTaskPair})
    append!(aeq.pending, pairs)
    length(aeq.pending) >= aeq.limit && _async_hand_off!(aeq)
    return
end
function _async_hand_off!(aeq::AsyncEnqueueQueue)
    _async_check_failure(aeq)
    isempty(aeq.pending) && return
    # A fresh vector, since the submitter reads this one after we return.
    put!(aeq.chan, copy(aeq.pending))
    empty!(aeq.pending)
    return
end
function flush_batch!(aeq::AsyncEnqueueQueue)
    _async_hand_off!(aeq)
    drained = Base.Event()
    put!(aeq.chan, drained)
    wait(drained)
    _async_check_failure(aeq)
    return
end
"Stop the submitter task and wait for it to finish draining."
function close_submitter!(aeq::AsyncEnqueueQueue)
    try
        flush_batch!(aeq)
    finally
        close(aeq.chan)
        wait(aeq.submitter)
    end
    _async_check_failure(aeq)
    return
end
close_submitter!(::AbstractTaskQueue) = nothing

"`flush_batch!` for queues that may or may not batch."
maybe_flush_batch!(beq::BatchedEnqueueQueue) = flush_batch!(beq)
maybe_flush_batch!(aeq::AsyncEnqueueQueue) = flush_batch!(aeq)
maybe_flush_batch!(::AbstractTaskQueue) = nothing

# Always drain accepted submissions, including when the final flush fails.
function finish_submitter!(queue::AbstractTaskQueue)
    try
        @hier_phase flush maybe_flush_batch!(queue)
    finally
        @hier_phase close close_submitter!(queue)
    end
end

"""Maximum tasks buffered by a synchronous submitter.

Keep this small enough to start short regions before planning reaches their
end; Krylov's vector operations are commonly only one or two batches long.
Submission blocks planning here, so a large batch serializes planning against
execution."""
const DATADEPS_BATCH_LIMIT = Ref(4)

"""Maximum tasks buffered by an asynchronous submitter.

Submitting one task at a time makes the scheduler round-trip about 40% of this
path's per-task planning cost; batching measurably stops paying off past ~16 (a
256-task region over 4 workers plans at 69 us/task unbatched, 55 at 16, 53.5
unbounded). The submitter overlaps that cost with planning, so it can use the
larger batch without serializing planning against execution."""
const DATADEPS_ASYNC_BATCH_LIMIT = Ref(16)

"""
Whether uniform (SPMD) planning withholds a region's tasks until it has finished
planning them (see `schedule_partitions_sequential!`). For A/B measurement; the
unbuffered behaviour serializes execution across ranks.
"""
const DATADEPS_UNIFORM_DEFER = Ref(true)

"""
Largest region (in tasks) whose submission uniform planning still withholds
until it is fully planned (see `schedule_partitions_sequential!`); a larger
region is streamed through the asynchronous submitter, which overlaps planning
with execution. Small regions (stencil sweeps, tens of tasks) stay deferred,
which is what the limit exists for.
"""
const DATADEPS_UNIFORM_DEFER_MAX = 512

"""
How many tasks uniform (SPMD) planning places ahead so that the aliasing info of
their remote slots is exchanged in one batch (`schedule_slot_window!`); 1 turns
it off.

Each remote slot's aliasing info is only known to the rank that owns the slot,
and every rank needs it, so asking for it per slot makes planning a chain of
blocking rendezvous (about 500 per 8192^2 / 256^2-tile Cholesky, 0.7 s of the
planning thread at 2 ranks x 32 threads, where a rendezvous costs 1.4 ms while
the peers compute).
"""
const DATADEPS_SLOT_WINDOW = 128

### Planning instrumentation ###
#
# Where a region's planning time went, per phase and per section of
# `distribute_task!`, recorded once per region (flat or hierarchical) while timing
# is on: `Dagger.with_datadeps_timing(f)` for one call, `Dagger.datadeps_timing!`
# for the session, or `JULIA_DAGGER_HIER_TIMING=1` at load time. Planning cost
# is the thing that limits datadeps at scale -- especially under MPI, where every
# rank replays the whole plan -- and it is hard to attribute from a profile,
# because the expensive parts are blocking waits inside communication rather than
# hot loops.
#
# Built on TimespanLogging's typed categories (`LogHierPhase`/`LogHierSlot`/
# `LogHierAinfo` in `logging-categories.jl`) with bounded, region-owned storage.
# Captures are independent of scheduler logging: ordinary log collection cannot
# consume a planner's events, and `disable_logging!` does not disable timings.
# Planning tasks inherit their region's buffer through ScopedValues.

const HIER_TIMING = Ref(false)
"Whether `HIER_TIMING` also logs each region's report (vs. only recording it)."
const HIER_TIMING_REPORT = Ref(true)
# Captures inherit dynamically but collect only while their invocation is active.
# Overlapping callers never save/restore each
# other's process-wide policy. The counter avoids a scope lookup while off.
mutable struct HierTimingCapture
    const stats::Vector{NamedTuple}
    @atomic active::Bool
    const report::Bool
end
function has_active_hier_capture(scopes)
    for capture in scopes
        (@atomic capture.active) && return true
    end
    return false
end
const HIER_TIMING_SCOPES = ScopedValue{Tuple}(())
const HIER_TIMING_SCOPE_COUNT = Threads.Atomic{Int}(0)
const HierPhaseEvents = Vector{TimespanLogging.event_type(LogHierPhase)}
const HierSlotEvents = Vector{TimespanLogging.event_type(LogHierSlot)}
const HierAinfoEvents = Vector{TimespanLogging.event_type(LogHierAinfo)}
const HierSectionEvents = Vector{TimespanLogging.event_type(LogHierSection)}

# A planner owns its typed event buffers, including events emitted by its child
# planning tasks. Ordinary log consumers cannot steal these events, and a failed
# planner simply drops its own buffers instead of contaminating the next report.
mutable struct HierTimingRegion
    const lock::ReentrantLock
    const phase::HierPhaseEvents
    const slot::HierSlotEvents
    const ainfo::HierAinfoEvents
    const section::HierSectionEvents
    const limits::NamedTuple{(:phase, :slot, :ainfo, :section),NTuple{4,Int}}
    dropped_events::Int
    const report::Bool
    const captures::Tuple
end
function HierTimingRegion(; event_limit::Union{Int,Nothing}=nothing, report::Bool=hier_timing_report())
    limit(C) = event_limit === nothing ?
        TimespanLogging.CHUNK_CAPACITY * (TimespanLogging.max_chunks(C) + 1) : event_limit
    limits = (;phase=limit(LogHierPhase), slot=limit(LogHierSlot),
              ainfo=limit(LogHierAinfo), section=limit(LogHierSection))
    return HierTimingRegion(ReentrantLock(), HierPhaseEvents(), HierSlotEvents(),
                            HierAinfoEvents(), HierSectionEvents(), limits, 0, report, HIER_TIMING_SCOPES[])
end
const HIER_TIMING_REGION = ScopedValue{Union{HierTimingRegion,Nothing}}(nothing)
# ScopedValue lookup boxes a wrapper on current Julia. Cache it once per
# planning task; explicit region entry/restoration also covers reused tasks.
const HIER_TIMING_REGION_CACHE = TaskLocalValue{Union{HierTimingRegion,Nothing}}(() -> HIER_TIMING_REGION[])
@inline hier_timing_region() = HIER_TIMING_REGION_CACHE[]::Union{HierTimingRegion,Nothing}
function with_hier_timing_region(f::F, region::HierTimingRegion) where F
    previous = hier_timing_region()
    HIER_TIMING_REGION_CACHE[] = region
    try
        return with(f, HIER_TIMING_REGION => region)
    finally
        HIER_TIMING_REGION_CACHE[] = previous
    end
end
const HIER_TIMING_REGION_COUNT = Threads.Atomic{Int}(0)

@inline hier_timing_enabled() = HIER_TIMING[] ||
    ((HIER_TIMING_SCOPE_COUNT[] > 0 || HIER_TIMING_REGION_COUNT[] > 0) &&
     (hier_timing_region() !== nothing || has_active_hier_capture(HIER_TIMING_SCOPES[])))

for (C, field) in ((LogHierPhase, :phase), (LogHierSlot, :slot),
                   (LogHierAinfo, :ainfo), (LogHierSection, :section))
    @eval hier_buffer(region::HierTimingRegion, ::Type{$C}) = getfield(region, $(QuoteNode(field)))
    @eval hier_limit(region::HierTimingRegion, ::Type{$C}) = getfield(region.limits, $(QuoteNode(field)))
end
function record_hier_event!(region::HierTimingRegion, ::Type{C}, phase::UInt8, id, data) where C
    buffer = hier_buffer(region, C)
    @lock region.lock begin
        if length(buffer) >= hier_limit(region, C)
            region.dropped_events += 1
            return nothing
        end
        E = eltype(buffer)
        push!(buffer, E(phase, time_ns(), id, data))
    end
    return nothing
end
function hier_events(::Type{C}) where C
    region = hier_timing_region()
    region === nothing && return TimespanLogging.steal_typed(C)
    # Planning children have joined before the report is built.
    return sort!(hier_buffer(region, C); by=ev -> ev.timestamp)
end

@inline function distribute_timed_region!(queue, hierarchical::Bool, ddctx::DataDepsContext)
    hier_timing_enabled() || return _plan_datadeps_region!(queue, hierarchical, ddctx)
    region = HierTimingRegion()
    Threads.atomic_add!(HIER_TIMING_REGION_COUNT, 1)
    try
        return with_hier_timing_region(region) do
            _plan_datadeps_region!(queue, hierarchical, ddctx)
        end
    finally
        Threads.atomic_sub!(HIER_TIMING_REGION_COUNT, 1)
    end
end
function hier_timing_report()
    scopes = HIER_TIMING_SCOPES[]
    for idx in length(scopes):-1:1
        capture = scopes[idx]
        (@atomic capture.active) && return capture.report
    end
    return HIER_TIMING_REPORT[]
end

"Record `id`/`data` under category `C` when `HIER_TIMING[]` is set."
@inline function hier_log!(::Type{C}, phase::UInt8, id, data) where C <: TimespanLogging.LogCategory
    (HIER_TIMING[] || HIER_TIMING_SCOPE_COUNT[] > 0 || HIER_TIMING_REGION_COUNT[] > 0) || return nothing
    region = hier_timing_region()
    if region !== nothing
        record_hier_event!(region, C, phase, id, data)
    elseif HIER_TIMING[] || has_active_hier_capture(HIER_TIMING_SCOPES[])
        TimespanLogging._emit(C, phase, id, data)
    end
    return nothing
end

"Time `ex` as phase `field` of the enclosing region's `HIER_TIMING` report."
macro hier_phase(field, ex)
    id = :(LogHierPhaseId($(QuoteNode(field))))
    quote
        hier_log!(LogHierPhase, 0x00, $id, nothing)
        local _res = $(esc(ex))
        hier_log!(LogHierPhase, 0x01, $id, nothing)
        _res
    end
end

"Pair phase events by planning task, including interleaved partition phases, into total ns per phase."
function _hier_phase_ns(events)
    open = Dict{Tuple{Symbol,UInt},UInt64}()
    ns = Dict{Symbol,UInt64}()
    for ev in events
        phase = ev.id.phase
        key = (phase, ev.id.task)
        if ev.phase == 0x00
            open[key] = ev.timestamp
        else
            ns[phase] = get(ns, phase, UInt64(0)) + (ev.timestamp - pop!(open, key, ev.timestamp))
        end
    end
    return ns
end

"Stats for the most recently planned region, for programmatic inspection."
const LAST_HIER_STATS = Ref{Union{NamedTuple,Nothing}}(nothing)
const HIER_STATS_LOCK = ReentrantLock()

# The sections of `distribute_task!` timed by `hier_section!`, in order
const HIER_SECTIONS = (:schedule, :scope, :populate, :history, :copy_to, :syncdeps, :spec_enqueue, :track)

"""
    report_hier_stats(ntasks, nargs, npartitions; planner=:hierarchical)

Read this region's private typed `LogHier*` events,
print a breakdown (unless `HIER_TIMING_REPORT[]` is false), and record it in
`LAST_HIER_STATS[]` (and in every `with_datadeps_timing` call in progress) for
programmatic inspection. No-op unless timing is enabled in the current scope
or session. Called at the end of every
region, flat (`planner=:flat`) or hierarchical, so a region's events never end up
in the next region's report.
"""
function report_hier_stats(ntasks::Int, nargs::Int, npartitions::Int; planner::Symbol=:hierarchical)
    hier_timing_enabled() || return nothing

    phase_ns = _hier_phase_ns(hier_events(LogHierPhase))
    ns(phase) = get(phase_ns, phase, UInt64(0))

    slot_ns = UInt64(0); slot_count = 0
    moved_ns = UInt64(0); moved_count = 0
    samespace_ns = UInt64(0); samespace_count = 0
    reused_ns = UInt64(0); reused_count = 0
    # Per-event durations (ns), for distribution rather than just totals.
    slot_samples = Dict{Symbol,Vector{UInt64}}()
    for ev in hier_events(LogHierSlot)
        kind, d = ev.id.kind, ev.data
        push!(get!(Vector{UInt64}, slot_samples, kind), d)
        if kind === :total
            slot_ns += d; slot_count += 1
        elseif kind === :moved
            moved_ns += d; moved_count += 1
        elseif kind === :samespace
            samespace_ns += d; samespace_count += 1
        elseif kind === :reused
            reused_ns += d; reused_count += 1
        end
    end

    ainfo_ns = UInt64(0); ainfo_count = 0
    ainfo_samples = UInt64[]
    for ev in hier_events(LogHierAinfo)
        this_ns, this_count = ev.data
        ainfo_ns += this_ns; ainfo_count += this_count
        push!(ainfo_samples, this_ns)
    end
    slot_samples[:ainfo] = ainfo_samples

    # Per-section totals of `distribute_task!`; one `:schedule` event per planned task
    section_ns = Dict{Symbol,UInt64}()
    section_tasks = 0
    for ev in hier_events(LogHierSection)
        section = ev.id.section
        section_ns[section] = get(section_ns, section, UInt64(0)) + ev.data
        section === :schedule && (section_tasks += 1)
    end
    sections = NamedTuple{HIER_SECTIONS}(map(s -> get(section_ns, s, UInt64(0)), HIER_SECTIONS))

    region = hier_timing_region()
    dropped_events = region === nothing ? 0 : region.dropped_events
    complete = iszero(dropped_events)
    stats = (;planner, ntasks, nargs, npartitions, complete, dropped_events,
             prescan_ns=ns(:prescan), aliasing_ns=ns(:aliasing), dag_ns=ns(:dag),
             partition_ns=ns(:partition), schedule_ns=ns(:schedule), epilogue_ns=ns(:epilogue),
             flush_ns=ns(:flush), close_ns=ns(:close), sections, section_tasks,
             slot_ns, slot_count, moved_ns, moved_count, samespace_ns, samespace_count,
             reused_ns, reused_count,
             ainfo_ns, ainfo_count, samples=slot_samples)
    lock(HIER_STATS_LOCK) do
        LAST_HIER_STATS[] = stats
        for capture in (region === nothing ? HIER_TIMING_SCOPES[] : region.captures)
            (@atomic capture.active) && push!(capture.stats, stats)
        end
    end
    complete || @warn "Datadeps planning timing is incomplete: event buffers reached their limits" dropped_events
    (region === nothing ? hier_timing_report() : region.report) && _print_hier_stats(stats)
    return stats
end

function _print_hier_stats(stats)
    ms(x) = round(x / 1e6; digits=2)
    us(x) = round(x / 1e3; digits=1)
    if stats.planner === :flat
        total = stats.schedule_ns + stats.epilogue_ns
        head = """
        datadeps plan (flat): $(stats.ntasks) tasks, $(stats.nargs) args, $(ms(total)) ms total
          schedule          $(ms(stats.schedule_ns)) ms  ($(stats.slot_count) slots, $(ms(stats.slot_ns)) ms, of which $(stats.moved_count) moved data in $(ms(stats.moved_ns)) ms)
          epilogue          $(ms(stats.epilogue_ns)) ms"""
    else
        total = stats.prescan_ns + stats.aliasing_ns + stats.dag_ns +
                stats.partition_ns + stats.schedule_ns + stats.epilogue_ns
        head = """
        datadeps plan: $(stats.ntasks) tasks, $(stats.nargs) args, $(stats.npartitions) partitions, $(ms(total)) ms total
          phase 1 prescan   $(ms(stats.prescan_ns)) ms
          phase 1 aliasing  $(ms(stats.aliasing_ns)) ms  ($(stats.ainfo_count) ainfos, $(ms(stats.ainfo_ns)) ms in aliasing())
          phase 2 dag       $(ms(stats.dag_ns)) ms
          phase 3 partition $(ms(stats.partition_ns)) ms
          phase 4 schedule  $(ms(stats.schedule_ns)) ms  ($(stats.slot_count) slots, $(ms(stats.slot_ns)) ms, of which $(stats.moved_count) moved data in $(ms(stats.moved_ns)) ms, $(stats.samespace_count) of those within one space in $(ms(stats.samespace_ns)) ms; $(stats.reused_count) reused in $(ms(stats.reused_ns)) ms)
          epilogue          $(ms(stats.epilogue_ns)) ms"""
    end
    n = max(stats.section_tasks, 1)
    per_task = join(("$(s) $(us(getfield(stats.sections, s) / n)) us" for s in HIER_SECTIONS), ", ")
    tail = "\n  per task ($(stats.section_tasks) tasks): " * per_task
    if stats.flush_ns + stats.close_ns > 0
        tail *= "\n  final flush $(ms(stats.flush_ns)) ms, close_submitter! (waits for the submitter) $(ms(stats.close_ns)) ms"
    end
    stats.complete || (tail *= "\n  incomplete: $(stats.dropped_events) timing events dropped")
    @info head * tail
    return nothing
end

"""
    Dagger.datadeps_timing!(on::Bool=true; report::Bool=true) -> Bool

Turn the timing of Datadeps planning on or off for this process. While it is on,
every region records where its planning time went (per phase, and per section of
the per-task planning step; see [`Dagger.last_datadeps_timing`](@ref)) and, with
`report=true`, logs a breakdown once per region. Off by default; for a single call,
see [`Dagger.with_datadeps_timing`](@ref). The switch is process-wide, so regions
planned concurrently by other tasks are timed too. Each region owns its events,
independently of scheduler log collection.
"""
function datadeps_timing!(on::Bool=true; report::Bool=true)
    lock(HIER_STATS_LOCK) do
        HIER_TIMING_REPORT[] = report
        HIER_TIMING[] = on
    end
    return on
end

"""
    Dagger.last_datadeps_timing() -> Union{NamedTuple,Nothing}

The planning timings of the most recently planned Datadeps region, recorded while
timing was on (see [`Dagger.datadeps_timing!`](@ref)), or `nothing`. Times are in
nanoseconds; `sections` holds the per-section totals of the per-task planning step
over `section_tasks` tasks. `complete` is false if the bounded event buffers
overflowed; `dropped_events` counts omitted events. An incomplete report always
emits a warning, including when `report=false`.
"""
last_datadeps_timing() = lock(() -> LAST_HIER_STATS[], HIER_STATS_LOCK)

"""
    Dagger.with_datadeps_timing(f; report::Bool=false) -> Vector{NamedTuple}

Call `f()` with Datadeps planning timing on and return the timings of every region
planned during the call, in order (one `NamedTuple` per region, as described for
[`Dagger.last_datadeps_timing`](@ref)). The process-wide setting is left unchanged. Nested captures also receive their inner regions; independent concurrent captures collect their own regions.
Only reports published before `f()` returns enter the capture; escaped user tasks
cannot append to the returned vector. With `report=true`, each region's
breakdown is also logged.

```julia
timings = Dagger.with_datadeps_timing() do
    Dagger.spawn_datadeps() do
        Dagger.@spawn copyto!(InOut(A), In(B))
    end
end
timings[1].sections.copy_to   # ns spent preparing copies, summed over the region's tasks
```
"""
function with_datadeps_timing(f; report::Bool=false)
    collected = NamedTuple[]
    capture = HierTimingCapture(collected, true, report)
    captures = (HIER_TIMING_SCOPES[]..., capture)
    Threads.atomic_add!(HIER_TIMING_SCOPE_COUNT, 1)
    try
        with(f, HIER_TIMING_SCOPES => captures)
    finally
        # Serialize closing with publication: the returned vector never changes
        # after this call returns, even if user tasks escape its dynamic scope.
        lock(HIER_STATS_LOCK) do
            @atomic capture.active = false
        end
        Threads.atomic_sub!(HIER_TIMING_SCOPE_COUNT, 1)
    end
    return collected
end

struct HierarchicalTaskMeta
    pair::DTaskPair
    # Wrapped argument identity for the task's first aliasing arg. Under MPI
    # this may be a raw `ChunkView` (kept unwrapped by `datadeps_arg_wrap`).
    arg_chunk::Any
    may_alias::Bool
    inplace_move::Bool
    deps::Vector{HierarchicalTaskInfo}
    # Indices of same-region producer tasks whose results are passed as
    # arguments (e.g. `In(t1)`). These cannot be `fetch`'d during the
    # pre-scan because they are not launched yet; they become hard DAG edges.
    value_deps::Vector{Int}
    # An unresolved mutable result can overlap any argument in the region.
    # These effects supplement the known spans until distribute_task! resolves it.
    unresolved_read::Bool
    unresolved_write::Bool
end

### Cross-partition chunk ownership ###
#
# !!! DEAD CODE (unreachable as of the `use_shared_state` gate below) !!!
#
# Everything in this section -- `ChunkOwnership`, `SharedChunkRegistry`,
# `build_shared_chunk_registry`, `is_shared_chunk`, `_sync_incoming_ownership!`,
# `_commit_ownership!`, and the `ownership=` path they drive in
# `distribute_task!` -- only runs on the parallel per-partition path. That path
# is now taken only when every processor shares a single memory space, and
# `build_shared_chunk_registry` returns `nothing` unless partitions span two or
# more spaces. The two conditions are mutually exclusive, so `registry` is
# always `nothing` wherever it is consulted.
#
# It is retained (rather than deleted) because it is the scaffolding for the
# follow-up that re-enables parallel planning across memory spaces. Note that it
# was *not* sufficient on its own: it patches ownership hand-off but not the
# space-keyed currency tracking (`arg_current` / `arg_owner` / per-space slots),
# which is what actually breaks. It also keys on the argument object, so a
# `ChunkView` and the `Chunk` it views are tracked separately and their sharing
# is missed.
#
# A third area needs re-checking, in the free loop rather than in planning.
# `_hierarchical_copy_from_and_free!` walks one partition's object cache at a
# time and derives each buffer's free syncdeps from *that* partition's
# `ainfos_owner` / `ainfos_readers` / `ainfos_lookup`. That is exact today only
# because a buffer is reachable solely from the partition whose cache allocated
# it: every partition builds its own slots through its own
# `AliasedObjectCacheStore`, and the one mechanism that hands a slot across a
# partition boundary is `_sync_incoming_ownership!` below, which never runs.
# Re-enable it and a consumer partition's boundary copy-to reads `owner_slot`, a
# buffer living in the *producer's* cache and absent from the consumer's, so
# per-partition tracking alone cannot see that reader. (The `freed` dedup does
# not help: the buffer is in exactly one cache, so there is nothing to
# deduplicate.)
#
# The free loop already anticipates this by also syncing on `entry.owner_task`,
# the chunk's final global writer, which transitively covers every reader that
# is an ancestor of it -- each cross-partition hand-off makes the consumer's
# copy-to wait on the producer, and the next writer waits on that copy. What
# that argument does not obviously reach is a consumer partition that only
# *reads* the chunk and never commits ownership: its boundary copy-to is not an
# ancestor of the final writer, so nothing orders it against the free. Confirm
# that case (or extend the syncdeps to every partition the registry entry
# names) before flipping the gate.
#
# Anyone reviving this must settle all three before flipping the gate.
#
# Each partition schedules with its own `DataDepsState`, so `arg_owner` /
# `arg_history` / physical slots are per-partition. When a backing chunk is
# written by tasks in >=2 partitions that live in *different* memory spaces,
# each partition would otherwise copy that chunk from its origin, write its own
# sub-range, and record itself as owner -- the physical copies then diverge and
# the final copy-back keeps only one, silently losing the others' writes.
#
# The registry below carries the single authoritative version ("ownership") of
# each such shared chunk across partition boundaries. It is deadlock-free by
# construction: a single lock (never per-argument locks acquired in different
# orders) plus the global DAG ordering -- a consumer partition always `wait`s on
# its cross-partition predecessor's `task_submitted` event before scheduling, so
# the producer's ownership commit is always visible before the consumer reads it.
# The lock only provides memory-safety for concurrent access to *different*
# chunks; per-chunk correctness comes from the DAG order.
"Authoritative, cross-partition ownership state for a single shared backing chunk."
mutable struct ChunkOwnership
    owner_space::MemorySpace              # space holding the current version
    owner_slot::Any                       # physical slot chunk in `owner_space`
    owner_task::Union{DTask,Nothing}      # producer of the current version (nothing => origin data)
    owner_state::Union{DataDepsState,Nothing} # owning partition's state (for copy-back)
    const origin_space::MemorySpace       # the chunk's home space
end

struct SharedChunkRegistry
    entries::IdDict{Any,ChunkOwnership}   # backing chunk (identity) => ownership
    lock::ReentrantLock
end
SharedChunkRegistry() = SharedChunkRegistry(IdDict{Any,ChunkOwnership}(), ReentrantLock())

is_shared_chunk(::Nothing, @nospecialize(chunk)) = false
is_shared_chunk(reg::SharedChunkRegistry, @nospecialize(chunk)) = haskey(reg.entries, chunk)

"""
    build_shared_chunk_registry(task_metas, vertex_to_partition, partition_space) -> SharedChunkRegistry or nothing

Detects backing chunks accessed by partitions spanning >=2 distinct memory
spaces (the only case that can split-brain) and returns a registry seeded with
origin ownership for each. Returns `nothing` when all partitions share a single
space (e.g. single-worker), so the fast path is entirely unchanged there.
"""
function build_shared_chunk_registry(task_metas::Vector{HierarchicalTaskMeta},
                                     vertex_to_partition::Vector{Int},
                                     partition_space::Vector{<:MemorySpace})
    length(unique(partition_space)) <= 1 && return nothing

    chunk_spaces = IdDict{Any,Set{MemorySpace}}()
    chunk_origin = IdDict{Any,MemorySpace}()
    for v in eachindex(task_metas)
        pspace = partition_space[vertex_to_partition[v]]
        for dep in task_metas[v].deps
            chunk = dep.arg_w.arg
            push!(get!(()->Set{MemorySpace}(), chunk_spaces, chunk), pspace)
            haskey(chunk_origin, chunk) || (chunk_origin[chunk] = memory_space(chunk))
        end
    end

    reg = SharedChunkRegistry()
    for (chunk, spaces) in chunk_spaces
        length(spaces) >= 2 || continue
        origin = chunk_origin[chunk]
        reg.entries[chunk] = ChunkOwnership(origin, chunk, nothing, nothing, origin)
    end
    isempty(reg.entries) && return nothing
    return reg
end

"""
    _sync_incoming_ownership!(state, registry, our_space, task_arg_ws, write_num)

Before a task's copy-to phase, for each shared backing-chunk argument whose
globally-current owner (per `registry`) lives in a space other than `our_space`,
seed this partition's `state` so the existing copy-to machinery pulls a fresh
whole-chunk copy from the true owner (with a syncdep on the producing task). A
no-op for private chunks or when we already hold the authoritative version.
"""
function _sync_incoming_ownership!(state::DataDepsState, registry::SharedChunkRegistry,
                                   our_space::MemorySpace, task_arg_ws::Vector{TaskArgInfo}, write_num::Int)
    deps_vec = state.scratch_deps
    for arg_ws in task_arg_ws
        (arg_ws.may_alias && arg_ws.inplace_move) || continue
        chunk = arg_ws.arg
        entry = get(registry.entries, chunk, nothing)
        entry === nothing && continue

        owner_space, owner_slot, owner_task = @lock registry.lock begin
            (entry.owner_space, entry.owner_slot, entry.owner_task)
        end
        owner_space == our_space && continue # we already hold the authoritative copy

        # Register the owner's physical slot so slot/aliasing lookups in this
        # partition reuse it (rather than generating a fresh, stale copy).
        dest_args = get!(IdDict{Any,Any}, state.remote_args, owner_space)
        if !haskey(dest_args, chunk)
            dest_args[chunk] = owner_slot
            state.remote_arg_to_original[owner_slot] = chunk
        end

        for di in arg_deps_range(arg_ws)
            dep = deps_vec[di]
            arg_w = dep.arg_w
            # Point ownership at the owner space and clear any locally-merged
            # history, so `compute_remainder_for_arg!` takes the `FullCopy`
            # (whole-chunk) path from the owner rather than a partial remainder.
            state.arg_owner[arg_w] = owner_space
            haskey(state.arg_history, arg_w) && empty!(state.arg_history[arg_w])
            src_ainfo = aliasing!(state, owner_space, arg_w)
            if owner_task !== nothing
                # Make the ensuing copy-to (via `get_read_deps!`) wait on the
                # producer, so we never copy the owner slot before it is written.
                state.ainfos_owner[src_ainfo] = owner_task => (write_num - 1)
            end
        end
    end
    return
end

"""
    _commit_ownership!(state, registry, our_space, task, task_arg_ws)

After a task is recorded as a writer, publish it as the new authoritative owner
of each shared backing chunk it writes, so subsequent cross-partition consumers
pull from here. Ordering (and thus visibility) is guaranteed by the DAG's
`task_submitted` handshake; the lock only guards concurrent commits for other
chunks.
"""
function _commit_ownership!(state::DataDepsState, registry::SharedChunkRegistry,
                            our_space::MemorySpace, task::DTask, task_arg_ws::Vector{TaskArgInfo})
    deps_vec = state.scratch_deps
    for arg_ws in task_arg_ws
        (arg_ws.may_alias && arg_ws.inplace_move) || continue
        chunk = arg_ws.arg
        entry = get(registry.entries, chunk, nothing)
        entry === nothing && continue

        any(di->deps_vec[di].writedep, arg_deps_range(arg_ws)) || continue

        dest_args = get(state.remote_args, our_space, nothing)
        slot = dest_args === nothing ? nothing : get(dest_args, chunk, nothing)
        @lock registry.lock begin
            entry.owner_space = our_space
            slot !== nothing && (entry.owner_slot = slot)
            entry.owner_task = task
            entry.owner_state = state
        end
    end
    return
end

# Below this many tasks, the fixed costs of spawning threads and merging
# per-thread results outweigh the benefit of parallelizing the pre-scan.
const COLLECT_ALIASED_ARGS_MIN_CHUNK = 256

# Thread-safe "get or compute" against a shared `IdDict` cache. The
# expensive computation (`f`) is performed outside of the lock so that
# multiple threads can make progress on distinct keys concurrently; if two
# threads race on the same key, the loser's result is simply discarded (the
# corresponding `Chunk`/Bool is cheap to let the GC reclaim) so that every
# thread agrees on a single canonical value (e.g. `Chunk`) per raw argument.
@inline function _cached_get!(f, cache::IdDict{Any,V}, cache_lock::Union{ReentrantLock,Nothing}, key) where V
    if cache_lock === nothing
        return get!(f, cache, key)
    end
    @lock cache_lock begin
        haskey(cache, key) && return cache[key]::V
    end
    result = f()::V
    @lock cache_lock begin
        return get!(cache, key, result)::V
    end
end

"""
    collect_aliased_args(seen_tasks) -> (task_metas, unique_arg_ws)

Pre-scans all tasks to collect per-task dependency metadata and the set of
unique `ArgumentWrapper`s that need aliasing analysis. This mirrors the logic
in `populate_task_info!` but only inspects arguments without modifying any
scheduling state.

For large batches of tasks (the common case for e.g. panel-factorization
algorithms which submit many small tasks per `spawn_datadeps` region), the
pre-scan itself (not just the aliasing computation in
`build_aliasing_parallel`) can dominate scheduling time, since it touches
every argument of every task. This is parallelized across threads: each
thread scans a contiguous range of `seen_tasks` into its own disjoint slice
of `task_metas` and its own local `unique_arg_ws` map (merged at the end),
while sharing (lock-protected) caches for `Chunk`-wrapping and
`supports_inplace_move`, ensuring a single canonical `Chunk` identity per
raw argument regardless of which thread first observes it.
"""
function collect_aliased_args(seen_tasks::Vector{DTaskPair})
    n = length(seen_tasks)
    task_metas = Vector{HierarchicalTaskMeta}(undef, n)
    n == 0 && return task_metas, Dict{ArgumentWrapper,ArgumentWrapper}()

    # Map in-region tasks to vertex indices so we can record value deps
    # without fetching unlaunched DTasks during the pre-scan.
    task_to_idx = IdDict{DTask,Int}()
    for (i, pair) in enumerate(seen_tasks)
        task_to_idx[pair.task] = i
    end

    supports_cache = IdDict{Any,Bool}()
    # Values are Chunks, or raw remote handles kept by `datadeps_arg_wrap`
    # (e.g. ChunkView under MPI).
    raw_arg_cache = IdDict{Any,Any}()

    # Under uniform execution (MPI), `tochunk` / `MPIRefID` allocation must stay
    # sequential on the root task, and spawned threads would not inherit the
    # TaskLocalValue acceleration (falling back to Distributed → DRef chunks).
    # PERF(hier-1): this serializes all of Phase 1 under MPI. Parallelizing it
    # requires a rank-deterministic ID allocation scheme (e.g. per-chunk reserved
    # ID ranges), not just dropping the `uniform_execution()` guard.
    nchunks = if uniform_execution() || Threads.nthreads() <= 1
        1
    else
        min(Threads.nthreads(), cld(n, COLLECT_ALIASED_ARGS_MIN_CHUNK))
    end

    if nchunks <= 1
        unique_arg_ws = Dict{ArgumentWrapper, ArgumentWrapper}()
        _collect_aliased_args_range!(task_metas, unique_arg_ws, seen_tasks, 1:n,
                                      supports_cache, raw_arg_cache, nothing, task_to_idx)
        return task_metas, unique_arg_ws
    end

    cache_lock = ReentrantLock()
    chunk_size = cld(n, nchunks)
    starts = collect(1:chunk_size:n)
    per_chunk_arg_ws = Vector{Dict{ArgumentWrapper,ArgumentWrapper}}(undef, length(starts))
    # Propagate the caller's acceleration into each worker thread; TaskLocalValue
    # does not inherit across `Threads.@spawn`.
    parent_accel = current_acceleration()

    @sync for (ci, start) in enumerate(starts)
        range = start:min(start+chunk_size-1, n)
        Threads.@spawn begin
            set_task_acceleration!(parent_accel)
            local_arg_ws = Dict{ArgumentWrapper,ArgumentWrapper}()
            _collect_aliased_args_range!(task_metas, local_arg_ws, seen_tasks, range,
                                          supports_cache, raw_arg_cache, cache_lock, task_to_idx)
            per_chunk_arg_ws[ci] = local_arg_ws
        end
    end

    unique_arg_ws = per_chunk_arg_ws[1]
    for ci in 2:length(per_chunk_arg_ws)
        merge!(unique_arg_ws, per_chunk_arg_ws[ci])
    end

    return task_metas, unique_arg_ws
end

function _collect_aliased_args_range!(task_metas::Vector{HierarchicalTaskMeta},
                                      unique_arg_ws::Dict{ArgumentWrapper,ArgumentWrapper},
                                      seen_tasks::Vector{DTaskPair},
                                      range::UnitRange{Int},
                                      supports_cache::IdDict{Any,Bool},
                                      raw_arg_cache::IdDict{Any,Any},
                                      cache_lock::Union{ReentrantLock,Nothing},
                                      task_to_idx::IdDict{DTask,Int})
    for task_idx in range
        pair = seen_tasks[task_idx]
        # One dispatch onto the concrete spec type per task (see `eager_launch!`)
        task_metas[task_idx] = _collect_task_meta!(
            pair.spec, pair, task_idx, unique_arg_ws, supports_cache, raw_arg_cache,
            cache_lock, task_to_idx)
    end
end
function _collect_task_meta!(spec::DTaskSpec, pair::DTaskPair, task_idx::Int,
                             unique_arg_ws::Dict{ArgumentWrapper,ArgumentWrapper},
                             supports_cache::IdDict{Any,Bool},
                             raw_arg_cache::IdDict{Any,Any},
                             cache_lock::Union{ReentrantLock,Nothing},
                             task_to_idx::IdDict{DTask,Int})
    task = pair.task
    fargs = spec.fargs

    all_deps = HierarchicalTaskInfo[]
    value_deps = Int[]
    unresolved_read = false
    unresolved_write = false
    first_chunk = nothing
    task_may_alias = false
    task_inplace = false

    for arg_idx in (is_typed(spec) ? (1:length(fargs)) : eachindex(fargs))
        # N.B. Function barrier: `fargs[arg_idx]` is abstract here, and the
        # fetched argument below is `Any`, so processing them inline makes
        # `type_may_alias`, `unwrap_inout`'s result, the cache closures and
        # `ArgumentWrapper` dynamic dispatches -- once per argument per
        # task, on the serial (MPI) pre-pass. See `_populate_one_arg!`.
        arg_chunk = _collect_arg_meta!(all_deps, value_deps, unique_arg_ws,
                                       supports_cache, raw_arg_cache, cache_lock,
                                       task_to_idx, task_idx, fargs[arg_idx])
        if arg_chunk isa UnresolvedArgAccess
            unresolved_read |= arg_chunk.readdep
            unresolved_write |= arg_chunk.writedep
        elseif arg_chunk !== nothing && first_chunk === nothing
            first_chunk = arg_chunk
            task_may_alias = true
            task_inplace = true
        end
    end

    return HierarchicalTaskMeta(
        pair, first_chunk, task_may_alias, task_inplace, all_deps, value_deps,
        unresolved_read, unresolved_write
    )
end

# A small result marker carries unresolved effects across the argument barrier
# without allocating a mutable accumulator for every task.
struct UnresolvedArgAccess
    readdep::Bool
    writedep::Bool
end
const UNRESOLVED_ARG_READ = UnresolvedArgAccess(true, false)
const UNRESOLVED_ARG_WRITE = UnresolvedArgAccess(false, true)
const UNRESOLVED_ARG_READWRITE = UnresolvedArgAccess(true, true)

# Per-argument body of `_collect_task_meta!`. Returns a known aliasing argument,
# unresolved access flags, or `nothing` when the argument cannot alias.
function _collect_arg_meta!(all_deps::Vector{HierarchicalTaskInfo}, value_deps::Vector{Int},
                            unique_arg_ws::Dict{ArgumentWrapper,ArgumentWrapper},
                            supports_cache::IdDict{Any,Bool}, raw_arg_cache::IdDict{Any,Any},
                            cache_lock::Union{ReentrantLock,Nothing},
                            task_to_idx::IdDict{DTask,Int}, task_idx::Int, _arg)
    _arg_with_deps = value(_arg)
    arg_pre_unwrap, deps = unwrap_inout(_arg_with_deps)

    # An unlaunched `DTask` argument cannot be `fetch`ed here -- that is what
    # `distribute_task!` does later, once the producer has actually been
    # submitted. For a *same-region* producer we record a value dependency,
    # which `build_dependency_dag` turns into a hard edge; aliasing of its
    # result is picked up in `distribute_task!`.
    #
    # Preserve possible conflicts without fetching the result. Only an isbits
    # return type proves it cannot alias. This covers out-of-region producers
    # too, although submitting one is still its enclosing queue's job.
    if arg_pre_unwrap isa DTask
        if !istaskstarted(arg_pre_unwrap)
            pred_idx = get(task_to_idx, arg_pre_unwrap, 0)
            if pred_idx != 0 && pred_idx != task_idx
                push!(value_deps, pred_idx)
            end
            if !isbitstype(arg_pre_unwrap.metadata.return_type)
                reads = false
                writes = false
                for (_, readdep, writedep) in deps
                    reads |= readdep
                    writes |= writedep
                end
                # Share the flag states across the argument barrier without a
                # mutable accumulator allocated for every task.
                return reads ? (writes ? UNRESOLVED_ARG_READWRITE : UNRESOLVED_ARG_READ) :
                               (writes ? UNRESOLVED_ARG_WRITE : nothing)
            end
            return nothing
        end
        # The fetched value's type is unknown; the barrier below specializes on it.
        return _collect_arg_value!(all_deps, unique_arg_ws, supports_cache, raw_arg_cache,
                                   cache_lock, fetch(arg_pre_unwrap; raw=true), deps)
    end
    return _collect_arg_value!(all_deps, unique_arg_ws, supports_cache, raw_arg_cache,
                               cache_lock, arg_pre_unwrap, deps)
end
function _collect_arg_value!(all_deps::Vector{HierarchicalTaskInfo},
                             unique_arg_ws::Dict{ArgumentWrapper,ArgumentWrapper},
                             supports_cache::IdDict{Any,Bool}, raw_arg_cache::IdDict{Any,Any},
                             cache_lock::Union{ReentrantLock,Nothing}, arg, deps)
    may_alias = type_may_alias(typeof(arg))
    inplace_move = may_alias && _cached_get!(supports_cache, cache_lock, arg) do
        supports_inplace_move(arg)
    end
    # Match `_populate_arg_deps!` for values whose fields may hold no memory.
    if inplace_move && type_alias_depends_on_value(typeof(arg))
        may_alias = inplace_move = value_may_alias(arg)
    end

    if !may_alias || !inplace_move
        return nothing
    end

    arg_chunk = _cached_get!(raw_arg_cache, cache_lock, arg) do
        # Match `populate_task_info!`: acceleration-aware wrap (MPIRef under
        # MPI) rather than a bare `tochunk` that can produce a rank-local DRef
        # when TLS acceleration is unset.
        datadeps_arg_wrap(arg)
    end

    for (dep_mod, readdep, writedep) in deps
        arg_w = ArgumentWrapper(arg_chunk, dep_mod)
        unique_arg_ws[arg_w] = arg_w
        push!(all_deps, HierarchicalTaskInfo(arg_w, readdep, writedep))
    end
    return arg_chunk
end

# Dict iteration is rank-local: argument hashes can contain process-local type
# hashes. Reconstruct first occurrence order from the uniform task/argument walk
# before using vector indices as collective object identities.
function ordered_aliasing_args(unique_arg_ws, task_metas)
    ordered = Vector{ArgumentWrapper}(undef, length(unique_arg_ws))
    seen = @reusable_dict(HierarchicalAliasOrderSeen, UInt, Nothing, zero(UInt), nothing, 128)
    count = 0
    for meta in task_metas, dep in meta.deps
        arg_w = dep.arg_w
        haskey(seen, arg_w.hash) && continue
        seen[arg_w.hash] = nothing
        count += 1
        ordered[count] = unique_arg_ws[arg_w]
    end
    @assert count == length(ordered)
    return ordered
end

"""
    build_aliasing_parallel(unique_arg_ws, task_metas=nothing) -> (lookup, ainfos_overlaps, arg_to_ainfo)

Phase 1: Computes `AliasingWrapper` for every unique `ArgumentWrapper` in
parallel. On each worker, threads are used to compute aliasing info for local
data. Results are gathered and reduced into a single `AliasingLookup` with
overlap information. Under uniform execution, `task_metas` supplies the original
argument encounter order used to index the collective batch.
"""
function build_aliasing_parallel(unique_arg_ws::Dict{ArgumentWrapper, ArgumentWrapper}, task_metas=nothing)
    arg_ws_vec = uniform_execution() && task_metas !== nothing ?
        ordered_aliasing_args(unique_arg_ws, task_metas) : collect(values(unique_arg_ws))

    by_worker = Dict{Int, Vector{ArgumentWrapper}}()
    for arg_w in arg_ws_vec
        wid = root_worker_id(memory_space(arg_w.arg))
        worker_args = get!(Vector{ArgumentWrapper}, by_worker, wid)
        push!(worker_args, arg_w)
    end

    arg_to_ainfo = Dict{ArgumentWrapper, AliasingWrapper}()

    # PERF(hier-3): this is the one phase that genuinely scales out -- each
    # worker computes aliasing for its own data. Phase 4 does not yet do the
    # same for `distribute_task!`, which is the more expensive half.
    if length(by_worker) == 1
        # Common single-worker case: avoid the `@sync`/`Threads.@spawn`/lock
        # overhead entirely, since there's nothing to run concurrently with.
        # `_compute_aliasing_batch` still uses threads internally when there
        # are enough args to make it worthwhile.
        wid, worker_args = only(by_worker)
        results = wid == myid() ? batch_aliasing(current_acceleration(), worker_args) :
                                   remotecall_fetch(_compute_aliasing_batch, wid, worker_args)
        _record_aliasing_batch!(arg_to_ainfo, worker_args, results, wid)
    else
        all_results_lock = ReentrantLock()
        @sync for (wid, worker_args) in by_worker
            Threads.@spawn begin
                # `local` is REQUIRED. The single-worker branch above assigns to
                # `results` in this function's scope, which makes `results` a
                # local of `build_aliasing_parallel` -- so without `local` here,
                # every spawned closure would capture and assign to that *same*
                # binding. All partitions then race on one cell: the last writer
                # wins and every reader sees its vector instead of its own,
                # which surfaces as a `BoundsError` at `results[i]` whenever the
                # winner's `worker_args` is shorter than the reader's (and, more
                # insidiously, as silently wrong aliasing when it is longer).
                local results
                results = if wid == myid()
                    batch_aliasing(current_acceleration(), worker_args)
                else
                    remotecall_fetch(_compute_aliasing_batch, wid, worker_args)
                end
                @lock all_results_lock begin
                    _record_aliasing_batch!(arg_to_ainfo, worker_args, results, wid)
                end
            end
        end
    end

    lookup = AliasingLookup()
    ainfos_overlaps = Dict{AliasingWrapper, Set{AliasingWrapper}}()

    for arg_w in arg_ws_vec
        ainfo = arg_to_ainfo[arg_w]
        if haskey(ainfos_overlaps, ainfo)
            continue
        end

        ainfo_idx = push!(lookup, ainfo)
        overlaps = Set{AliasingWrapper}()
        push!(overlaps, ainfo)
        for other_ainfo in intersect(lookup, ainfo; ainfo_idx)
            ainfo == other_ainfo && continue
            push!(overlaps, other_ainfo)
            push!(ainfos_overlaps[other_ainfo], ainfo)
        end
        ainfos_overlaps[ainfo] = overlaps
    end

    return lookup, ainfos_overlaps, arg_to_ainfo
end

function _record_aliasing_batch!(arg_to_ainfo::Dict{ArgumentWrapper,AliasingWrapper},
                                 worker_args::Vector{ArgumentWrapper},
                                 results::Vector{Pair{ArgumentWrapper,AliasingWrapper}},
                                 wid::Int)
    @assert length(results) == length(worker_args) "build_aliasing_parallel: _compute_aliasing_batch returned $(length(results)) results for $(length(worker_args)) args (wid=$wid)"
    # Pair with the local arguments by index: the returned wrappers have crossed
    # serialization and need not be identity/hash-equal to the caller's keys.
    # This barrier also restores the known batch type after remotecall_fetch.
    for i in eachindex(worker_args)
        arg_w = worker_args[i]
        ainfo = results[i].second
        arg_to_ainfo[arg_w] = ainfo
        # Remote calls do not inherit the driver's ScopedValues memo. Phase 1
        # already got the owner's answer, so retain it rather than asking again
        # in Phase 4. Local batches (including MPI's override) seed it themselves.
        if wid != myid() && (arg_w.arg isa Chunk || arg_w.arg isa ChunkView)
            memoize_ainfo!(ainfo_memo_key(arg_w.arg, arg_w.dep_mod), ainfo.inner)
        end
    end
    return
end

"""
    batch_aliasing(accel, arg_ws) -> Vector{Pair{ArgumentWrapper,AliasingWrapper}}

Phase 1's aliasing computation for a whole batch of arguments, in input order.

The default walks the batch one argument at a time. An acceleration that has to
*communicate* to answer (MPI, where the answer is the owner's and every rank
needs it) should override this to exchange the batch in one go: per-argument
collectives make a region's planning a chain of `nargs` rendezvous, which is
latency the batch shape can pay once instead.

Distributed does not need its own override for this reason: `aliasing` there
is a plain `remotecall_fetch` to one owning worker rather than a collective, so
there is no per-argument rendezvous *chain* to collapse in the first place --
only a rendezvous *count*, and `build_aliasing_parallel` already collapses that
by grouping `arg_ws` by owning worker before calling this function once per
worker (see its `by_worker` grouping). Overriding this function too would just
re-batch already-grouped, single-worker input; the default's own
`Threads.@threads` split (`_compute_aliasing_batch`) is what actually
parallelizes each worker's share once its data has landed.
"""
batch_aliasing(::Acceleration, arg_ws::Vector{ArgumentWrapper}) =
    _compute_aliasing_batch(arg_ws)

"""
    batch_ainfos(accel, objs, dep_mods) -> Vector{AbstractAliasing}

`aliasing(accel, objs[i], dep_mods[i])` for a whole uniform list at once, in
input order.

The list is what `batch_aliasing` exchanges underneath, exposed separately for
the other places that end up holding a batch of objects needing ainfos --
notably `resolve_pending!`, which is resolving copies rather than the region's
arguments. Same reasoning: an acceleration that must communicate to answer
should override this and pay one rendezvous rather than `length(objs)`.
"""
batch_ainfos(accel::Acceleration, objs::Vector, dep_mods::Vector) =
    AbstractAliasing[aliasing(accel, objs[i], dep_mods[i]) for i in eachindex(objs)]

# Below this many args, the fixed cost of forking/joining `Threads.@threads`
# outweighs the benefit of parallelizing the (typically cheap) `aliasing()` calls.
const COMPUTE_ALIASING_BATCH_MIN_PARALLEL = 8

function _compute_aliasing_batch(arg_ws::Vector{ArgumentWrapper})
    n = length(arg_ws)
    # Task-local: safe to reuse across calls because the result is fully
    # consumed by the caller (copied into `arg_to_ainfo`) before this task
    # could re-enter this function for another region.
    results = @reusable_vector :compute_aliasing_batch_results Pair{ArgumentWrapper,AliasingWrapper} nothing 32
    resize!(results, n)
    accel = current_acceleration()
    # Under uniform execution (MPI), aliasing may perform collectives that must
    # run in the same sequential order on every rank -- never Threads.@threads.
    # PERF(hier-1): the MPI arm of this is a correctness requirement, not an
    # oversight; only a collective-free aliasing path could relax it.
    # Also dispatch through `aliasing(accel, ...)` so MPI Chunks go through the
    # owner-broadcast path rather than a local unwrap.
    can_parallel = !uniform_execution(accel) &&
                   n >= COMPUTE_ALIASING_BATCH_MIN_PARALLEL &&
                   Threads.nthreads() > 1
    if can_parallel
        Threads.@threads for i in 1:n
            arg_w = arg_ws[i]
            ainfo = AliasingWrapper(aliasing(accel, arg_w.arg, arg_w.dep_mod))
            results[i] = arg_w => ainfo
        end
    else
        for i in 1:n
            arg_w = arg_ws[i]
            timing = hier_timing_enabled()
            t0 = timing ? time_ns() : UInt64(0)
            ainfo = AliasingWrapper(aliasing(accel, arg_w.arg, arg_w.dep_mod))
            timing && hier_log!(LogHierAinfo, 0x01, LogHierAinfoId(), (time_ns() - t0, 1))
            results[i] = arg_w => ainfo
        end
    end
    return results
end

"""
    build_dependency_dag(task_metas, arg_to_ainfo, ainfos_overlaps)
        -> SimpleDiGraph

Phase 2: Walks tasks in submission order and builds a `SimpleDiGraph` encoding
data dependencies based on the pre-computed aliasing overlaps. Uses the same
WAW / RAW / WAR rules as `get_write_deps!` / `get_read_deps!`.

PERF(hier-4): single-threaded, and inherently so -- the owner/reader state is
carried forward across vertices in submission order. Cheap next to Phases 1 and
4 today; revisit if it starts to show up in profiles.
"""
function build_dependency_dag(task_metas::Vector{HierarchicalTaskMeta},
                              arg_to_ainfo::Dict{ArgumentWrapper, AliasingWrapper},
                              ainfos_overlaps::Dict{AliasingWrapper, Set{AliasingWrapper}})
    n = length(task_metas)
    dag = SimpleDiGraph(n)

    ainfos_owner = Dict{AliasingWrapper, Union{Nothing, Pair{Int,Int}}}()
    ainfos_readers = Dict{AliasingWrapper, Vector{Pair{Int,Int}}}()

    write_num = 1
    for v in 1:n
        meta = task_metas[v]

        # Hard edges from same-region DTask value arguments (producer must
        # be launched before we can fetch its result in distribute_task!).
        for pred_v in meta.value_deps
            if pred_v != v
                add_edge!(dag, pred_v, v)
            end
        end

        # Add dependency edges
        for dep in meta.deps
            ainfo = get(arg_to_ainfo, dep.arg_w, nothing)
            ainfo === nothing && continue

            if !haskey(ainfos_owner, ainfo)
                ainfos_owner[ainfo] = nothing
                ainfos_readers[ainfo] = Pair{Int,Int}[]
            end

            overlaps = get(ainfos_overlaps, ainfo, Set{AliasingWrapper}())

            if dep.writedep
                for other_ainfo in overlaps
                    owner = get(ainfos_owner, other_ainfo, nothing)
                    if owner !== nothing
                        pred_v, pred_wn = owner
                        if pred_wn != write_num && pred_v != v
                            add_edge!(dag, pred_v, v)
                        end
                    end
                    for (reader_v, reader_wn) in get(ainfos_readers, other_ainfo, Pair{Int,Int}[])
                        if reader_wn != write_num && reader_v != v
                            add_edge!(dag, reader_v, v)
                        end
                    end
                end
            else
                for other_ainfo in overlaps
                    owner = get(ainfos_owner, other_ainfo, nothing)
                    if owner !== nothing
                        pred_v, pred_wn = owner
                        if pred_wn != write_num && pred_v != v
                            add_edge!(dag, pred_v, v)
                        end
                    end
                end
            end
        end

        # Update ownership tracking
        for dep in meta.deps
            ainfo = get(arg_to_ainfo, dep.arg_w, nothing)
            ainfo === nothing && continue

            if !haskey(ainfos_owner, ainfo)
                ainfos_owner[ainfo] = nothing
                ainfos_readers[ainfo] = Pair{Int,Int}[]
            end

            if dep.writedep
                ainfos_owner[ainfo] = v => write_num
                empty!(ainfos_readers[ainfo])
            else
                push!(ainfos_readers[ainfo], v => write_num)
            end
        end

        write_num += 1
    end

    add_syncdep_edges!(dag, task_metas)
    add_unresolved_alias_edges!(dag, task_metas)
    return dag
end

# Explicit synchronization also constrains submission: the eager scheduler
# resolves its IDs when a task is submitted, so its predecessors must exist.
function add_syncdep_edges!(dag::SimpleDiGraph, task_metas::Vector{HierarchicalTaskMeta})
    has_syncdeps = false
    for meta in task_metas
        deps = meta.pair.spec.options.syncdeps
        has_syncdeps |= deps !== nothing && !isempty(deps)
    end
    has_syncdeps || return dag
    uid_to_idx = @reusable_dict :hierarchical_syncdep_vertices UInt Int UInt(0) 0 32
    for (v, meta) in enumerate(task_metas)
        uid_to_idx[meta.pair.task.uid] = v
    end
    for (v, meta) in enumerate(task_metas)
        deps = meta.pair.spec.options.syncdeps
        deps === nothing && continue
        for dep in deps
            dep.id === nothing && continue
            pred = get(uid_to_idx, UInt(dep.id.id), 0)
            pred != 0 && pred != v && add_edge!(dag, pred, v)
        end
    end
    return dag
end

# Unknown result spans obey the same RAW/WAR/WAW rules as known spans, but
# potentially overlap every mutable argument. Read-only branches remain
# independent. An unknown writer starts a new epoch: it depends on every
# earlier access, so its successors need only that writer and later accesses.
function add_unresolved_alias_edges!(dag::SimpleDiGraph,
                                     task_metas::Vector{HierarchicalTaskMeta})
    any_unknown = false
    for meta in task_metas
        any_unknown |= meta.unresolved_read | meta.unresolved_write
    end
    any_unknown || return dag

    readers = @reusable_vector :unresolved_alias_readers Int 0 32
    writers = @reusable_vector :unresolved_alias_writers Int 0 32
    unknown_readers = @reusable_vector :unresolved_alias_unknown_readers Int 0 32
    unknown_writer = 0
    for (v, meta) in enumerate(task_metas)
        reads = false
        writes = false
        for dep in meta.deps
            reads |= dep.readdep
            writes |= dep.writedep
        end
        if unknown_writer != 0 &&
           (reads || writes || meta.unresolved_read || meta.unresolved_write)
            add_edge!(dag, unknown_writer, v)
        end
        if meta.unresolved_write
            for pred in readers
                add_edge!(dag, pred, v)
            end
            for pred in writers
                add_edge!(dag, pred, v)
            end
            for pred in unknown_readers
                add_edge!(dag, pred, v)
            end
            empty!(readers)
            empty!(writers)
            empty!(unknown_readers)
            unknown_writer = v
        else
            if meta.unresolved_read
                for pred in writers
                    add_edge!(dag, pred, v)
                end
            end
            if writes
                for pred in unknown_readers
                    add_edge!(dag, pred, v)
                end
            end
            reads && push!(readers, v)
            writes && push!(writers, v)
            meta.unresolved_read && push!(unknown_readers, v)
        end
    end
    return dag
end

"""
    datadeps_launch_order(dag, has_value_deps) -> Vector{Int}

Keep the existing DFS traversal for buffer-only regions. For value-dependent
regions, use a FIFO topological frontier: independent producers are prepared
before newly unlocked consumers can block planning by fetching their results.
This is a submission order, not an execution barrier between graph levels.
The DAG must include conservative edges for unresolved mutable result aliases.
Vertex and neighbor order are deterministic so MPI ranks replay the same plan.
"""
function datadeps_launch_order(dag::SimpleDiGraph, has_value_deps::Bool)
    if !has_value_deps
        return topological_sort_by_dfs(dag)
    end
    n = nv(dag)
    remaining = @reusable_vector :datadeps_launch_indegrees Int 0 32
    resize!(remaining, n)
    order = Int[]
    sizehint!(order, n)
    for v in vertices(dag)
        remaining[v] = length(inneighbors(dag, v))
        remaining[v] == 0 && push!(order, v)
    end
    head = 1
    while head <= length(order)
        v = order[head]
        for succ in outneighbors(dag, v)
            remaining[succ] -= 1
            remaining[succ] == 0 && push!(order, succ)
        end
        head += 1
    end
    length(order) == n || throw(ArgumentError("Datadeps dependency graph contains a cycle"))
    return order
end

"""
Target number of tasks per partition when partitioning across the local
processors of a single owner.

Partitioning a single owner parallelizes *planning* only -- every partition
still places work on the same processors -- so it has to earn back what it
duplicates. Each partition builds its own `DataDepsState`, so an argument shared
between partitions has its aliasing and slot bookkeeping redone once per
partition; with neighbour-sharing workloads (stencils) that duplication grows
quickly with the partition count.
"""
const HIER_TASKS_PER_PARTITION = 16

"""
    single_owner_partition_count(ntasks, nprocs) -> Int

How many partitions to split `ntasks` into when all processors share an owner.

Currently always 1 (plan flat): with the flat planner's per-task cost now in
the tens of microseconds, measurements on 8 threads show partitioned planning
losing to flat at every tested single-owner scale — 576 tasks: 26 ms flat vs
84 ms partitioned; 4096 tasks: 187 ms flat vs 384 ms partitioned — because the
partition machinery (aliasing prescan, DAG build, per-partition states,
cross-partition syncdeps) costs more than the planning it parallelizes.
Multi-owner regions are unaffected (they partition by data ownership, not by
this throughput heuristic). Revisit if per-partition overheads shrink or a
scale is found where serial planning dominates.

Capped at half of `nprocs` because partition planning tasks and the processor
runners execute on the same threads: one partition per processor leaves nothing
to run the work being planned, and measures slower than not partitioning at all.
"""
single_owner_partition_count(ntasks::Int, nprocs::Int) =
    1

"""
    partition_dag(dag, task_metas, all_procs; schedule=nothing)
        -> (vertex_to_partition, n_partitions, partition_procs, multi_owner)

Phase 3: Assigns each task vertex to a partition. For multi-owner setups
(Distributed workers, or MPI ranks via `partition_affinity_id`), a task goes to
the owner of the processor an AOT `schedule` placed it on, if there is one,
and otherwise to the owner holding the most of its argument data. For
single-owner multi-threaded setups, tasks are balanced across available
processors in topological order.

Letting the plan pick the owner is what puts a cost-model planner in charge of
placement in this, the default, mode. Before, the plan was made after
partitioning and any placement outside a task's partition was dropped, so
the planners could only choose a thread within the owner that data affinity
had already chosen, and their cross-process decisions -- the ones that beat
RoundRobin by up to 2x in flat mode -- never took effect here.
"""
function partition_dag(dag::SimpleDiGraph, task_metas::Vector{HierarchicalTaskMeta},
                       all_procs::Vector{<:Processor};
                       schedule::Union{Dict{DTask,Processor},Nothing}=nothing)
    n = length(task_metas)
    # Stable order so SPMD ranks (and Distributed workers) agree on partition
    # indexing when affinity ids are collected from an unordered processor set.
    owners = sort!(unique(partition_affinity_id.(all_procs)))
    n_owners = length(owners)

    procs_by_owner = Dict{Int, Vector{Processor}}()
    for proc in all_procs
        oid = partition_affinity_id(proc)
        push!(get!(Vector{Processor}, procs_by_owner, oid), proc)
    end

    multi_owner = n_owners > 1
    if multi_owner
        # PERF(hier-2): one partition per owner caps planning concurrency at the
        # worker/rank count, ignoring each owner's thread count. Sub-partitioning
        # each owner's vertices across its own procs (cf. the single-owner branch
        # below) would let a 2-worker x 16-thread cluster plan on more than 2
        # threads. Doing so must keep each sub-partition's `local_procs` within a
        # single owner, so data affinity is preserved.
        n_partitions = n_owners
        partition_owner = owners
    else
        n_partitions = single_owner_partition_count(n, length(all_procs))
        partition_owner = fill(first(owners), n_partitions)
    end

    vertex_to_partition = Vector{Int}(undef, n)

    if multi_owner
        owner_to_partition = Dict(o => i for (i, o) in enumerate(owners))
        default_scope = DefaultScope()
        # Hoisted out of the per-vertex loop and refilled: these are scratch,
        # dead across iterations, and allocating them per task put two arrays
        # per task on the planning path.
        write_affinity = zeros(Int, n_owners)
        read_affinity = zeros(Int, n_owners)
        for v in 1:n
            meta = task_metas[v]
            task_scope = @something(getfield(getfield(meta.pair.spec, :options), :compute_scope), getfield(getfield(meta.pair.spec, :options), :scope), default_scope)

            # Owners whose processors are eligible under this task's scope.
            # A non-default scope that spans multiple owners must still spread
            # work across those owners (via affinity / round-robin) -- picking
            # only the first match pins everything to owner 1 and breaks
            # multi-owner execution.
            if task_scope == default_scope
                matching = collect(1:n_partitions)
            else
                matching = Int[]
                for (pid, oid) in enumerate(owners)
                    oprocs = procs_by_owner[oid]
                    if any(proc -> proc_in_scope(proc, task_scope), oprocs)
                        push!(matching, pid)
                    end
                end
                if isempty(matching)
                    matching = [1]
                end
            end

            if length(matching) == 1
                vertex_to_partition[v] = only(matching)
                continue
            end

            # A planned processor names the owner outright.
            if schedule !== nothing
                planned = get(schedule, meta.pair.task, nothing)
                if planned !== nothing
                    pidx = get(owner_to_partition, partition_affinity_id(planned), 0)
                    if pidx > 0 && pidx in matching
                        vertex_to_partition[v] = pidx
                        continue
                    end
                end
            end

            # Owners are ranked by (written args, read args) rather than by one
            # combined count, because a written argument is worth strictly more
            # than any number of read ones: running away from it copies it in
            # *and* back out again at region end, while a read argument only
            # copies in. Counting them together lets a task with many small
            # read-only arguments (a stencil's halo neighbors, say) be dragged
            # away from the chunk it writes, so every sweep ships the output
            # chunk both ways.
            #
            # N.B. Argument *counts*, not byte counts: `datasize` of a chunk is
            # only known on its owning rank (see `datasize(::MPIRef)`), and this
            # decision must come out identical on every rank under SPMD.
            fill!(write_affinity, 0)
            fill!(read_affinity, 0)
            for dep in meta.deps
                arg_space = memory_space(dep.arg_w.arg)
                arg_oid = partition_affinity_id(arg_space)
                idx = get(owner_to_partition, arg_oid, 0)
                if idx > 0 && idx in matching
                    if dep.writedep
                        write_affinity[idx] += 1
                    else
                        read_affinity[idx] += 1
                    end
                end
            end
            best_pid = matching[1]
            best_aff = (-1, -1)
            for pid in matching
                aff = (write_affinity[pid], read_affinity[pid])
                if aff > best_aff
                    best_aff = aff
                    best_pid = pid
                end
            end
            if best_aff == (0, 0)
                vertex_to_partition[v] = matching[mod1(v, length(matching))]
            else
                vertex_to_partition[v] = best_pid
            end
        end
    else
        topo = try
            topological_sort_by_dfs(dag)
        catch
            collect(1:n)
        end

        default_scope = DefaultScope()
        partition_load = zeros(Int, n_partitions)
        for v in topo
            meta = task_metas[v]
            task_scope = @something(getfield(getfield(meta.pair.spec, :options), :compute_scope), getfield(getfield(meta.pair.spec, :options), :scope), default_scope)

            if task_scope != default_scope
                assigned = false
                for pid in 1:n_partitions
                    pidx = mod1(pid, length(all_procs))
                    if proc_in_scope(all_procs[pidx], task_scope)
                        vertex_to_partition[v] = pid
                        partition_load[pid] += 1
                        assigned = true
                        break
                    end
                end
                if !assigned
                    best = argmin(partition_load)
                    vertex_to_partition[v] = best
                    partition_load[best] += 1
                end
            else
                best = argmin(partition_load)
                vertex_to_partition[v] = best
                partition_load[best] += 1
            end
        end
    end

    partition_procs = Vector{Vector{Processor}}(undef, n_partitions)
    if multi_owner
        for pid in 1:n_partitions
            oid = partition_owner[pid]
            partition_procs[pid] = procs_by_owner[oid]
        end
    else
        for pid in 1:n_partitions
            partition_procs[pid] = copy(all_procs)
        end
    end

    return vertex_to_partition, n_partitions, partition_procs, multi_owner
end


"""
    _schedule_vertex!(v, partition_id, temp_queue, state, local_procs,
                      local_scope, dag, seen_tasks, vertex_to_partition,
                      proc_to_scope_lfu, write_num) -> write_num

Schedules a single (already topologically-ordered) task vertex `v` into its
partition's `state` via `distribute_task!`, returning the updated `write_num`.

Records cross-partition predecessors as explicit `ThunkSyncdep`s (same-partition
deps are derived from `state` by `distribute_task!`); processor assignment is
performed by `temp_queue`'s partition-local scheduler over `local_procs`.

Callers must guarantee that every predecessor of `v` (in any partition) has
already been submitted before calling this, so the `ThunkSyncdep`s are valid.
"""
function _schedule_vertex!(v::Int, partition_id::Int,
                           temp_queue::DataDepsTaskQueue,
                           state::DataDepsState,
                           local_procs::Vector{<:Processor},
                           local_scope,
                           dag::SimpleDiGraph,
                           seen_tasks::Vector{DTaskPair},
                           vertex_to_partition::Vector{Int},
                           schedule::Dict{DTask,Processor},
                           proc_to_scope_lfu,
                           write_num::Int,
                           registry::Union{SharedChunkRegistry,Nothing};
                           pre_proc=nothing)
    pair = seen_tasks[v]
    spec = pair.spec
    task = pair.task

    # N.B. `spec` is abstractly typed here (`DTaskPair.spec`); read `options` with
    # `getfield` rather than the dispatching `spec.options` (see `eager_launch!`)
    opts = getfield(spec, :options)
    if opts.syncdeps === nothing
        opts.syncdeps = Set{ThunkSyncdep}()
    end
    for pred_v in inneighbors(dag, v)
        if vertex_to_partition[pred_v] != partition_id
            pred_task = seen_tasks[pred_v].task
            push!(opts.syncdeps, ThunkSyncdep(pred_task))
        end
    end

    # Use the AOT-assigned processor, unless it is not one of this partition's
    # own `local_procs` (possible when `all_procs` changed since the schedule
    # was cached), in which case fall back to JIT placement.
    proc = get(schedule, task, nothing)
    if proc !== nothing && !(proc in local_procs)
        proc = nothing
    end

    return distribute_task!(temp_queue, state, local_procs, local_scope,
                            spec, task, spec.fargs,
                            proc_to_scope_lfu, write_num; proc, ownership=registry, pre_proc)
end

"""
    schedule_slot_window!(state, task_metas, verts, procs, temp_queues,
                          local_scopes, partition_procs, vertex_to_partition)

Uniform (SPMD) planning only. Place the tasks `verts` (in order) and exchange the
aliasing info of all their remote slots at once, leaving the chosen processors in
`procs` for `distribute_task!` to use.

A slot living on another rank is a fresh buffer there, so its aliasing info is
known to that rank alone and every rank needs it: asked per slot, it is one
blocking broadcast per (argument, rank), and each is a rendezvous that waits for
the slowest rank to reach the same point in its own replay of the plan. Here the
slots a window needs are generated first (allocation is rank-local for dense
tiles), their ainfos go through one `batch_ainfos` exchange per owning rank, and
the results land in the region memo, so the `aliasing!` calls `distribute_task!`
makes afterwards find them and communicate nothing. What the planner does with
them, and in what order, is unchanged.

Asking the scheduler ahead of the planning of the earlier tasks of the window is
only valid for a scheduler that never reads the planning state
(`datadeps_schedule_is_stateless`); the caller checks that. Slots that this
misses (an argument seen under another `dep_mod` while computing a remainder,
say) still take the per-slot exchange, so this only ever removes communication.
"""
function schedule_slot_window!(state::DataDepsState,
                               task_metas::Vector{HierarchicalTaskMeta},
                               verts::Vector{Int}, procs::Vector{Processor},
                               temp_queues, local_scopes, partition_procs,
                               vertex_to_partition::Vector{Int})
    resize!(procs, length(verts))
    for (k, v) in enumerate(verts)
        pid = vertex_to_partition[v]
        spec = task_metas[v].pair.spec
        task = task_metas[v].pair.task
        DATADEPS_CURRENT_TASK[] = task
        task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
        procs[k] = datadeps_schedule_task(temp_queues[pid].scheduler, state,
                                          partition_procs[pid], local_scopes[pid],
                                          task_scope, spec, task)
    end

    objs = @reusable_vector(slot_window_objects, Any, nothing, 0)
    dep_mods = @reusable_vector(slot_window_modifiers, Any, nothing, 0)
    seen = @reusable_dict(slot_window_seen, UInt, Nothing, UInt(0), nothing, 0)
    try
        for (k, v) in enumerate(verts)
            meta = task_metas[v]
            meta.may_alias || continue
            our_space = only(memory_spaces(procs[k]))
            DATADEPS_CURRENT_TASK[] = meta.pair.task
            for dep in meta.deps
                arg = dep.arg_w.arg
                arg isa Chunk || continue
                memory_space(arg) == our_space && continue
                slot = get_or_generate_slot!(state, our_space, arg)
                key = ainfo_memo_key(slot, dep.arg_w.dep_mod)
                (haskey(seen, key) || has_memoized_ainfo(key)) && continue
                seen[key] = nothing
                push!(objs, slot)
                push!(dep_mods, dep.arg_w.dep_mod)
            end
        end
        if !isempty(objs)
            @opcounter :slot_window_ainfos length(objs)
            batch_ainfos(current_acceleration(), objs, dep_mods)
        end
    finally
        # A planning task outlives the window; do not retain its slots or
        # dependency modifiers after either a successful or failed exchange.
        empty!(objs)
        empty!(dep_mods)
        empty!(seen)
    end
    return
end

"""
    schedule_partition_full!(queue, batch_queue, partition_id, partition_verts,
                             dag, seen_tasks, local_procs,
                             vertex_to_partition, task_submitted,
                             value_dep_verts, registry) -> DataDepsState

Parallel per-partition scheduling, used only when every processor shares one
memory space (see `use_shared_state` in `distribute_tasks_hierarchical!`);
multi-space regions take `schedule_partitions_sequential!` instead. Uses the
existing `distribute_task!` logic with a per-partition `DataDepsState`,
`all_procs` limited to this partition's processors, and cross-partition syncdeps
from the precomputed DAG.

Processor assignment is performed by a partition-local scheduler shard (see
`similar` below) over just `local_procs`.
"""
function schedule_partition_full!(queue::DataDepsTaskQueue,
                                  batch_queue::AbstractTaskQueue,
                                  partition_id::Int,
                                  partition_verts::Vector{Int},
                                  dag::SimpleDiGraph,
                                  seen_tasks::Vector{DTaskPair},
                                  local_procs::Vector{<:Processor},
                                  vertex_to_partition::Vector{Int},
                                  task_submitted::Vector{Base.Event},
                                  value_dep_verts::Set{Int},
                                  region_uids::Set{UInt},
                                  registry::Union{SharedChunkRegistry,Nothing},
                                  ddctx::DataDepsContext;
                                  precomputed_schedule::Union{Dict{DTask,Processor},Nothing}=nothing)
    if isempty(partition_verts) || isempty(local_procs)
        return DataDepsState(), Dict{DTask,Processor}()
    end

    local_scope = UnionScope(map(ExactScope, local_procs))

    state = DataDepsState()
    write_num = 1
    proc_to_scope_lfu = BasicLFUCache{Processor,AbstractScope}(1024)

    vert_set = Set{Int}(partition_verts)
    topo = datadeps_launch_order(dag, !isempty(value_dep_verts))
    ordered_verts = filter(v -> v in vert_set, topo)

    # N.B. Each partition gets its own fresh scheduler shard via `similar`
    # rather than sharing `queue.scheduler` across all partitions. Two
    # independent problems would arise from sharing a single scheduler
    # instance here:
    #  1) Data race: e.g. `RoundRobinScheduler.proc_idx` would be
    #     concurrently read/written by every partition's `Threads.@spawn`
    #     task with no synchronization.
    #  2) Semantic bug (worse than the race, and *not* fixed by adding a
    #     lock): each partition schedules only onto its own worker's
    #     `local_procs`, which generally has a *different length* than
    #     other partitions' (or the global) processor list. A `proc_idx`
    #     counter advanced by one partition's `local_procs` is meaningless
    #     -- and can be out-of-bounds -- when applied to another
    #     partition's differently-sized `local_procs`. This reliably
    #     crashes with a `BoundsError` under multi-worker hierarchical
    #     scheduling. Giving each partition its own scheduler instance,
    #     scoped to its own `local_procs`, fixes both issues at once.
    temp_queue = DataDepsTaskQueue(batch_queue; scheduler=similar(queue.scheduler))

    # Plan this partition ahead of time over its own `local_procs`, or, on a
    # whole-region cache hit, just take our own tasks out of the recovered
    # schedule. `region_uids` stops the partial DAG build before it reaches a
    # task fed by a producer in another partition, which has not been submitted
    # yet and so cannot be fetched.
    partition_pairs = DTaskPair[seen_tasks[v] for v in partition_verts]
    schedule = if precomputed_schedule === nothing
        _pdag, sched = datadeps_build_schedule!(temp_queue.scheduler, partition_pairs,
                                                local_procs, local_scope; region_uids,
                                                cache=false)
        sched
    else
        filtered = Dict{DTask,Processor}()
        for pair in partition_pairs
            proc = get(precomputed_schedule, pair.task, nothing)
            proc === nothing || (filtered[pair.task] = proc)
        end
        filtered
    end
    # Partition-local pools share the context epoch's budget and lifetime.
    prefill_slot_pool!(ddctx, state, partition_pairs, schedule)

    # N.B. If this partition throws partway through (e.g. from
    # `distribute_task!`), any of our vertices that haven't yet been
    # `notify`'d will never be, which would leave other partitions blocked
    # forever in `wait(task_submitted[pred_v])` below -- turning a normal,
    # reportable exception into a silent, permanent hang (since the
    # enclosing `@sync` in `distribute_tasks_hierarchical!` can't finish,
    # and thus can't propagate our exception, until *every* spawned
    # partition task completes, including the ones stuck waiting on us).
    # The `finally` ensures every one of our events gets notified no matter
    # how we exit, so that sibling partitions can unblock (and themselves
    # fail/finish) and our real exception can actually surface.
    # A vertex whose successors all live in this partition is only ever observed
    # by us, so its submission can stay buffered; one with a successor elsewhere
    # must be submitted before we notify, because that successor will record it
    # as a syncdep.
    has_external_successor = Set{Int}()
    for v in ordered_verts
        for succ_v in outneighbors(dag, v)
            if vertex_to_partition[succ_v] != partition_id
                push!(has_external_successor, v)
                break
            end
        end
    end

    try
        for v in ordered_verts
            for pred_v in inneighbors(dag, v)
                if vertex_to_partition[pred_v] != partition_id
                    # Anything we have buffered may be a dependency of tasks the
                    # producing partition is about to prepare; get it submitted
                    # before we block, or two partitions can deadlock waiting on
                    # each other's unflushed tasks.
                    flush_batch!(batch_queue)
                    wait(task_submitted[pred_v])
                end
            end

            # A task taking another in-region task's *value* as an argument has
            # `distribute_task!` `fetch` that producer, which requires it to have
            # actually been launched. A same-partition producer is topologically
            # earlier, so it is prepared but possibly still sitting in our batch.
            v in value_dep_verts && flush_batch!(batch_queue)

            # N.B. The per-task `distribute_task!` preparation runs concurrently
            # across partitions; only the final task submission is serialized
            # (via `BatchedEnqueueQueue`, `temp_queue`'s upper queue). This is
            # safe now that task futures are backed by `MemPool.DFuture` rather
            # than the concurrency-unsafe `Distributed.Future`. The
            # cross-partition `wait`s above happen before scheduling `v`, so the
            # `ThunkSyncdep`s recorded for `v` are valid.
            write_num = _schedule_vertex!(
                v, partition_id, temp_queue, state, local_procs, local_scope,
                dag, seen_tasks, vertex_to_partition, schedule,
                proc_to_scope_lfu, write_num, registry)

            v in has_external_successor && flush_batch!(batch_queue)
            notify(task_submitted[v])
        end
        flush_batch!(batch_queue)
    finally
        flush_batch!(batch_queue)
        for v in ordered_verts
            notify(task_submitted[v])
        end
    end

    return state, schedule
end

"""
    schedule_partitions_sequential!(...) -> (Vector{DataDepsState}, Int)

SPMD-safe Phase 4: schedule every partition's tasks on the root task in global
topological order. Processor assignment remains partition-local (MPI-rank /
worker affinity), but a *single* shared `DataDepsState` is used so argument
history, remainders, and final copy-back stay coherent across ranks -- the same
model as flat `distribute_tasks!`. Per-partition states would otherwise
split-brain overlapping writes (e.g. whole-array + view + triangular dep_mods).

The shared state *is* `ddctx.state` and the starting `write_num` *is*
`ddctx.write_num` (both already initialized by the caller) -- not fresh, region
-scoped values -- so this plans directly on top of everything earlier regions
on this context have recorded, exactly like flat `distribute_tasks!` does. See
the carry-in/publish-back N.B. in `_distribute_tasks_hierarchical!`.

Returns a one-element vector containing the shared state (for the hierarchical
epilogue) and the `write_num` after the last scheduled task, for the caller to
publish back into `ddctx.write_num` (via `defer_writeback_and_free!`) once it
has also decided what to do with the state -- this function does not persist
either itself, since publish-back also needs to run `retain_reusable_slots!`
against the *final* state first, and doing that here would split the "what
this function does" story across two unrelated concerns.
"""
function schedule_partitions_sequential!(queue::DataDepsTaskQueue,
                                         queue_lock::ReentrantLock,
                                         partitions::Vector{Vector{Int}},
                                         dag::SimpleDiGraph,
                                         seen_tasks::Vector{DTaskPair},
                                         partition_procs::Vector{<:Vector{<:Processor}},
                                         vertex_to_partition::Vector{Int},
                                         registry::Union{SharedChunkRegistry,Nothing},
                                         wait_all_queue,
                                         value_dep_verts::Set{Int},
                                         schedule::Dict{DTask,Processor},
                                         ddctx::DataDepsContext,
                                         task_metas::Vector{HierarchicalTaskMeta})
    n_partitions = length(partitions)
    temp_queues = Vector{DataDepsTaskQueue}(undef, n_partitions)
    local_scopes = Vector{AbstractScope}(undef, n_partitions)
    proc_to_scope_lfus = [BasicLFUCache{Processor,AbstractScope}(1024) for _ in 1:n_partitions]
    shared_state = ddctx.state
    prefill_slot_pool!(ddctx, shared_state, seen_tasks, schedule)
    write_num = ddctx.write_num

    # Uniform execution inverts `BatchedEnqueueQueue`'s latency/throughput
    # tradeoff, so there we buffer the whole region rather than a few tasks.
    #
    # Planning is SPMD: every rank replays it, and its slot transfers are
    # rendezvous points that all ranks must reach. Letting a task start as soon
    # as it is submitted means a rank that picks one up stops planning for the
    # length of that task (planning and execution share the thread), and every
    # other rank waits in the next slot transfer for it. The ranks then advance
    # in lockstep through one task at a time, and the region costs the *sum* of
    # its tasks instead of the maximum -- measurably so: a 4-rank stencil sweep
    # spent 66 of 74 ms of planning parked in slot transfers, exactly the time
    # its peers were computing.
    #
    # Withholding submission until planning is done keeps every rank computing
    # nothing while it plans, so the rendezvous chain runs at metadata speed and
    # the tasks then execute concurrently across ranks.
    #
    # That is the right trade for a region of up to `DATADEPS_UNIFORM_DEFER_MAX`
    # tasks, whose planning is short. For a larger one planning and execution run
    # back to back instead of overlapping: a 5984-task Cholesky (8192^2, 256^2
    # tiles) on one rank started its first task 0.97 s in and finished at 1.84 s;
    # streaming the tasks through the asynchronous submitter finishes at 1.58 s.
    # Planning then competes with the running tasks for threads, so the
    # rendezvous are slower, but the overlap is worth more than that.
    submit_queue = if uniform_execution() && DATADEPS_UNIFORM_DEFER[] &&
                      length(seen_tasks) <= DATADEPS_UNIFORM_DEFER_MAX
        BatchedEnqueueQueue(wait_all_queue, queue_lock; limit=typemax(Int))
    else
        # Non-uniform (Distributed) still wants its tasks running while the rest
        # of the region is planned, so it keeps a small batch rather than
        # withholding everything, and submits each batch off the planning thread
        # when there is a thread to submit on (submission is otherwise the single
        # largest item in this path's per-task cost, and it needs nothing from the
        # planner). With one thread the handoff has nowhere to run and only adds
        # a reschedule per batch, so batch in place instead.
        if Threads.nthreads() > 1
            AsyncEnqueueQueue(wait_all_queue, queue_lock)
        else
            BatchedEnqueueQueue(wait_all_queue, queue_lock)
        end
    end
    # Shared state already tracks global ownership/history like flat
    # `distribute_tasks!`. Do not pass `registry` as `ownership`: sync/commit
    # would fight the single-state history, and the epilogue must then ignore
    # the registry too (see `distribute_tasks_hierarchical!`).
    ownership = nothing

    for pid in 1:n_partitions
        local_procs = partition_procs[pid]
        if isempty(partitions[pid]) || isempty(local_procs)
            temp_queues[pid] = DataDepsTaskQueue(wait_all_queue; scheduler=similar(queue.scheduler))
            local_scopes[pid] = DefaultScope()
            continue
        end
        local_scope = UnionScope(map(ExactScope, local_procs))
        local_scopes[pid] = local_scope
        temp_queues[pid] = DataDepsTaskQueue(submit_queue; scheduler=similar(queue.scheduler))
    end

    topo = datadeps_launch_order(dag, !isempty(value_dep_verts))

    # Copy tasks spawned from within `distribute_task!` go through the same queue
    # as the tasks they serve, so that they are held (or not) alongside them.
    window = DATADEPS_SLOT_WINDOW
    windowed = window > 1 && uniform_execution() &&
               datadeps_schedule_is_stateless(queue.scheduler)
    win_verts = Int[]
    win_procs = Processor[]
    with_options(; task_queue=submit_queue) do
        try
            i = 1
            while i <= length(topo)
                # Gather the next window of vertices (at most one when not
                # windowed). A vertex taking an in-region producer's value starts
                # a window: that producer must have been submitted before the
                # vertex is prepared, so nothing may be placed ahead of the flush.
                empty!(win_verts)
                while i <= length(topo) && length(win_verts) < (windowed ? window : 1)
                    v = topo[i]
                    isempty(partition_procs[vertex_to_partition[v]]) && (i += 1; continue)
                    isempty(win_verts) || !(v in value_dep_verts) || break
                    push!(win_verts, v)
                    i += 1
                end
                isempty(win_verts) && continue
                windowed && schedule_slot_window!(
                    shared_state, task_metas, win_verts, win_procs,
                    temp_queues, local_scopes, partition_procs, vertex_to_partition)
                for (k, v) in enumerate(win_verts)
                    pid = vertex_to_partition[v]
                    local_procs = partition_procs[pid]
                    # A task taking an in-region task's *value* as an argument has
                    # `distribute_task!` `fetch` that producer, so it must really
                    # have been submitted; its own turn is topologically earlier.
                    v in value_dep_verts && maybe_flush_batch!(submit_queue)
                    write_num = _schedule_vertex!(
                        v, pid, temp_queues[pid], shared_state, local_procs,
                        local_scopes[pid], dag, seen_tasks, vertex_to_partition, schedule,
                        proc_to_scope_lfus[pid], write_num, ownership;
                        pre_proc=windowed ? win_procs[k] : nothing)
                end
            end
        finally
            finish_submitter!(submit_queue)
        end
    end

    return (DataDepsState[shared_state], write_num)
end

struct LockedEnqueueQueue <: AbstractTaskQueue
    inner::AbstractTaskQueue
    lock::ReentrantLock
end
datadeps_managed_queue(q::LockedEnqueueQueue) = datadeps_managed_queue(q.inner)
function enqueue!(leq::LockedEnqueueQueue, pair::DTaskPair)
    @lock leq.lock enqueue!(leq.inner, pair)
end
function enqueue!(leq::LockedEnqueueQueue, pairs::Vector{DTaskPair})
    @lock leq.lock enqueue!(leq.inner, pairs)
end

# Parallel partition scheduling wraps errors in TaskFailedException /
# CompositeException via `@sync`/`Threads.@spawn`. Unwrap so callers and tests
# see the root `SchedulingException` / scheduler error.
function _unwrap_partition_exception(e)
    while true
        if e isa CompositeException && !isempty(e.exceptions)
            e = e.exceptions[1]
        elseif e isa TaskFailedException
            e = something(e.task.exception, e)
        else
            return e
        end
    end
end

"""
    _hierarchical_schedule_cache_lookup(scheduler, seen_tasks)
        -> (dag_spec::DAGSpec, schedule::Union{Dict{DTask,Processor},Nothing}, stale)

Build the whole-region `DAGSpec` and look for a cached schedule matching it.
Returns the spec (needed later to key the cache on a miss), the recovered
task-to-processor mapping or `nothing` if nothing reusable matched, and any
matching provisional plan, which the replan replaces (see
`datadeps_plan_informed`).

This deliberately does *not* compute a schedule on a miss: under hierarchical
partitioning, planning happens per partition, over that partition's own
processors. The whole-region spec exists only as the cache key that ties those
per-partition results back together.
"""
function _hierarchical_schedule_cache_lookup(scheduler::DataDepsScheduler,
                                             seen_tasks::Vector{DTaskPair})
    dag_spec = DAGSpec()
    datadeps_uses_aot(scheduler) || return dag_spec, nothing, nothing
    for (spec, task) in seen_tasks
        dag_add_task!(dag_spec, spec, task) || break
    end
    isempty(dag_spec) && return dag_spec, nothing, nothing

    found, stale = _schedule_cache_find(scheduler, datadeps_schedule_cache(scheduler), dag_spec)
    found === nothing && return dag_spec, nothing, stale
    @dagdebug nothing :spawn_datadeps "Found matching hierarchical DAG spec!"
    schedule = Dict{DTask,Processor}()
    for (id, proc) in found.id_to_proc
        uid = dag_spec.id_to_uid[id]
        idx = findfirst(pair -> pair.task.uid == uid, seen_tasks)
        idx === nothing && continue
        schedule[seen_tasks[idx].task] = proc
    end
    return dag_spec, schedule, nothing
end

"""
    _hierarchical_persist_schedule!(scheduler, dag_spec, partition_schedules)

Merge every partition's task-to-processor assignments and cache them under the
whole-region `dag_spec`, so a later equivalent region can recover the full
schedule in one lookup instead of replanning each partition.
"""
function _hierarchical_persist_schedule!(scheduler::DataDepsScheduler,
                                         dag_spec::DAGSpec,
                                         partition_schedules::Vector{Dict{DTask,Processor}},
                                         stale::Union{DAGSpecSchedule,Nothing}=nothing)
    isempty(dag_spec) && return
    spec_schedule = DAGSpecSchedule(stale === nothing &&
                                    !datadeps_plan_informed(scheduler, dag_spec))
    for idx in eachindex(partition_schedules)
        isassigned(partition_schedules, idx) || continue
        for (task, proc) in partition_schedules[idx]
            id = get(dag_spec.uid_to_id, task.uid, nothing)
            id === nothing && continue
            spec_schedule.id_to_proc[id] = proc
        end
    end
    isempty(spec_schedule.id_to_proc) && return
    _schedule_cache_store!(datadeps_schedule_cache(scheduler), dag_spec, spec_schedule, stale)
    return
end

"""
    distribute_tasks_hierarchical!(queue, ddctx)

Main entry point for hierarchical scheduling. Runs the 4-phase pipeline:
1. Parallel aliasing construction
2. DAG construction
3. Partitioning (by Distributed-worker / MPI-rank affinity, or across local
   procs on one owner)
4. Per-partition scheduling via `distribute_task!`

Each partition assigns processors with its own `DataDepsScheduler` shard over
just its processors (see `schedule_partition_full!`); there is no global
scheduling pass or global synchronization, which is what allows this to scale
under Distributed. Both drivers use `distribute_task!` for argument preparation
and `DataDepsScheduler` dispatch; the old single-worker "batch enqueue with DAG
syncdeps only" path is intentionally not used (it skipped `distribute_task!` and
broke `ChunkView` / custom schedulers).

Under uniform execution (MPI), Phase 4 runs sequentially on the root task so
SPMD tag / `MPIRefID` allocation stays deterministic across ranks.
"""
function distribute_tasks_hierarchical!(queue::DataDepsTaskQueue, ddctx::DataDepsContext)
    seen_tasks = queue.seen_tasks
    if isempty(seen_tasks)
        report_hier_stats(0, 0, 0)
        return
    end

    # Match flat `distribute_tasks!`: acceleration-aware processor enumeration
    # (Distributed `OSProc`s, or MPI `MPIOSProc`s → `MPIProcessor`s).
    accel = current_acceleration()
    accel_procs = filter(procs(Sch.eager_context())) do proc
        accel_matches_proc(accel, proc)
    end
    all_procs = unique(vcat([collect(get_processors(gp)) for gp in accel_procs]...))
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

    # With a single owner, partitioning buys parallel planning and nothing else
    # (see `HIER_TASKS_PER_PARTITION`). A region too small to fill more than one
    # partition would pay for the extra prescan/DAG/partition phases and the
    # per-partition state without ever running two planners at once, so plan it
    # flat instead. Multi-owner regions always partition: there the split is by
    # data ownership, not a throughput heuristic.
    if !uniform_execution(accel) &&
       allequal(partition_affinity_id(proc) for proc in all_procs) &&
       single_owner_partition_count(length(seen_tasks), length(all_procs)) == 1
        return distribute_tasks!(queue, ddctx)
    end

    return _distribute_tasks_hierarchical!(queue, seen_tasks, accel, all_procs, ddctx)
end

function _distribute_tasks_hierarchical!(queue::DataDepsTaskQueue,
                                         seen_tasks::Vector{DTaskPair},
                                         accel::Acceleration,
                                         all_procs::Vector{<:Processor},
                                         ddctx::DataDepsContext)
    # Phase 1: Collect arguments and compute aliasing in parallel
    task_metas, unique_arg_ws = @hier_phase prescan collect_aliased_args(seen_tasks)
    slot_region = SLOT_REUSE_REGION[]
    if slot_region !== nothing
        union!(slot_region.eligible, slot_reuse_eligible_args(keys(unique_arg_ws)))
    end
    _lookup, ainfos_overlaps, arg_to_ainfo =
        @hier_phase aliasing build_aliasing_parallel(unique_arg_ws, task_metas)

    # Phase 2: Build dependency DAG
    dag = @hier_phase dag build_dependency_dag(task_metas, arg_to_ainfo, ainfos_overlaps)

    # Plan the whole region over every processor *before* partitioning, so the
    # plan chooses each task's owner (see `partition_dag`). Only worth doing
    # when there is more than one owner to choose between; a single owner's
    # partitions are planned individually below. `datadeps_build_schedule!`
    # consults and fills the plan cache, and under uniform execution makes the
    # one exchange every rank must make at this same point.
    # The planner is told how fast this path will release the tasks it places
    # (see `DATADEPS_HIER_LAUNCH_NS_PER_TASK`).
    region_plan = if datadeps_uses_aot(queue.scheduler) &&
                     length(unique(partition_affinity_id.(all_procs))) > 1
        region_scope = UnionScope(map(ExactScope, all_procs))
        release_ns = DATADEPS_HIER_LAUNCH_NS_PER_TASK[]
        _rdag, sched = @hier_phase plan with(DATADEPS_RELEASE_NS => release_ns) do
            datadeps_build_schedule!(queue.scheduler, seen_tasks, all_procs, region_scope)
        end
        sched
    else
        nothing
    end

    # Phase 3: Partition the DAG
    vertex_to_partition, n_partitions, partition_procs, multi_owner =
        @hier_phase partition partition_dag(dag, task_metas, all_procs; schedule=region_plan)

    # Detect backing chunks shared across partitions in different memory spaces.
    # These need runtime ownership transfer to avoid split-brain concurrent
    # writes; `nothing` when all partitions share one space (single-owner).
    partition_space = MemorySpace[only(memory_spaces(first(pp))) for pp in partition_procs]
    registry = build_shared_chunk_registry(task_metas, vertex_to_partition, partition_space)

    # Vertices whose `distribute_task!` will `fetch` an in-region producer's
    # value, and so cannot run until that producer has actually been submitted.
    value_dep_verts = Set{Int}(v for v in 1:length(task_metas)
                                 if !isempty(task_metas[v].value_deps))

    # Group vertices by partition
    partitions = [Int[] for _ in 1:n_partitions]
    for v in 1:length(seen_tasks)
        pid = vertex_to_partition[v]
        push!(partitions[pid], v)
    end

    queue_lock = ReentrantLock()
    task_submitted = [Base.Event() for _ in 1:length(seen_tasks)]
    wait_all_queue = get_options(:task_queue)

    # Phase 4: per-partition scheduling. Two strategies:
    #
    #  * Shared state, sequential (`schedule_partitions_sequential!`): one
    #    `DataDepsState` for the whole region, planned on the root task in global
    #    topological order. Processor assignment stays partition-local, so worker
    #    / rank affinity is preserved, but planning does not run in parallel.
    #
    #  * Per-partition state, parallel (`schedule_partition_full!`): each
    #    partition plans concurrently on its own task with its own state.
    #
    # Uniform execution (MPI) requires the sequential form so `to_tag` / generic
    # `MPIRefID` allocation is SPMD-deterministic and cross-partition deps cannot
    # deadlock.
    #
    # It is also required for *every* multi-owner region. Per-partition states
    # each maintain their own `arg_owner` / `arg_history` / `arg_current` and
    # their own physical slot per (chunk, space). That bookkeeping is keyed by
    # memory *space*, so it cannot represent "two different buffers for one chunk
    # in one space" -- which is exactly what two partitions produce for a chunk
    # they both touch (`slot_is_already_in_place` refuses to reuse a chunk homed
    # on another process, so each partition allocates its own slot). The
    # `SharedChunkRegistry` hand-off patches ownership across that boundary but
    # cannot repair the currency tracking: the region-end write-back concludes
    # the origin is already up to date and silently drops the final writes. A
    # differential test (random datadeps DAGs, flat vs hierarchical, data spread
    # across workers) reproduces this within two tasks:
    #     copyto!(Out(B), In(A)); B .+= 1     # B homed on another worker
    #
    # N.B. The condition is the *number of distinct memory spaces*, deliberately
    # not `registry !== nothing` and not `multi_owner`:
    #
    #  * `registry !== nothing` is too weak. The registry keys on the argument
    #    object, so a `ChunkView` and the `Chunk` it views are separate keys and
    #    their sharing goes undetected -- a 3-worker differential case diverges
    #    exactly that way. Worse, in the single-owner branch every partition gets
    #    the *same* `local_procs`, so `partition_space` (built from each
    #    partition's first proc) is uniform and the registry is never even built.
    #  * `multi_owner` is also too weak: one worker hosting both CPU and GPU
    #    processors is single-owner, yet its partitions still span several memory
    #    spaces and can each hold a distinct slot for one chunk.
    #
    # Requiring a single memory space across `all_procs` covers both, and is the
    # precise condition under which "one slot per (chunk, space)" makes the
    # space-keyed bookkeeping exact. It subsumes `multi_owner`, since procs on
    # different workers necessarily live in different `CPURAMMemorySpace`s.
    # See PERF(hier-2)/(hier-3).
    exec_spaces = unique(Iterators.flatten(memory_spaces(proc) for proc in all_procs))
    use_shared_state = uniform_execution(accel) || length(exec_spaces) > 1
    # Unless the region was planned above, look for a cached AOT schedule for
    # the region as a whole before doing any per-partition planning; on a hit
    # each partition just filters it, and no partition-local AOT runs at all.
    region_uids = Set{UInt}(pair.task.uid for pair in seen_tasks)
    region_dag_spec, precomputed_schedule, stale_schedule = if region_plan === nothing
        _hierarchical_schedule_cache_lookup(queue.scheduler, seen_tasks)
    else
        DAGSpec(), nothing, nothing
    end

    partition_schedules = Vector{Dict{DTask,Processor}}(undef, n_partitions)

    # Carry-in / publish-back (Phase 7b). The shared-state branch below plans
    # directly against `ddctx.state`/`ddctx.write_num` instead of a fresh,
    # region-scoped `DataDepsState()`, exactly like flat `distribute_tasks!`
    # (queue.jl) does: region N+1's planning sees region N's
    # `arg_owner`/`arg_current`/`ainfos_owner`/`ainfos_readers` directly (carry-in,
    # for free -- it's literally the same `Dict`s), and its epilogue defers
    # write-back/free into `ddctx.pending_writeback`/`ddctx.pending_free`
    # (`defer_writeback_and_free!`, queue.jl) instead of copying-from-and-freeing
    # immediately (publish-back). This is what lets
    # `spawn_datadeps(hierarchical=true (the default), sync=false)` pipeline at
    # all -- see `spawn_datadeps`'s N.B. on why it no longer forces `sync=true`.
    #
    # The *other* strategy (parallel per-partition planning, `schedule_partition_full!`,
    # only reachable when every processor shares one memory space -- see the
    # N.B. above `exec_spaces`) does not participate. Its `n_partitions`
    # independent, from-scratch `DataDepsState`s each number their own writes
    # from 1, and those numbers are not comparable across partitions (see
    # `_hierarchical_max_write_num` and the cross-partition merge in
    # `_hierarchical_copy_from_and_free!` below) -- let alone to
    # `ddctx.write_num`. That merge is already the reconciliation this strategy
    # needs, and it is deliberately kept entirely internal to one region rather
    # than extended to survive across regions: doing so would need either
    # giving every partition a disjoint slice of `ddctx.write_num` up front
    # (moot, since rank-uniformity is not a concern here -- this strategy only
    # runs when `!uniform_execution()` -- but partition sizes also are not
    # known before scheduling starts) or a truly shared, lockable state
    # (PERF(hier-2) already found not worth it: this strategy's reason to exist
    # is spreading *planning* CPU cost across partitions, which a shared lock
    # would simply re-serialize). And this strategy only ever runs for a
    # single memory space, where this phase's own measurements found
    # cross-region pipelining delivers ~zero benefit anyway (nothing to elide
    # a copy to). So it isn't worth the risk here; it keeps exactly its
    # pre-Phase-7b behavior instead, a synchronous island:
    #  * A full drain *before* planning, of anything an earlier region (of
    #    either strategy, or flat) left outstanding on this context. Its
    #    from-scratch states have no way to discover a still in-flight
    #    producer for an argument they're about to touch (they never consult
    #    `ddctx.state`), so without this, a race -- not just stale data, an
    #    actual missing syncdep -- is possible.
    #  * A full drain *after* its own (still eager) copy-from-and-free
    #    epilogue, so it never *leaves* untracked in-flight work of its own for
    #    a later region (of either strategy) to race against either.
    # Both drains are full, not partial: partial tracking is exactly the
    # machinery this strategy is opting out of participating in.
    if !use_shared_state
        _do_synchronize!(ddctx; write_back=true, free=true, gpu_sync=:fence,
                         check_errors=true, wrap_errors=false, from_owner=true)
        # The drain just evicted this region's own backtrace entry (it keeps
        # only a failing region's); restore it so a failure discovered later
        # in *this* region can still be attributed to its call site.
        @lock ddctx.lock ddctx.region_bt[ddctx.region_id] = backtrace()
    elseif !isdefined(ddctx, :state)
        ddctx.state = DataDepsState()
    end

    partition_states, shared_write_num = @hier_phase schedule try
        if use_shared_state
            # This path shares one `DataDepsState` across partitions and walks
            # the whole DAG in topological order, so it takes one *region-wide*
            # schedule rather than per-partition ones: planned over `all_procs`
            # on a miss, or recovered from the cache on a hit.
            # N.B. Planning here is not optional. This branch is taken whenever
            # `all_procs` spans more than one memory space -- i.e. every
            # multi-worker run, which is exactly where placement matters most.
            # Leaving the schedule empty would silently reduce every AOT
            # scheduler to JIT round-robin there.
            shared_schedule = if region_plan !== nothing
                # Multi-owner: planned before partitioning, and the partitions
                # follow the plan, so every assignment is within its
                # partition's `local_procs`.
                region_plan
            elseif precomputed_schedule !== nothing
                # The same exchange `datadeps_build_schedule!` makes on a miss,
                # so every rank makes exactly one either way.
                uniform_aot_schedule!(accel, precomputed_schedule, seen_tasks, all_procs)
            else
                region_scope = UnionScope(map(ExactScope, all_procs))
                _rdag, sched = datadeps_build_schedule!(queue.scheduler, seen_tasks,
                                                        all_procs, region_scope)
                sched
            end
            # `datadeps_build_schedule!` already cached what it computed, keyed
            # on the region DAG, so there is nothing further to persist below.
            # N.B. `_schedule_vertex!` drops any assignment naming a processor
            # outside its partition's `local_procs`, which can only happen
            # for a single-owner region whose `all_procs` changed since the
            # plan was cached.
            for pid in 1:n_partitions
                partition_schedules[pid] = Dict{DTask,Processor}()
            end
            launch_start = time_ns()
            states = schedule_partitions_sequential!(
                queue, queue_lock, partitions, dag, seen_tasks,
                partition_procs, vertex_to_partition, registry,
                wait_all_queue, value_dep_verts, shared_schedule, ddctx, task_metas)
            record_hier_launch_rate!(length(seen_tasks), time_ns() - launch_start)
            states
        else
            states = Vector{DataDepsState}(undef, n_partitions)
            @sync for pid in 1:n_partitions
                Threads.@spawn begin
                    batch_queue = ConcurrentEnqueueQueue(wait_all_queue, queue_lock)
                    # Copy tasks spawned from within `distribute_task!` pick the
                    # queue up from options, so they batch alongside their task.
                    with_options(; task_queue=batch_queue) do
                        try
                            states[pid], partition_schedules[pid] = schedule_partition_full!(
                                queue, batch_queue, pid, partitions[pid],
                                dag, seen_tasks,
                                partition_procs[pid], vertex_to_partition,
                                task_submitted, value_dep_verts,
                                region_uids, registry, ddctx;
                                precomputed_schedule
                            )
                        finally
                            flush_batch!(batch_queue)
                        end
                    end
                end
            end
            (states, nothing)
        end
    catch e
        rethrow(_unwrap_partition_exception(e))
    end

    # Merge the per-partition assignments and cache them under the whole-region
    # DAG, so an equivalent region next time skips partition-local planning.
    if precomputed_schedule === nothing && !use_shared_state
        _hierarchical_persist_schedule!(queue.scheduler, region_dag_spec,
                                        partition_schedules, stale_schedule)
    end

    if use_shared_state
        # Publish-back: defer instead of copying-from-and-freeing now. `only`
        # is always valid -- `schedule_partitions_sequential!` always returns a
        # one-element vector -- and it *is* `ddctx.state` (the carry-in
        # above), not a region-scoped copy, so there is nothing left to merge:
        # the next region that also takes this branch sees these facts
        # directly, the same way two consecutive flat regions do.
        state = only(partition_states)
        @assert state === ddctx.state "Shared-state hierarchical scheduling must plan directly against ddctx.state"
        @hier_phase epilogue begin
            retain_reusable_slots!(state)
            @lock ddctx.lock union!(ddctx.pending_retained_slots, ddctx.slots.retained)
            defer_writeback_and_free!(ddctx, state, shared_write_num)
        end
    else
        # Does not commit into `registry` from this branch either
        # (`ownership=nothing` was passed to `schedule_partition_full!` above);
        # copy-back therefore uses each partition's own full history (same as
        # flat), which is why `registry` is always `nothing` here in practice
        # (single memory space; see `build_shared_chunk_registry`) -- see the
        # "Cross-partition chunk ownership" dead-code note above.
        @hier_phase epilogue _hierarchical_copy_from_and_free!(
            partition_states, length(partition_states), registry)
        _do_synchronize!(ddctx; write_back=true, free=true, gpu_sync=:fence,
                         check_errors=true, wrap_errors=false, from_owner=true)
    end
    report_hier_stats(length(seen_tasks), length(unique_arg_ws), n_partitions)
    return
end

function _hierarchical_max_write_num(state::DataDepsState, arg_w::ArgumentWrapper)
    wn = 0
    if haskey(state.arg_history, arg_w)
        for entry in state.arg_history[arg_w]
            wn = max(wn, entry.write_num)
        end
    end
    return wn
end

function _hierarchical_copy_from!(state::DataDepsState, arg_w::ArgumentWrapper, write_num::Int)
    haskey(state.arg_origin, arg_w.arg) || return
    origin_space = state.arg_origin[arg_w.arg]
    # Mirror flat `distribute_tasks!`: when the origin still holds a fully-current
    # replica -- the argument was only read, or copies merely propagated it back --
    # the write-back is pure overhead, so elide it. `compute_remainder_for_arg!`
    # makes the same check, mid-region too; it is repeated here only to skip the call.
    #
    # N.B. `arg_current` is per-partition state. A partition only records a space
    # as current for an argument it actually planned, so this cannot elide a
    # write-back owed by a *different* partition: shared (multi-partition) chunks
    # are written back from the registry's authoritative `owner_state` above, and
    # private chunks are written back from their last-writer partition's state.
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
        # Emit the same elision event as flat `distribute_tasks!`. Consumers of
        # the log (e.g. dataflow validation) treat this as the argument coming to
        # rest at its origin; without it an elided write-back looks like data
        # stranded in the remote space. `thunk_id=0` marks it as a non-task flow.
        @dagdebug nothing :spawn_datadeps "Skipped copy-from (up-to-date): $origin_space"
        arg = arg_w.arg
        ctx = Sch.eager_context()
        if !(ctx.log_sink isa TimespanLogging.NoOpLog)
            id = rand(UInt)
            @logstart ctx LogDatadepsCopySkip LogDatadepsCopySkipId(id) nothing
            @logfinish ctx LogDatadepsCopySkip LogDatadepsCopySkipId(id) (;thunk_id=0, from_space=origin_space, to_space=origin_space, arg_w, from_arg=arg, to_arg=arg)
        end
    end
    return
end

# Deterministic sort key for shared-chunk registry / free-list iteration so
# SPMD ranks enqueue copy-back and free tasks in the same order.
_hierarchical_chunk_sort_key(chunk::Chunk) = (short_name(chunk.space), hash(chunk.handle))
_hierarchical_chunk_sort_key(chunk) = ("", _identity_hash(chunk))

function _hierarchical_copy_from_and_free!(partition_states::Vector{DataDepsState}, n_partitions::Int,
                                           registry::Union{SharedChunkRegistry,Nothing})
    # 1. Shared chunks: DEAD -- `registry` is always `nothing` here (see the
    #    "Cross-partition chunk ownership" note above). Kept alongside the rest
    #    of that machinery.
    #    Write back from the registry's authoritative owner state
    #    (whose per-partition history is coherent), not the cross-partition
    #    max-`write_num` heuristic below (per-partition write_nums are not
    #    comparable across partitions).
    if registry !== nothing
        shared_chunks = sort!(collect(keys(registry.entries)); by=_hierarchical_chunk_sort_key)
        for chunk in shared_chunks
            entry = registry.entries[chunk]
            state = entry.owner_state
            state === nothing && continue                       # never written
            # N.B. Do NOT skip when `owner_space == origin_space`. Sharing a
            # memory space does not mean the owner slot *is* the origin data:
            # `slot_is_already_in_place` requires the chunk to be owned by the
            # planning process, so any chunk homed on a remote worker gets a
            # freshly-allocated slot even when the slot's space equals the
            # chunk's own. Skipping there strands the final writes in that slot
            # and the user observes stale data. Let `_hierarchical_copy_from!`
            # decide: it elides via `arg_current` exactly when the origin really
            # does hold a current replica, matching flat `distribute_tasks!`.
            arg_ws = sort!(ArgumentWrapper[arg_w for (arg_w, _) in state.arg_owner if arg_w.arg === chunk];
                           by=arg_w->arg_w.hash)
            for arg_w in arg_ws
                _hierarchical_copy_from!(state, arg_w, _hierarchical_max_write_num(state, arg_w) + 1)
            end
        end
    end

    # 2. Private chunks: the last writer across partitions is the authoritative
    #    owner (shared chunks are skipped here, handled above).
    merged_arg_owner = Dict{ArgumentWrapper, Tuple{MemorySpace, Int, DataDepsState}}()
    for pid in 1:n_partitions
        state = partition_states[pid]
        for (arg_w, space) in state.arg_owner
            is_shared_chunk(registry, arg_w.arg) && continue
            wn = _hierarchical_max_write_num(state, arg_w)
            if !haskey(merged_arg_owner, arg_w) || wn > merged_arg_owner[arg_w][2]
                merged_arg_owner[arg_w] = (space, wn, state)
            end
        end
    end

    for arg_w in sort(collect(keys(merged_arg_owner)); by=arg_w->arg_w.hash)
        _space, wn, state = merged_arg_owner[arg_w]
        _hierarchical_copy_from!(state, arg_w, wn + 1)
    end

    # 3. Free Datadeps-allocated slots. For shared chunks, also sync on the final
    #    global writer: an intermediate owner's slot may still be read by a
    #    cross-partition boundary copy recorded in *another* partition's state,
    #    and the final writer transitively depends on all such copies.
    #    Iteration is sorted for SPMD-uniform free-task tagging/enqueue order.
    # N.B. `freed` spans *all* partitions, not just one: a buffer reachable from
    # several ainfos, or recorded in more than one partition's object cache, must
    # be freed exactly once. A double `unsafe_free!` is harmless on CPU (refcount
    # decrement) but releases device memory twice on GPU backends.
    #
    # N.B. The per-partition syncdep derivation below is exact only while a
    # buffer is reachable from the single partition whose cache allocated it,
    # which holds because `_sync_incoming_ownership!` (the only cross-partition
    # slot hand-off) is currently dead code. See the constraint recorded with
    # `SharedChunkRegistry` above before re-enabling parallel planning across
    # memory spaces.
    freed = IdDict{Any,Nothing}()
    for pid in 1:n_partitions
        state = partition_states[pid]
        # Claim what the next region can reuse before deciding what to free.
        retain_reusable_slots!(state)
        obj_cache = unwrap(state.ainfo_backing_chunk)
        write_num = typemax(Int) - 1

        # Map each tracked slot chunk to its ainfos, exactly as flat
        # `distribute_tasks!` does. A buffer that is not itself a tracked slot
        # is not covered by this map, and its object-cache *key* ainfo cannot
        # stand in for it (that ainfo describes the source object, in the source
        # space); `gather_free_syncdeps!` handles those from the buffer's own
        # recorded destination-space aliasing instead. Getting this wrong yields
        # an empty syncdep set, and an `unsafe_free!` that races the very tasks
        # still reading that slot -- freeing e.g. the copy-in buffer for an
        # `In(::DTask)` argument out from under its consumer.
        chunk_to_ainfos = IdDict{Any,Vector{AliasingWrapper}}()
        for (ainfo, remote_arg_ws) in state.ainfo_arg
            for remote_arg_w in remote_arg_ws
                push!(get!(Vector{AliasingWrapper}, chunk_to_ainfos, remote_arg_w.arg), ainfo)
            end
        end

        remote_spaces = sort!(collect(keys(obj_cache.values)); by=short_name)
        for remote_space in remote_spaces
            remote_proc = first(processors(remote_space))
            free_scope = ExactScope(remote_proc)
            space_entries = sort!(collect(obj_cache.values[remote_space]); by=p->hash(p.first))
            for (ainfo, remote_arg) in space_entries
                # Skip the user's original data; only free copies we allocated.
                is_original(obj_cache, remote_space, ainfo) && continue
                # Skip buffers handed to the slot cache: the next region over
                # this data expects to find them intact.
                slot_is_retained(remote_arg) && continue
                haskey(freed, remote_arg) && continue
                freed[remote_arg] = nothing
                # Arena slots retire together at the context epoch's drain.
                freed_with_its_arena(remote_arg) && continue
                free_syncdeps = Set{ThunkSyncdep}()
                buf_ainfo = stored_value_ainfo(obj_cache, remote_space, ainfo)
                gather_free_syncdeps!(state, remote_space, buf_ainfo, remote_arg,
                                      write_num, chunk_to_ainfos, free_syncdeps)
                # Dependency tracking orders nothing on an identity-less copy,
                # so wait for every task that used its slot instead.
                ainfo isa CopyKey && push_copy_users_syncdeps!(state, ainfo, free_syncdeps)
                if registry !== nothing
                    orig = get(state.remote_arg_to_original, remote_arg, nothing)
                    if orig !== nothing
                        entry = get(registry.entries, orig, nothing)
                        if entry !== nothing && entry.owner_task !== nothing
                            push!(free_syncdeps, ThunkSyncdep(entry.owner_task))
                        end
                    end
                end
                Dagger.@spawn scope=free_scope syncdeps=free_syncdeps tag=datadeps_task_tag() Dagger.unsafe_free!(remote_arg)
            end
        end
    end
end
