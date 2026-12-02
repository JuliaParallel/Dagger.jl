export DTask

# N.B. Backed by `MemPool.DFuture` rather than `Distributed.Future`, when available.
# The latter is unsafe under concurrent multithreaded access within a single process (every
# `put!`/`fetch`/`wait` mutates process-global Distributed tables and `fetch`
# auto-deletes the backing ref, which races and can block a waiter forever).
# `DFuture` signals readiness via a thread-safe `Base.Event` on the owner and
# manages lifetime via MemPool's `DRef` refcounting. See `MemPool/src/devent.jl`.

const DFuture = @static if isdefined(MemPool, :DFuture)
    MemPool.DFuture
else
    Distributed.Future
end

"A future holding the result of a `Thunk`."
struct ThunkFuture
    future::DFuture
end
ThunkFuture(x::Integer) = ThunkFuture(DFuture(x))
ThunkFuture() = ThunkFuture(DFuture())
Base.isready(t::ThunkFuture) = isready(t.future)
Base.wait(t::ThunkFuture) = Dagger.Sch.thunk_yield() do
    wait(t.future)
    return
end
# N.B. `proc` defaults to `nothing` and is only materialized as `OSProc()` when a
# `move` is actually performed: constructing an `OSProc` takes a lock and toggles
# finalizers (see `OSProc(pid)`), which is pure overhead for the common
# `move_value=false` fetches. `unwrap` is accepted (callers pass it) but unused.
# N.B. `uniform` is accepted (callers pass it) but unused; its default must not
# be `uniform_execution()`, which costs a task-local lookup + dynamic dispatch
# per fetch.
function Base.fetch(t::ThunkFuture; proc=nothing, raw=false, move_value=!raw, unwrap=!raw,
                   uniform=false, local_only=false)
    # N.B. `thunk_yield(f)` is exactly `f()` outside of a Dagger task, so skip it
    # (and the closure it would heap-allocate) when not running in one.
    error, value = if Dagger.in_task()
        Dagger.Sch.thunk_yield() do
            fetch(t.future)
        end::Tuple{Bool,Any}
    else
        fetch(t.future)::Tuple{Bool,Any}
    end
    if error
        throw(value)
    end
    if local_only
        # The result as it sits on this process, without the communication `move` would do
        return fetch_local(value)
    elseif !move_value
        return value
    else
        return move(@something(proc, OSProc()), value)
    end
end
Base.put!(t::ThunkFuture, x; error=false) = put!(t.future, (error, x))

"""
    DTaskMetadata

Represents some useful metadata pertaining to a `DTask`:
- `return_type::Type` - The inferred return type of the task
"""
mutable struct DTaskMetadata
    return_type::Type
end

"""
    DTask

Returned from `Dagger.@spawn`/`Dagger.spawn` calls. Represents a task that is
in the scheduler, potentially ready to execute, executing, or finished
executing. May be `fetch`'d or `wait`'d on at any time. See `Dagger.@spawn` for
more details.
"""
mutable struct DTask
    uid::UInt
    future::ThunkFuture
    metadata::DTaskMetadata
    # Result placeholder of a task this process never built a `Thunk` for (see
    # `elide_task!`); `nothing` for every ordinary task.
    stub::Any
    # Rank/worker known to own this task's result at spawn time, `-1` when unknown
    owner::Int
    # Rank/worker the placement code (`emit_chunk_tasks!`) put this task's result on, `-1` when
    # not known at spawn time. Unlike `owner` it changes nothing about `fetch`; it only lets an
    # acceleration decide about the *consumers* of the result (see `note_chunk_placement!`).
    placed::Int
    owner_elision::Any
    thunk_ref::DRef

    DTask(uid, future, metadata) = new(uid, future, metadata, nothing, -1, -1, nothing)
end

"The `stub` of a task that ran on the owner-computes path (a lowered `spawn_datadeps` region): there is no Thunk, and the result lives on rank `rank`."
struct TileStub
    rank::Int
end
const EagerThunk = DTask

# A DTask is an ownership handle, not an inline copy of its result. In
# particular, DFuture's local cache is deliberately omitted by its serializer.
# Following that cache with summarysize can walk an entire captured failure
# graph when a task returns this handle as a value. Account for the handle;
# the backing task and result retain their own MemPool accounting/lifetimes.
MemPool.approx_size(t::DTask) = sizeof(t)

Base.isready(t::DTask) = isready(t.future)
Base.istaskdone(t::DTask) = isready(t.future)
Base.istaskstarted(t::DTask) = t.stub !== nothing || isdefined(t, :thunk_ref)
function Base.wait(t::DTask)
    if !istaskstarted(t)
        throw(ConcurrencyViolationError("Cannot `wait` on an unlaunched `DTask`"))
    end
    wait(t.future)
    return
end
function Base.fetch(t::DTask; raw=false, move_value=!raw, unwrap=!raw, uniform=false,
                   local_only=false)
    if !istaskstarted(t)
        throw(ConcurrencyViolationError("Cannot `fetch` an unlaunched `DTask`"))
    end
    if t.owner >= 0 && !local_only
        # The owner learns of a failure from its own task, every other process from
        # a message, and a fetch must do the same on all of them: see
        # `fetch_failed_uniform!`
        value = try
            fetch(t.future; move_value=false, unwrap=false, uniform)
        catch
            move_value && fetch_failed_uniform!(current_acceleration())
            rethrow()
        end
        return move_value ? move(OSProc(), value) : value
    end
    return fetch(t.future; move_value, unwrap, uniform, local_only)
end
function waitany(tasks::Vector{DTask})
    if isempty(tasks)
        return
    end
    cond = Threads.Condition()
    done = Ref(false)
    for task in tasks
        Sch.errormonitor_tracked("waitany listener", Threads.@spawn begin
            wait(task)
            @lock cond begin
                done[] = true
                notify(cond)
            end
        end)
    end
    @lock cond begin
        while !done[]
            wait(cond)
        end
    end
    return
end
function waitall(tasks::Vector{DTask})
    if isempty(tasks)
        return
    end
    @sync for task in tasks
        Threads.@spawn begin
            wait(task)
            @lock cond notify(cond)
        end
    end
    return
end
function Base.show(io::IO, t::DTask)
    status = if istaskstarted(t)
        isready(t) ? "finished" : "running"
    else
        "not launched"
    end
    print(io, "DTask ($status)")
end
istask(t::DTask) = true
_tile_rethrow_syncdep(error) = throw(error)
function Base.convert(::Type{ThunkSyncdep}, task::Dagger.DTask)
    if task.stub isa TileStub
        # Lowered tasks have completed futures but no scheduler thunk. Success
        # needs no edge. A failed ordinary proxy preserves normal syncdep
        # semantics: construction succeeds and the later dependent fails.
        try
            fetch(task; move_value=false, unwrap=false)
        catch error
            return ThunkSyncdep(spawn(_tile_rethrow_syncdep, error))
        end
        return ThunkSyncdep()
    end
    return ThunkSyncdep(ThunkID(task.uid, isdefined(task, :thunk_ref) ? task.thunk_ref : nothing))
end
ThunkSyncdep(task::DTask) = convert(ThunkSyncdep, task)

function eager_next_id()
    if myid() == 1
        return UInt64(next_id())
    else
        return remotecall_fetch(eager_next_id, 1)::UInt64
    end
end

# Under uniform (SPMD) execution, task IDs feed rank-uniform MPI tags, so every rank
# must allocate the same IDs in the same order. A task that opts out of uniform
# execution (e.g. `acceleration=DistributedAcceleration()` inside `accelerate!(:mpi)`)
# is spawned by one rank only; it draws from a separate, disjoint range so that it
# does not shift the IDs of later uniform tasks.
const LOCAL_ID_START = typemax(Int) ÷ 2
const LOCAL_ID_COUNTER = Threads.Atomic{Int}(LOCAL_ID_START)
function eager_next_id(spec)
    accel = spec.options.acceleration
    # A rank-local parent's kernel runs with its Distributed acceleration.
    # Its children must retain the local ID range even though the ambient
    # acceleration no longer identifies the MPI context that spawned it.
    local_parent = in_task() && task_id() >= LOCAL_ID_START
    if accel !== nothing && !uniform_execution(accel) &&
       (uniform_execution(current_acceleration()) || local_parent)
        return UInt64(Threads.atomic_add!(LOCAL_ID_COUNTER, 1))
    end
    return eager_next_id(accel)
end

# The id of a task is allocated from a counter that belongs to its acceleration; the default
# is the one global counter. An acceleration whose tasks are not seen by every process (a
# rank-local task graph under MPI) must not draw from the counter that the ids of the shared
# tasks, and so their MPI tags, are derived from.
eager_next_id(::Union{Acceleration,Nothing}) = eager_next_id()
