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
function Base.fetch(t::ThunkFuture; proc=nothing, raw=false, move_value=!raw, unwrap=!raw, uniform=false)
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
    if !move_value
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
    thunk_ref::DRef

    DTask(uid, future, metadata) = new(uid, future, metadata)
end

const EagerThunk = DTask

Base.isready(t::DTask) = isready(t.future)
Base.istaskdone(t::DTask) = isready(t.future)
Base.istaskstarted(t::DTask) = isdefined(t, :thunk_ref)
function Base.wait(t::DTask)
    wait_unordered(t)
    # The task may have written device memory the caller can reach
    gpu_order_caller()
    return
end
function Base.fetch(t::DTask; raw=false, move_value=!raw, unwrap=!raw, uniform=false)
    value = fetch_unordered(t; move_value, unwrap, uniform)
    gpu_order_caller()
    return value
end
# `wait`/`fetch` without `gpu_order_caller`, for a caller that waits on many
# tasks and orders its GPU queues once afterwards (`wait_all`)
function wait_unordered(t::DTask)
    if !istaskstarted(t)
        throw(ConcurrencyViolationError("Cannot `wait` on an unlaunched `DTask`"))
    end
    wait(t.future)
    return
end
function fetch_unordered(t::DTask; move_value, unwrap, uniform=false)
    if !istaskstarted(t)
        throw(ConcurrencyViolationError("Cannot `fetch` an unlaunched `DTask`"))
    end
    return fetch(t.future; move_value, unwrap, uniform)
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
"""
    waitfirst(tasks::AbstractVector{<:DTask}; cancel::Bool=false) -> DTask

Waits until at least one task in `tasks` has finished, and returns that task.

A task that failed counts as finished. As with `wait`, `waitfirst` does not
throw for it; `fetch` on the returned task rethrows its error (see
[`fetchfirst`](@ref)).

The tasks are first scanned in order, and the first one seen to have finished
is returned. If none has, the first one reported to finish after that is
returned; which of several tasks finishing at nearly the same time is returned
is unspecified.

With `cancel=true`, every other task in `tasks` that has not finished by then
is cancelled with [`Dagger.cancel!`](@ref), in one batch and without a warning.
A task that finishes before the cancellation reaches it keeps its own result.

Throws an `ArgumentError` if `tasks` is empty, and a `ConcurrencyViolationError`
if a task in `tasks` has not been launched yet (as `wait` does). If waiting on
the task that would be returned throws instead (for example, because the
worker that owns it has exited), that exception is thrown before anything is
cancelled; such an error while waiting on another task, after a task has been
chosen, does not change the outcome.

Unless some task has already finished when it is called, `waitfirst` starts one
small listener task per entry of `tasks`. Without `cancel=true`, the listeners
on the other tasks keep waiting until those tasks finish, so repeated calls on
tasks that never finish accumulate listeners.

Inside a Dagger task, `waitfirst` gives up the task's processor while it
waits, and takes it back before returning or throwing, as `fetch` does. If
another task is holding that processor by then, `waitfirst` waits for it. With
`cancel=true`, the other tasks in `tasks` are cancelled first, so none of them
can hold it up; an error from waiting cancels nothing.

```julia
ts = [Dagger.@spawn sleep(s) for s in (3, 1, 2)]
t = Dagger.waitfirst(ts)  # the first of them to finish
```
"""
waitfirst(tasks::AbstractVector{<:DTask}; cancel::Bool=false) =
    _waitfirst(tasks, cancel, wait)
# `waitfn` is how a listener waits on its task: `wait`, except in tests, which
# use it to observe or fail that wait deterministically
function _waitfirst(tasks::AbstractVector{<:DTask}, cancel::Bool, waitfn)
    isempty(tasks) && throw(ArgumentError("`waitfirst` requires at least one task"))
    for task in tasks
        if !istaskstarted(task)
            throw(ConcurrencyViolationError("Cannot `waitfirst` on an unlaunched `DTask`"))
        end
    end
    # The first task in `tasks` seen to have finished
    idx = findfirst(isready, tasks)
    if idx !== nothing
        # (Not named `winner`: the closure below would then share, and box, it)
        ready_task = tasks[idx]
        cancel && _waitfirst_cancel_others(tasks, ready_task)
        return ready_task
    end
    wait_and_cancel = () -> begin
        winner = _waitfirst_listen(tasks, waitfn)
        cancel && _waitfirst_cancel_others(tasks, winner)
        return winner
    end
    # Inside a Dagger task, give up this task's processor while waiting, so
    # that the tasks it waits on can run there. Keep it given up until the
    # others are cancelled: one of them may be holding the processor, and only
    # cancelling it gives the processor back.
    return in_task() ? Sch.thunk_yield(wait_and_cancel) : wait_and_cancel()
end
function _waitfirst_cancel_others(tasks::AbstractVector{<:DTask}, winner::DTask)
    losers = DTask[task for task in tasks if task !== winner && !isready(task)]
    isempty(losers) || cancel!(losers; warn=false)
    return
end
# Waits for the first task in `tasks` to finish, none of which has yet
function _waitfirst_listen(tasks::AbstractVector{<:DTask}, waitfn)
    # One listener per task reports `(idx, nothing)` once its task finishes, or
    # `(idx, Some(err))` if waiting on it threw, which does not mean the task
    # finished. The channel can hold one report per listener, so a listener
    # never waits for room in it, and it needs no closing.
    reports = Channel{Tuple{Int,Union{Nothing,Some{Any}}}}(length(tasks))
    for (idx, task) in pairs(tasks)
        listener = Task() do
            # Registered from here, not by the caller: `errormonitor` starts a
            # task of its own, which would otherwise keep the caller's dynamic
            # scope alive for as long as this listener waits
            Sch.errormonitor_tracked("waitfirst listener", current_task())
            try
                waitfn(task)
            catch err
                put!(reports, (idx, Some{Any}(err)))
                rethrow()
            end
            put!(reports, (idx, nothing))
        end
        set_task_migratable!(listener)
        # A listener may wait for a long time, and must not keep the caller's
        # dynamic scope alive meanwhile (see AGENTS.md lesson 7)
        clear_task_scope!(listener)
        schedule(listener)
    end
    idx, failure = take!(reports)
    failure === nothing || throw(something(failure))
    return tasks[idx]
end

"""
    fetchfirst(tasks::AbstractVector{<:DTask}; cancel::Bool=false)

Returns the result of the first task in `tasks` to finish, which is
`fetch(waitfirst(tasks; cancel))`. If that task failed, its error is rethrown,
as `fetch` does. See [`waitfirst`](@ref) for which task is chosen, and for the
`cancel` keyword argument.

```julia
ts = [Dagger.@spawn sleep(s) for s in (3, 1, 2)]
Dagger.fetchfirst(ts; cancel=true)  # `nothing`, once one of them finishes; the others are cancelled
```
"""
fetchfirst(tasks::AbstractVector{<:DTask}; cancel::Bool=false) =
    fetch(waitfirst(tasks; cancel))
function Base.show(io::IO, t::DTask)
    status = if istaskstarted(t)
        isready(t) ? "finished" : "running"
    else
        "not launched"
    end
    print(io, "DTask ($status)")
end
istask(t::DTask) = true
function Base.convert(::Type{ThunkSyncdep}, task::Dagger.DTask)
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
