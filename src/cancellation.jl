# DTask-level cancellation

mutable struct CancelToken
    @atomic cancelled::Bool
    @atomic graceful::Bool
    # Lazily created on first `wait` — most tokens are never waited on, and a
    # `Base.Event` costs ~5 allocations (Event + condition + lock chain)
    @atomic event::Union{Base.Event,Nothing}
    # For the Dagger task owning this token, whether its function has started,
    # is running, or has returned: where a forced cancellation may interrupt it
    # (see `interrupt_task!`)
    @atomic phase::UInt8
end
# N.B. `graceful` starts `true`: an as-yet-uncancelled token is considered
# graceful, and `cancel!(; graceful=true)` (the default, e.g. the cleanup
# cancellation issued when a task completes normally) leaves it that way. Only
# an explicit `cancel!(; graceful=false)` flips it to a forced cancellation.
# If this started `false`, every cancellation (including normal task-completion
# cleanup) would be seen as forced by `is_cancelled(; must_force=true)`,
# interrupting streaming drain threads mid-flight and dropping buffered values.
CancelToken() = CancelToken(false, true, nothing, PHASE_BEFORE)

# `CancelToken.phase` values
const PHASE_BEFORE = 0x00       # the task's function has not started yet
const PHASE_RUNNING = 0x01      # its function is running
const PHASE_AFTER = 0x02        # its function has returned or thrown
const PHASE_INTERRUPTED = 0x03  # a forced cancellation came before its function started

"""
    enter_interruptible!(token::CancelToken)

Called by a Dagger task right before it calls its function: from here on, a
forced cancellation interrupts the task (see `interrupt_task!`). Throws an
`InterruptException` instead if a forced cancellation came first.
"""
function enter_interruptible!(token::CancelToken)
    _, ok = @atomicreplace token.phase PHASE_BEFORE => PHASE_RUNNING
    ok || throw(InterruptException())
    return
end

"""
    leave_interruptible!(token::CancelToken)

Called by a Dagger task right after its function returned or threw: a forced
cancellation no longer interrupts it. The task's own cleanup, and whatever its
Julia task runs next (pooled Julia tasks run one Dagger task after another),
must never receive an `InterruptException` meant for its function.
"""
function leave_interruptible!(token::CancelToken)
    @atomic token.phase = PHASE_AFTER
    return
end

"""
    interrupt_task!(task::Task, token::CancelToken)

Throws an `InterruptException` into the function of the Dagger task owning
`token`, which runs on the Julia task `task`, for `cancel!(...; force=true)`.
Returns at once; the interrupt is delivered asynchronously:

- before the function starts: it never starts (`enter_interruptible!` throws)
- while the function runs: once it waits (`sleep`, `wait`, `fetch`, `take!`,
  I/O, a contended lock) or yields. Julia tasks are not preemptive, so a
  function that computes without yielding is interrupted only when it next
  waits, if it ever does.
- after the function returned or threw: never

A task can only be resumed with an exception while it is not running, so the
interrupt is delivered only to a task seen waiting, and in a way that cannot
race whoever else may wake it at that moment:

- On Julia versions with the wake-claim protocol (`Task.waiting_on`, Julia
  1.15), a waiting task is claimed with the same compare-and-swap that
  `notify` uses, so exactly one of the two resumes it. This works from any
  thread.
- On earlier versions, the waiting task is taken out of its wait queue without
  that queue's lock (which cannot be found from the task), as Base's own
  interrupts (`schedule(t, ex; error=true)`, `Base.throwto`) do. The delivery
  runs on the task's own thread when the task is sticky (all tasks on a
  `ThreadProc` are), so the task has certainly stopped running; a concurrent
  `notify` of the same wait can still race it, as with Base's own interrupts.

A sticky task woken without a value (by `yield`, or a `notify` with no value)
and not yet resumed is interrupted too, from its own thread. One woken with a
value is left to receive it, and is interrupted when it next waits.

`Base.throwto` is not used: across threads it fails ("cannot switch to task
running on another thread"), and when the target is not bound to a thread it
runs the target on the caller's thread while it may also be queued elsewhere.
"""
function interrupt_task!(task::Task, token::CancelToken)
    istaskdone(task) && return
    interrupter = Task(() -> _deliver_interrupt!(task, token))
    if task.sticky
        set_task_tid!(interrupter, Threads.threadid(task))
    else
        set_task_migratable!(interrupter)
    end
    # Short-lived, but not to run under the scope of whichever `cancel!` call
    # created it (see AGENTS.md lesson 7)
    clear_task_scope!(interrupter)
    schedule(interrupter)
    return
end
function _deliver_interrupt!(task::Task, token::CancelToken)
    delay = 0.001
    try
        while !istaskdone(task)
            phase = @atomic token.phase
            if phase == PHASE_BEFORE
                # Its function will not start
                _, ok = @atomicreplace token.phase PHASE_BEFORE => PHASE_INTERRUPTED
                ok && return
                continue
            end
            # Its function returned, or will not start
            phase == PHASE_RUNNING || return
            _interrupt_waiting!(task) && return
            # This runs on a sticky `task`'s own thread, where `task` is not
            # running
            task.sticky && _interrupt_runnable!(task) && return
            # Running, or woken with a value: look again later
            sleep(delay)
            delay = min(2delay, 0.1)
        end
    catch err
        # Nothing waits for this task: a failure is reported, not lost
        @error "Failed to interrupt a cancelled Dagger task" exception=(err, catch_backtrace())
    end
    return
end

# Whether `Task` has the wake-claim protocol (Julia 1.15): a waiting task
# points to its wait registration through the atomic field `waiting_on`, and
# whoever wakes it first claims the wake by swapping that field to `nothing`
const HAS_WAKE_CLAIM = hasfield(Task, :waiting_on) && isdefined(Base, :deliver_claimed_wake!)

# Resumes `task` with an `InterruptException` if it is waiting. Returns whether
# it did.
@static if HAS_WAKE_CLAIM
function _interrupt_waiting!(task::Task)
    w = @atomic :acquire task.waiting_on
    w === nothing && return false
    # The same claim as `notify`'s: if `notify` claimed it first, `task` is
    # resumed by `notify`, and is interrupted when it next waits
    _, ok = @atomicreplace task.waiting_on w => nothing
    ok || return false
    Base.deliver_claimed_wake!(task, w, InterruptException())
    return true
end
else
function _interrupt_waiting!(task::Task)
    # In a wait queue (a run queue is an `IntrusiveLinkedListSynchronized`)
    task.queue isa Base.IntrusiveLinkedList{Task} || return false
    schedule(task, InterruptException(); error=true)
    return true
end
end

# Resumes `task`, which is sticky to this thread and so not running, with an
# `InterruptException` instead of the wake it is queued with, if that wake
# carries no value (that of `yield`, or of a `notify` without a value, which is
# no different from an interrupt arriving just after it). Returns whether it
# did.
function _interrupt_runnable!(task::Task)
    q = task.queue
    # Only this thread takes `task` off its run queue, and nobody else puts a
    # task that is already queued on one
    q isa Base.IntrusiveLinkedListSynchronized{Task} || return false
    task.result === nothing || return false
    Base.list_deletefirst!(q, task)
    schedule(task, InterruptException(); error=true)
    return true
end
function cancel!(token::CancelToken; graceful::Bool=true)
    if !graceful
        @atomic token.graceful = false
    end
    @atomic token.cancelled = true
    # `cancelled` is set before the event is read; a concurrent waiter either
    # sees `cancelled` after installing its event, or its installed event is
    # visible here and gets notified
    event = @atomic token.event
    event !== nothing && notify(event)
    return
end
function is_cancelled(token::CancelToken; must_force::Bool=false)
    if token.cancelled[]
        if must_force && token.graceful[]
            # If we're only responding to forced cancellation, ignore graceful cancellations
            return false
        end
        return true
    end
    return false
end
function Base.wait(token::CancelToken)
    event = @atomic token.event
    if event === nothing
        new_event = Base.Event()
        _, installed = @atomicreplace token.event nothing => new_event
        event = installed ? new_event : (@atomic token.event)::Base.Event
    end
    # Re-check after installing: a cancel! that raced ahead of the install
    # has already set `cancelled` and may have missed our event
    is_cancelled(token) && return
    wait(event)
    return
end
# TODO: Enable this for safety
#Serialization.serialize(io::AbstractSerializer, ::CancelToken) =
#    throw(ConcurrencyViolationError("Cannot serialize a CancelToken"))

const DTASK_CANCEL_TOKEN = TaskLocalValue{Union{CancelToken,Nothing}}(()->nothing)

function clone_cancel_token_remote(orig_token::CancelToken, wid::Integer)
    remote_token = remotecall_fetch(wid) do
        return poolset(CancelToken())
    end
    errormonitor_tracked("remote cancel_token communicator", Threads.@spawn begin
        wait(orig_token)
        @dagdebug nothing :cancel "Cancelling remote token on worker $wid"
        MemPool.access_ref(remote_token) do remote_token
            cancel!(remote_token)
        end
    end)
end

# Global-level cancellation

"""
    cancel!(task::DTask; force::Bool=false, graceful::Bool=true, halt_sch::Bool=false)

Cancels `task` at any point in its lifecycle, causing the scheduler to abandon
it.

# Keyword arguments
- `force`: If `true`, the task is also interrupted: an `InterruptException` is thrown inside its running function (not recommended, this is unsafe). Julia tasks are not preemptive, so the exception arrives only where the function waits or yields (`sleep`, `wait`, `fetch`, `take!`, I/O, a contended lock); a function that computes without yielding is interrupted only when it next waits, if it ever does. A task whose function has not started yet never starts it, and one whose function has already returned is left alone. Delivery is reliable for a task on a CPU thread (`Dagger.ThreadProc`, the default) in a single process or with Distributed workers. Elsewhere it is best-effort. Under MPI and on GPUs, the function runs in a Julia task of its own, which is not bound to a thread: the interrupt is passed on to that task (on a GPU, the one running the function's host code), and the Dagger task waits for it to finish; device work the function already submitted runs to completion. On Julia 1.10–1.14, forcing such a task (one not bound to a thread) can, rarely, race the task's own wake-up and schedule it twice: the interrupt removes the waiting task without the lock its waker holds, which is the same window Base's own `schedule(t, ex; error=true)` and `Base.throwto` have. Julia 1.15 and later close it; tasks on CPU threads in a single process or with Distributed workers are unaffected on every version. And a function waiting where Julia records no wait (a raw `wait()` resumed by hand) is interrupted only once it waits elsewhere. Either way, the task is cancelled as without `force`.
- `graceful`: If `true`, the task will be allowed to finish its current execution before being cancelled; otherwise, it will be cancelled as soon as possible.
- `halt_sch`: If `true`, the scheduler will be halted after the task is cancelled (it will restart automatically upon the next `@spawn`/`spawn` call).
- `warn`: If `true` (the default), log a warning saying what was cancelled, and that the scheduler was halted (with `halt_sch`, which halts it even when there was nothing to cancel). Nothing is logged when there was nothing to cancel and the scheduler was not halted.

`cancel!` returns once the cancellation has been requested, not once the task
has stopped. Before asking a worker about a task, it waits for the tasks already
sent to that worker to arrive there: a worker that does not take them (one busy
in a loop that never yields) delays the call for up to
`Dagger.CANCEL_ADMIT_TIMEOUT[]` seconds (30 by default), after which the task is
cancelled from the scheduler alone.

As an example, the following code will cancel task `t` before it finishes
executing:

```julia
t = Dagger.@spawn sleep(1000)
# We're bored, let's cancel `t`
Dagger.cancel!(t)
```

Cancellation allows the scheduler to free up execution resources for other
tasks which are waiting to run. Using `cancel!` is generally a much safer
alternative to Ctrl+C, as it cooperates with the scheduler and runtime and
avoids unintended side effects.

To cancel many tasks, pass them all at once (`cancel!(tasks)`, below) rather
than calling `cancel!` once per task.
"""
function cancel!(task::DTask; force::Bool=false, graceful::Bool=true, halt_sch::Bool=false, warn::Bool=true)
    # Eager DTask uid and Sch thunk id are the same value. A task that already
    # finished has nothing left to cancel, so only a halt is reported for it.
    cancel!(Int(task.uid); force, graceful, halt_sch, warn)
end
function cancel!(tid::Union{Int,Nothing}=nothing;
                 force::Bool=false, graceful::Bool=true, halt_sch::Bool=false, warn::Bool=true)
    cancelled, halted = _cancel_request!(tid, force, graceful, halt_sch)
    if warn
        what = tid === nothing ? "every Dagger task" : "Dagger task $tid"
        _warn_cancelled(what, cancelled, halted)
    end
    return
end

"""
    cancel!(tasks::AbstractVector{<:DTask}; force::Bool=false, graceful::Bool=true, halt_sch::Bool=false, warn::Bool=true)

Cancels every task in `tasks`, as `cancel!(task)` does for one task, and with
the same keyword arguments. The tasks are cancelled together, in one request to
the scheduler, which is much cheaper for a large job than calling
`cancel!(task)` for each of its tasks.

It behaves like `cancel!()` restricted to `tasks`: every task in `tasks` that
has not started yet is failed first, each with its own `InterruptException`.
So a task in `tasks` that depends on another task in `tasks` records its own
`InterruptException`, whereas calling `cancel!(task)` on the upstream task
first would make the dependent fail through its upstream instead.

Tasks that have already finished (successfully or not) are left alone, except
that `force=true` still interrupts the function of a task finished by an
earlier graceful cancellation, as `cancel!(task; force=true)` does. A task
listed more than once is cancelled once. With `halt_sch=true` the
scheduler is halted once, after the tasks are cancelled, even if `tasks` is
empty. With `warn=true` one warning covers the whole batch.

```julia
ts = [Dagger.@spawn sleep(1000) for _ in 1:100]
# Cancel all 100 tasks at once
Dagger.cancel!(ts)
```
"""
function cancel!(tasks::AbstractVector{<:DTask};
                 force::Bool=false, graceful::Bool=true, halt_sch::Bool=false, warn::Bool=true)
    # Eager DTask uids are thunk ids (see `cancel!(::DTask)`)
    tids = Int[Int(task.uid) for task in tasks]
    unique!(tids)
    cancelled, halted = _cancel_request!(tids, force, graceful, halt_sch)
    if warn
        what = length(tids) == 1 ? "Dagger task $(only(tids))" :
                                   "one or more of $(length(tids)) Dagger tasks"
        _warn_cancelled(what, cancelled, halted)
    end
    return
end

# Asks the scheduler (on worker 1) to cancel `targets`: every task (`nothing`),
# or the tasks with the given ids. Returns whether a task was actually
# cancelled, and whether the scheduler was halted.
function _cancel_request!(targets, force::Bool, graceful::Bool, halt_sch::Bool)
    result = remotecall_fetch(1, targets, force, halt_sch) do targets, force, halt_sch
        state = Sch.EAGER_STATE[]

        # The eager scheduler may still be starting up, in which case
        # `EAGER_STATE` has not been published yet even though a scheduler is
        # (about to be) running. This is common under multithreading or high
        # load, where scheduler startup can take longer than the caller's
        # timeout. If we returned here we would silently drop the cancellation
        # request, leaving the to-be-cancelled task running forever (and any
        # `fetch` on it hanging). Instead, wait for the scheduler to finish
        # initializing (bounded by `EAGER_INIT`, the same condition that
        # `init_eager` waits on) so the cancellation is reliably delivered.
        if isnothing(state) && Sch.EAGER_INIT[]
            state = @lock Sch.EAGER_STATE_LOCK begin
                while Sch.EAGER_STATE[] === nothing && Sch.EAGER_INIT[]
                    wait(Sch.EAGER_STATE_LOCK)
                end
                Sch.EAGER_STATE[]
            end
        end

        # Check that the scheduler isn't stopping or has already stopped
        if !isnothing(state) && !state.halt.set
            # (Not named `cancelled`: this closure would then share, and box,
            # the caller's variable)
            any_cancelled = @lock state.lock _cancel!(state, targets, force, graceful, halt_sch)
            return (any_cancelled::Bool, halt_sch)
        end
        return (false, false)
    end
    return result::Tuple{Bool,Bool}
end

# Say what was done, on the caller's side. Internal teardown (streaming)
# passes `warn=false`; nothing is reported when no task was cancelled and the
# scheduler was not halted (no live scheduler, an idle one, or a task that had
# already finished).
function _warn_cancelled(what::String, cancelled::Bool, halted::Bool)
    if cancelled && halted
        @warn "Cancelled $what and halted Dagger's eager scheduler (`cancel!` with `halt_sch=true`); it restarts on the next `spawn`"
    elseif cancelled
        @warn "Cancelled $what (`cancel!`)"
    elseif halted
        @warn "Halted Dagger's eager scheduler (`cancel!` with `halt_sch=true`); it restarts on the next `spawn`"
    end
    return
end

# Put a signal onto the scheduler's channel, tolerating the case where the
# scheduler has already exited and closed the channel.
function _put_sched_signal!(chan, signal)
    try
        put!(chan, signal)
    catch err
        err isa InvalidStateException && !isopen(chan) && return
        rethrow()
    end
    return
end

# The eager scheduler's root thunk (`eager_thunk`), or `nothing` if it has
# already finished (or `state` is not an eager scheduler's)
function _eager_root_thunk(state)
    lock(state.thunk_dict) do d
        @opcounter :cancel_visits length(d)
        for (_, wt) in d
            t = Dagger.unwrap_weak(wt)
            t === nothing && continue
            (@atomic t.finished) && continue
            isempty(t.inputs) && continue
            Dagger.value(first(t.inputs)) === Sch.eager_thunk && return t
        end
        return nothing
    end
end

# The live thunk with id `tid` in the thunk table `d`, or `nothing`.
#
# A targeted cancellation looks each of its tasks up by id, rather than
# scanning the whole table for them: cancelling k tasks one at a time would
# otherwise visit every thunk k times, which is quadratic when a large job is
# cancelled task by task. The `:cancel_visits` opcounter counts the entries a
# cancellation examines, so that tests can check it stays proportional to the
# number of tasks cancelled.
function _cancel_lookup(d::AbstractDict, tid::Int)
    wt = get(d, tid, nothing)
    wt === nothing && return nothing
    t = Dagger.unwrap_weak(wt)
    (t === nothing || t.id != tid) && return nothing
    return t
end

# A thunk the scheduler has not fired yet (waiting on dependencies, or ready),
# which is failed directly
_cancel_unfired(t) = !(@atomic t.finished) && !(@atomic t.running)

# A fired, unfinished thunk which the processor-level pass is to cancel. One
# whose cancellation was already posted (`cancel_pending`) is left alone,
# unless this is a forced cancellation, which may still have to interrupt it.
function _cancel_fired(t, force::Bool)
    (@atomic t.finished) && return false
    (@atomic t.running) || return false
    t.running_on === nothing && return false
    !force && t.cancel_pending && return false
    # Never the eager scheduler's own root task (`eager_thunk`), as in the
    # processor-level pass: interrupting it stops the scheduler, also when no
    # halt was asked for, and a halt ends it anyway (it only waits for
    # `state.halt`)
    Dagger.value(first(t.inputs)) === Sch.eager_thunk && return false
    return true
end

# How long `cancel!` waits for fired tasks to reach their workers' queues
# before falling back to cancelling them from the scheduler alone (a `Ref` so
# that tests can shorten it)
const CANCEL_ADMIT_TIMEOUT = Ref(30.0)

# Waits, without `state.lock`, until the fires in `epochs` (taken with
# `Sch.take_fire_epochs!`) have reached their workers' processor queues, or for
# at most `CANCEL_ADMIT_TIMEOUT[]` seconds. `ranges` gives each worker's epochs;
# the workers whose fires did not all arrive are pushed to `not_admitted`.
#
# A task in transit to its worker is in no table that worker can search, and,
# once its fire has completed, it is indistinguishable there from a task that
# already finished. Waiting removes that state, which is what lets the worker
# find every fired task it was asked about (see `_cancel_on_worker`). Only the
# fires to workers holding a task to cancel are waited for, and only those
# issued before the wait: a worker that does not take its fires (one busy in a
# loop that never yields) delays only the cancellation of its own tasks.
#
# (`epochs` is a `Vector{Sch.FireEpoch}`; `Sch` is defined after this file.)
function _wait_fires_admitted!(not_admitted::Vector{Int}, epochs::Vector,
                               ranges::Vector{Tuple{Int,UnitRange{Int}}})
    deadline = time() + CANCEL_ADMIT_TIMEOUT[]
    for (wid, range) in ranges
        for i in range
            epoch = epochs[i]
            while epoch.count[] > 0
                if time() > deadline
                    push!(not_admitted, wid)
                    break
                end
                # N.B. `sleep`, not `yield`: see AGENTS.md lesson 12
                sleep(0.001)
            end
            epoch.count[] > 0 && break
        end
    end
    return
end

# Removes from `by_worker`'s lists the tasks whose cancellation is now pending
function _drop_cancel_pending!(state, by_worker::Dict{Int,Vector{Int}})
    lock(state.thunk_dict) do d
        for ids in values(by_worker)
            i = 1
            while i <= length(ids)
                t = _cancel_lookup(d, ids[i])
                if t !== nothing && t.cancel_pending
                    deleteat!(ids, i)
                else
                    i += 1
                end
            end
        end
    end
    return
end

# Returns whether any task was cancelled (by any of the passes below), so that
# `cancel!` reports only what it actually did.
#
# `targets` is `nothing` (every task), or the ids of the tasks to cancel,
# without duplicates. Cancelling the given tasks is the same as cancelling
# every task, restricted to those tasks.
_cancel!(state, tid::Int, force, graceful, halt_sch) =
    _cancel!(state, (tid,), force, graceful, halt_sch)
function _cancel!(state, targets::Union{Nothing,Tuple{Int},AbstractVector{Int}},
                  force, graceful, halt_sch)
    @assert islocked(state.lock)

    # Get the scheduler uid
    sch_uid = state.uid

    # No central ready queue — tasks either have pending_deps > 0
    # (waiting), are in a processor queue (not yet running), or are running.
    # Cancelling "in-queue" tasks: set_failed! stores the error; when the
    # processor picks them up and sends back a result, the single-finisher CAS
    # in store_result! will lose and the duplicate result is discarded.
    # Cancel all non-running, non-finished tasks (waiting + in processor queues).
    cancel_tasks = Thunk[]
    lock(state.thunk_dict) do d
        if targets === nothing
            @opcounter :cancel_visits length(d)
            for (_, wt) in d
                t = Dagger.unwrap_weak(wt)
                t === nothing && continue
                _cancel_unfired(t) && push!(cancel_tasks, t)
            end
        else
            @opcounter :cancel_visits length(targets)
            for tid in targets
                t = _cancel_lookup(d, tid)
                t === nothing && continue
                _cancel_unfired(t) && push!(cancel_tasks, t)
            end
        end
    end
    cancelled = !isempty(cancel_tasks)
    for task in cancel_tasks
        @dagdebug task :cancel "Cancelling non-running task"
        ex = DTaskFailedException(task, task, InterruptException())
        Sch.set_failed!(state, task; ex)
    end

    # Cancel fired tasks at the processor level, on the worker each was fired
    # to
    by_worker = Dict{Int,Vector{Int}}()
    # The workers a task to cancel was fired to
    fired_wids = Int[]
    lock(state.thunk_dict) do d
        scan_all = targets === nothing
        if scan_all
            @opcounter :cancel_visits length(d)
            for (_, wt) in d
                t = Dagger.unwrap_weak(wt)
                t === nothing && continue
                ron = t.running_on
                if ron === nothing
                    # A gracefully cancelled task's Julia task may still be
                    # running where it was cancelled, for a forced
                    # cancellation to interrupt
                    force && t.cancel_pending && t.cancelled_on != 0 &&
                        get!(Vector{Int}, by_worker, t.cancelled_on)
                    continue
                end
                # Every worker running some task is contacted, also for none of
                # its tasks to cancel (it may hold a gracefully cancelled task)
                wid = Dagger.root_worker_id(ron)
                ids = get!(Vector{Int}, by_worker, wid)
                if _cancel_fired(t, force)
                    push!(ids, t.id)
                    wid in fired_wids || push!(fired_wids, wid)
                end
            end
        else
            @opcounter :cancel_visits length(targets)
            elsewhere = Int[]
            for tid in targets
                t = _cancel_lookup(d, tid)
                if t === nothing
                    # Unknown to the scheduler: look wherever a task runs
                    push!(elsewhere, tid)
                elseif _cancel_fired(t, force)
                    # A fired task is only ever on the worker it was fired to
                    # (processors steal only from their own worker's queues)
                    wid = Dagger.root_worker_id(t.running_on::Processor)
                    push!(get!(Vector{Int}, by_worker, wid), tid)
                    wid in fired_wids || push!(fired_wids, wid)
                elseif force && (@atomic t.finished) && t.cancel_pending
                    # Finished by an earlier cancellation, while its Julia
                    # task may still be registered with its processor, for a
                    # forced cancellation to interrupt. (Nothing else is left
                    # to do for it. A task that finished on its own has
                    # already left its processor, as `DoTaskSpec` unregisters
                    # it before posting its result, and one never fired was
                    # never on one.)
                    if t.cancelled_on != 0
                        push!(get!(Vector{Int}, by_worker, t.cancelled_on), tid)
                    else
                        push!(elsewhere, tid)
                    end
                end
            end
            if !isempty(elsewhere)
                # Every worker this scheduler uses: a task may be on one
                # where nothing else runs
                wids = Set{Int}(keys(state.worker_chans))
                @opcounter :cancel_visits length(d)
                for (_, wt) in d
                    t = Dagger.unwrap_weak(wt)
                    t === nothing && continue
                    ron = t.running_on
                    ron === nothing && continue
                    push!(wids, Dagger.root_worker_id(ron))
                end
                # (No id in `elsewhere` is in any worker's list yet, and
                # `targets` has no duplicates)
                for wid in wids
                    append!(get!(Vector{Int}, by_worker, wid), elsewhere)
                end
            end
        end
    end

    # Let the tasks fired to `fired_wids` reach their workers, so that each
    # worker can account for every one (see `_wait_fires_admitted!`). Not
    # under `state.lock`: the wait can take as long as a worker takes to run
    # its fires, and the scheduler must keep going meanwhile. (A task this
    # cancellation must cancel is not fired meanwhile: if it was not fired
    # yet, it has been failed above.)
    not_admitted = Int[]
    if !isempty(fired_wids)
        epochs = Sch.FireEpoch[]
        ranges = Tuple{Int,UnitRange{Int}}[]
        for wid in fired_wids
            first = length(epochs) + 1
            Sch.take_fire_epochs!(epochs, state, wid)
            length(epochs) >= first && push!(ranges, (wid, first:length(epochs)))
        end
        if !isempty(epochs)
            @opcounter :cancel_admit_waits
            unlock(state.lock)
            try
                _wait_fires_admitted!(not_admitted, epochs, ranges)
            finally
                lock(state.lock)
            end
            # Another cancellation may have cancelled some of these tasks
            # meanwhile; it reported them, so this one must not (a forced one
            # still goes on, to interrupt them)
            force || _drop_cancel_pending!(state, by_worker)
        end
    end
    handled = Pair{Int,Int}[]
    unaccounted = Pair{Int,Int}[]
    for wid in sort!(collect(keys(by_worker)))
        admitted = !(wid in not_admitted)
        result = remotecall_fetch(_cancel_on_worker, wid, by_worker[wid], targets === nothing,
                                  sch_uid, force, graceful, admitted)
        wid_cancelled, wid_handled, wid_unaccounted = result::Tuple{Bool,Vector{Int},Vector{Int}}
        cancelled |= wid_cancelled
        for tid in wid_handled
            push!(handled, tid => wid)
        end
        for tid in wid_unaccounted
            push!(unaccounted, tid => wid)
        end
    end

    fell_back = lock(state.thunk_dict) do d
        # A cancellation result is now posted for (or, for a task in flight in
        # a processor runner, about to be posted by its runner for) each
        # handled task. The scheduler cannot consume it until it takes
        # `state.lock`; until then, another cancellation must not post or
        # count it again.
        # Where each one was cancelled is recorded too: finishing it clears
        # `running_on`, while its Julia task may still run there.
        @opcounter :cancel_visits length(handled)
        for (tid, wid) in handled
            t = _cancel_lookup(d, tid)
            t === nothing && continue
            t.cancel_pending = true
            t.cancelled_on = wid
        end

        # Fallback, only when fired tasks were still in transit after
        # `CANCEL_ADMIT_TIMEOUT[]`: a worker cannot tell such a task from one
        # that already finished, so it reports every task it did not find, and
        # a cancellation result is posted for it from here. If the task does
        # arrive and run, the single-finisher CAS in `store_result!` discards
        # its own result. (A task that finished before it was cancelled is
        # then reported as cancelled too.)
        @opcounter :cancel_visits length(unaccounted)
        posted = false
        for (tid, wid) in unaccounted
            t = _cancel_lookup(d, tid)
            t === nothing && continue
            _cancel_fired(t, false) || continue
            ron = t.running_on::Processor
            @dagdebug tid :cancel "Fallback: posting cancel result for task in transit"
            _put_sched_signal!(state.chan, Sch.TaskResult(
                wid, ron, tid, InterruptException(), nothing))
            t.cancel_pending = true
            t.cancelled_on = wid
            posted = true
        end
        return posted
    end
    cancelled |= fell_back::Bool

    # The scheduler may already be exiting (and have closed its channel) by the
    # time we get here, so tolerate a closed channel when signaling it.
    _put_sched_signal!(state.chan, Sch.RescheduleSignal())

    if halt_sch
        # The eager scheduler's root thunk is skipped by both passes above, so
        # it keeps its `running_count` credit until the halt itself ends it
        root = _eager_root_thunk(state)
        root_id = root === nothing ? 0 : root.id
        unlock(state.lock)
        try
            # Wait (bounded) for the cancellation results to actually be
            # processed by the scheduler before halting it.
            #
            # Cancellation of a *running* task is asynchronous: we post an
            # `InterruptException` result to the processor's return queue and
            # rely on the scheduler loop to pick it up, store the result, and
            # finish the task. If we halt before that happens, `scheduler_exit`
            # resolves the still-pending futures with a generic
            # `SchedulingException` instead, so callers `fetch`ing a cancelled
            # task would observe the wrong exception.
            #
            # We wait until the running tasks have drained (their results
            # stored and per-thunk future lists sealed). Once a task finishes,
            # `fill_registered_futures!` seals its list and fulfills all
            # registered futures; any future registered after that is fulfilled
            # immediately in `_register_future!`. So `running_count` dropping
            # to the root thunk's own credit is the right termination signal:
            # 1 while the root thunk is alive (it only ends once we notify
            # `state.halt` below), 0 if it is already gone. We cap the wait so
            # a task that refuses to cancel cannot block the halt indefinitely.
            deadline = time() + 5.0
            while time() < deadline
                drained = @lock state.lock begin
                    # Read the count before the root's liveness: the root keeps
                    # its credit until after it is marked finished, so a root
                    # still unfinished now was counted in `n`
                    n = state.running_count[]
                    root_alive = root !== nothing && root.id == root_id &&
                                 !(@atomic root.finished)
                    n <= (root_alive ? 1 : 0)
                end
                drained && break
                sleep(0.05)
            end

            # Halt the scheduler. Mark the halt as cancellation-induced so that
            # teardown resolves any futures we didn't manage to resolve above
            # with an `InterruptException` rather than a `SchedulingException`.
            @dagdebug nothing :cancel "Halting the scheduler"
            state.halt_cancelled[] = true
            notify(state.halt)
            _put_sched_signal!(state.chan, Sch.TaskResult(1, OSProc(), 0, Sch.SchedulerHaltedException(), nothing))

            # Wait for the scheduler to halt
            @dagdebug nothing :cancel "Waiting for scheduler to halt"
            # (Until this scheduler's state is unpublished, which happens as
            # `EAGER_INIT` is cleared; not until `EAGER_INIT` is clear, which a
            # scheduler started meanwhile by another `spawn` sets again)
            while Sch.EAGER_STATE[] === state
                sleep(0.1)
            end
            @dagdebug nothing :cancel "Scheduler halted"
        finally
            lock(state.lock)
        end
    end

    return cancelled
end

# The processor-level cancellation on this worker, for the scheduler `sch_uid`,
# of `ids`: tasks the scheduler fired to this worker (and, when it does not know
# where a task is, ids it asks every worker about). With `scan_all`, every other
# task on this worker's processors is cancelled too (`cancel!()`).
#
# Returns whether a task was cancelled on any processor of this worker, the ids
# of the tasks whose cancellation result was posted (or is about to be, by the
# runner holding it), and, unless `admitted`, the ids it did not find.
#
# Each task asked about is, on this worker, in one of these states:
#
# 1. queued on some processor: removed from the queue
# 2. dequeued by a processor runner, not yet registered: in flight
# 3. registered in `cancel_tokens` (and, once launched, in `tasks`): cancelled
#    through its token
# 4. finished: its own result stands
#
# (`admitted` means the scheduler made sure no task is still in transit to this
# worker; see `_wait_fires_admitted!`.) A first pass over the processors finds
# tasks in states 1 and 3. That pass takes one processor's lock at a time, so a
# task can move past it, from a queue not yet visited into a runner already
# visited, typically by being stolen. Such a task is in state 2 or later. So
# every task not found is marked in `pre_cancelled`, and only then is its
# registration looked for again: the runner checks for the mark in the same
# critical section in which it registers a task, so either that second look
# finds the registration, or the runner finds the mark (and then skips the task
# and reports its cancellation). A task registered by neither look, and no
# longer in `TASKS_RUNNING`, has finished, and its mark is removed here.
function _cancel_on_worker(ids::Vector{Int}, scan_all::Bool, sch_uid::UInt64,
                           force::Bool, graceful::Bool, admitted::Bool)
    states = Sch.proc_states(sch_uid)
    handled = Int[]
    found = Set{Int}()
    acted = _cancel_on_processors!(states, ids, scan_all, found, handled, force, graceful)
    remaining = Int[tid for tid in ids if !(tid in found)]
    isempty(remaining) && return (acted, handled, Int[])
    admitted || return (acted, handled, remaining)

    lock(states.pre_cancelled_lock) do
        union!(states.pre_cancelled, remaining)
        states.pre_cancelled_count[] = length(states.pre_cancelled)
    end
    empty!(found)
    acted |= _cancel_on_processors!(states, remaining, false, found, handled, force, graceful)
    # N.B. Not a `do` block: the closure would capture `acted`, which is
    # reassigned, and box it
    lock(states.pre_cancelled_lock)
    try
        for tid in remaining
            if tid in found
                # Registered after all, and cancelled through its token
                @opcounter :cancel_in_flight
                delete!(states.pre_cancelled, tid)
            elseif !(tid in states.pre_cancelled)
                # Its runner found the mark, and reported the cancellation
                @opcounter :cancel_in_flight
                push!(handled, tid)
                acted = true
            elseif lock(()->tid in Sch.TASKS_RUNNING, Sch.TASK_SYNC)
                # Still in flight in a runner, which will find the mark
                @opcounter :cancel_in_flight
                push!(handled, tid)
                acted = true
            else
                # Finished before this cancellation reached it
                delete!(states.pre_cancelled, tid)
            end
        end
        states.pre_cancelled_count[] = length(states.pre_cancelled)
    finally
        unlock(states.pre_cancelled_lock)
    end
    return (acted, handled, Int[])
end

# One pass of `_cancel_on_worker` over this worker's processors. Adds every task
# it sees (queued, or registered with a processor) to `found`, and every task
# whose cancellation it posts to `handled`. Returns whether it cancelled any.
function _cancel_on_processors!(states, ids::Vector{Int}, scan_all::Bool,
                                found::Set{Int}, handled::Vector{Int},
                                force::Bool, graceful::Bool)
    # Asks a processor queue about one thunk by id (see `isequal(::TaskSpec, ::TaskSpec)`)
    probe = Sch.TaskSpec()
    return MemPool.lock_read(states.lock) do
        acted = false
        for (proc, state) in states.dict
            istate = state.state
            any_cancelled = false
            @lock istate.queue begin
                raw_queue = Dagger.payload(istate.queue)
                if scan_all
                    @opcounter :cancel_visits length(istate.tasks)
                    for (tid, task) in istate.tasks
                        push!(found, tid)
                        any_cancelled |= _cancel_running!(istate, tid, task, force, graceful, handled)
                    end
                    # Tasks dequeued but not yet recorded in istate.tasks (race
                    # window between token assignment and task registration)
                    @opcounter :cancel_visits length(istate.cancel_tokens)
                    for (tid, token) in istate.cancel_tokens
                        haskey(istate.tasks, tid) && continue
                        push!(found, tid)
                        any_cancelled |= _cancel_token!(istate, tid, token, graceful, handled)
                    end
                    @opcounter :cancel_visits length(raw_queue)
                    queued_to_cancel = Sch.TaskSpec[]
                    for (task_spec, _) in raw_queue
                        push!(queued_to_cancel, task_spec)
                    end
                    for task_spec in queued_to_cancel
                        tid = task_spec.thunk_id
                        push!(found, tid)
                        _cancel_queued!(istate, raw_queue, task_spec, tid)
                        push!(handled, tid)
                        any_cancelled = true
                    end
                else
                    @opcounter :cancel_visits length(ids)
                    for tid in ids
                        any_cancelled |= _cancel_one!(istate, raw_queue, probe, tid, found, handled, force, graceful)
                    end
                end
            end
            if any_cancelled
                notify(istate.reschedule)
                acted = true
            end
        end
        return acted
    end
end

# Cancels task `tid` wherever it is on the processor of `istate`. See
# `_cancel_on_processors!`.
function _cancel_one!(istate, raw_queue, probe, tid::Int, found::Set{Int},
                      handled::Vector{Int}, force::Bool, graceful::Bool)
    task = get(istate.tasks, tid, nothing)
    if task !== nothing
        push!(found, tid)
        return _cancel_running!(istate, tid, task, force, graceful, handled)
    end
    token = get(istate.cancel_tokens, tid, nothing)
    if token !== nothing
        push!(found, tid)
        return _cancel_token!(istate, tid, token, graceful, handled)
    end
    if !isempty(raw_queue)
        # Not yet dequeued by the processor runner. Its thunk is `running`
        # (set by `fire_tasks!`), but it holds no occupancy yet: remove it
        # from the queue so the runner never starts it.
        probe.thunk_id = tid
        if haskey(raw_queue, probe)
            push!(found, tid)
            _cancel_queued!(istate, raw_queue, probe, tid)
            push!(handled, tid)
            return true
        end
    end
    return false
end

# Cancels the running task `tid` (`task`) of processor state `istate`, adding
# `tid` to `handled` if this posts its cancellation. Returns whether this call
# did anything (posted it, or interrupted the task).
function _cancel_running!(istate, tid::Int, task::Task, force::Bool, graceful::Bool,
                          handled::Vector{Int})
    task_spec = istate.task_specs[tid]
    Tf = task_spec.Tf
    Tf === typeof(Sch.eager_thunk) && return false
    istaskdone(task) && return false
    did = false
    # Skip if already cancelled to avoid duplicate results in the scheduler queue
    if !(tid in istate.cancelled)
        @dagdebug tid :cancel "Cancelling running task ($Tf)"
        # Tell the processor to just drop this task
        istate.proc_occupancy[] -= task_spec.est_occupancy
        istate.time_pressure[] -= task_spec.est_time_util
        push!(istate.cancelled, tid)
        put!(istate.return_queue, Sch.TaskResult(myid(), istate.proc, tid, InterruptException(), nothing))
        cancel!(istate.cancel_tokens[tid]; graceful)
        push!(handled, tid)
        did = true
    end
    if force
        @dagdebug tid :cancel "Interrupting running task ($Tf)"
        interrupt_task!(task, istate.cancel_tokens[tid])
        did = true
    end
    return did
end

# Cancels task `tid`, dequeued by the processor runner of `istate` but not yet
# recorded in `istate.tasks`, through its cancel `token`. Returns whether it did.
function _cancel_token!(istate, tid::Int, token::CancelToken, graceful::Bool,
                        handled::Vector{Int})
    tid in istate.cancelled && return false
    @dagdebug tid :cancel "Cancelling pre-running task token"
    # task_specs is now populated in the same lock as cancel_tokens and
    # proc_occupancy (see Sch.jl step 3), so we can safely look up occupancy
    # here and undo the increment that was done before istate.tasks was set.
    task_spec = get(istate.task_specs, tid, nothing)
    if task_spec !== nothing
        istate.proc_occupancy[] -= task_spec.est_occupancy
        istate.time_pressure[] -= task_spec.est_time_util
    end
    push!(istate.cancelled, tid)
    put!(istate.return_queue, Sch.TaskResult(myid(), istate.proc, tid, InterruptException(), nothing))
    cancel!(token; graceful)
    push!(handled, tid)
    return true
end

# Removes task `tid` (queued under `key`) from `raw_queue`, the processor queue
# of `istate`, before its runner starts it.
#
# N.B. Not recorded in `istate.cancelled`: that set is drained by `DoTaskSpec`
# when the task's Julia task finishes, which a task removed from its queue never
# has. Recording it leaked one entry per queued task cancelled, for the life of
# the processor.
function _cancel_queued!(istate, raw_queue, key, tid::Int)
    @dagdebug tid :cancel "Cancelling queued (not-yet-running) task"
    delete!(raw_queue, key)
    # Clean up TASKS_RUNNING so re-submission works if needed
    lock(Sch.TASK_SYNC) do
        pop!(Sch.TASKS_RUNNING, tid, nothing)
    end
    put!(istate.return_queue, Sch.TaskResult(myid(), istate.proc, tid, InterruptException(), nothing))
    return
end
