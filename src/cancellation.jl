# DTask-level cancellation

mutable struct CancelToken
    @atomic cancelled::Bool
    @atomic graceful::Bool
    # Lazily created on first `wait` — most tokens are never waited on, and a
    # `Base.Event` costs ~5 allocations (Event + condition + lock chain)
    @atomic event::Union{Base.Event,Nothing}
end
# N.B. `graceful` starts `true`: an as-yet-uncancelled token is considered
# graceful, and `cancel!(; graceful=true)` (the default, e.g. the cleanup
# cancellation issued when a task completes normally) leaves it that way. Only
# an explicit `cancel!(; graceful=false)` flips it to a forced cancellation.
# If this started `false`, every cancellation (including normal task-completion
# cleanup) would be seen as forced by `is_cancelled(; must_force=true)`,
# interrupting streaming drain threads mid-flight and dropping buffered values.
CancelToken() = CancelToken(false, true, nothing)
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
- `force`: If `true`, the task will be interrupted with an `InterruptException` (not recommended, this is unsafe).
- `graceful`: If `true`, the task will be allowed to finish its current execution before being cancelled; otherwise, it will be cancelled as soon as possible.
- `halt_sch`: If `true`, the scheduler will be halted after the task is cancelled (it will restart automatically upon the next `@spawn`/`spawn` call).
- `warn`: If `true` (the default), log a warning saying what was cancelled, and that the scheduler was halted (with `halt_sch`, which halts it even when there was nothing to cancel). Nothing is logged when there was nothing to cancel and the scheduler was not halted.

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

Tasks that have already finished (successfully or not) are left alone, and a
task listed more than once is cancelled once. With `halt_sch=true` the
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

# A fired thunk without a pending cancellation result, which needs one posted
# by the fallback pass
function _cancel_fallback(t)
    (@atomic t.finished) && return false
    (@atomic t.running) || return false
    t.cancel_pending && return false
    t.running_on === nothing && return false
    # Never the eager scheduler's own root task (`eager_thunk`), as in the
    # processor-level pass: interrupting it stops the scheduler, also when no
    # halt was asked for, and a halt ends it anyway (it only waits for
    # `state.halt`)
    Dagger.value(first(t.inputs)) === Sch.eager_thunk && return false
    return true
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

    # Cancel running tasks at the processor level, on every worker which may
    # hold one of the targeted tasks
    wids = Int[]
    lock(state.thunk_dict) do d
        scan_all = targets === nothing
        if !scan_all
            @opcounter :cancel_visits length(targets)
            for tid in targets
                t = _cancel_lookup(d, tid)
                if t === nothing
                    # Unknown to the scheduler: look wherever a task runs
                    scan_all = true
                    break
                end
                ron = t.running_on
                if ron !== nothing
                    # A fired task is only ever on the worker it was fired to
                    # (processors steal only from their own worker's queues)
                    push!(wids, Dagger.root_worker_id(ron))
                elseif (@atomic t.finished) && t.cancel_pending
                    # Finished by an earlier cancellation, while its Julia
                    # task may still be registered with its processor; and
                    # finishing it cleared the record of which worker that is
                    # on. A task that finished on its own has already left its
                    # processor (`DoTaskSpec` unregisters it before posting its
                    # result), and one never fired was never on one.
                    scan_all = true
                    break
                end
            end
        end
        if scan_all
            # Every worker running some task
            @opcounter :cancel_visits length(d)
            for (_, wt) in d
                t = Dagger.unwrap_weak(wt)
                t === nothing && continue
                ron = t.running_on
                ron === nothing && continue
                push!(wids, Dagger.root_worker_id(ron))
            end
        end
    end
    unique!(wids)
    for wid in wids
        wid_cancelled = remotecall_fetch(_cancel_on_worker, wid, targets, sch_uid, force, graceful)
        cancelled |= wid_cancelled::Bool
    end

    # Fallback: tasks are fired immediately via schedule_one!, so a task
    # may have thunk.running=true but not yet be registered in the proc's
    # cancel_tokens (tiny window between @reusable_tasks dispatch and do_tasks
    # registration). If the proc-level cancel above didn't reach the task, post
    # a cancel result directly to state.chan. The single-finisher CAS in
    # store_result! discards any duplicate result (proc-level or this one).
    fallback_cancelled = Thunk[]
    lock(state.thunk_dict) do d
        if targets === nothing
            @opcounter :cancel_visits length(d)
            for (_, wt) in d
                t = Dagger.unwrap_weak(wt)
                t === nothing && continue
                _cancel_fallback(t) && push!(fallback_cancelled, t)
            end
        else
            @opcounter :cancel_visits length(targets)
            for tid in targets
                t = _cancel_lookup(d, tid)
                t === nothing && continue
                _cancel_fallback(t) && push!(fallback_cancelled, t)
            end
        end
    end
    for task in fallback_cancelled
        ron = task.running_on
        ron === nothing && continue
        @dagdebug task.id :cancel "Fallback: posting cancel result for in-flight task"
        # Mark as pre-cancelled in the ProcessorStateDict so that if FireTaskSpec
        # hasn't run yet, do_tasks and the proc runner will skip the task without
        # incrementing proc_occupancy (which would block subsequent tasks).
        wid = Dagger.root_worker_id(ron)
        if wid == myid()
            states = Sch.proc_states(sch_uid)
            lock(states.pre_cancelled_lock) do
                push!(states.pre_cancelled, task.id)
            end
        end
        _put_sched_signal!(state.chan, Sch.TaskResult(
            wid, ron, task.id, InterruptException(), nothing))
        # The scheduler cannot consume this result until it takes state.lock.
        # Until then, another cancellation must not post or count it again.
        task.cancel_pending = true
        cancelled = true
    end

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
            while Sch.EAGER_INIT[]
                sleep(0.1)
            end
            @dagdebug nothing :cancel "Scheduler halted"
        finally
            lock(state.lock)
        end
    end

    return cancelled
end

# The processor-level cancellation of `targets` (see `_cancel!`) on this
# worker, for the scheduler `sch_uid`. Returns whether a task was cancelled on
# any processor of this worker. Unlike each processor's `any_cancelled`, it is
# not set for a task whose cancellation was already posted by an earlier
# `cancel!`.
function _cancel_on_worker(targets, sch_uid::UInt64, force::Bool, graceful::Bool)
    states = Sch.proc_states(sch_uid)
    # Asks a processor queue about one thunk by id (see `isequal(::TaskSpec, ::TaskSpec)`)
    probe = targets === nothing ? nothing : Sch.TaskSpec()
    return MemPool.lock_read(states.lock) do
        acted = false
        for (proc, state) in states.dict
            istate = state.state
            any_cancelled = false
            @lock istate.queue begin
                if targets === nothing
                    @opcounter :cancel_visits length(istate.tasks)
                    for (tid, task) in istate.tasks
                        matched, did = _cancel_running!(istate, tid, task, force, graceful)
                        any_cancelled |= matched
                        acted |= did
                    end
                else
                    @opcounter :cancel_visits length(targets)
                    for tid in targets
                        task = get(istate.tasks, tid, nothing)
                        task === nothing && continue
                        matched, did = _cancel_running!(istate, tid, task, force, graceful)
                        any_cancelled |= matched
                        acted |= did
                    end
                end
                # Also cancel tokens for tasks that have been dequeued but not yet
                # recorded in istate.tasks (race window between token assignment and
                # task registration). Post a pre-emptive result so the scheduler
                # sees the cancellation immediately (critical when halt_sch=true,
                # otherwise the scheduler may exit before DoTaskSpec posts its result).
                if !force
                    if targets === nothing
                        @opcounter :cancel_visits length(istate.cancel_tokens)
                        for (tid, token) in istate.cancel_tokens
                            if _cancel_token!(istate, tid, token, graceful)
                                any_cancelled = true
                                acted = true
                            end
                        end
                    else
                        @opcounter :cancel_visits length(targets)
                        for tid in targets
                            token = get(istate.cancel_tokens, tid, nothing)
                            token === nothing && continue
                            if _cancel_token!(istate, tid, token, graceful)
                                any_cancelled = true
                                acted = true
                            end
                        end
                    end
                end

                # Cancel tasks that are still in the processor queue (not yet dequeued
                # by the proc runner). These tasks have thunk.running=true (set by
                # fire_tasks!) but haven't incremented proc_occupancy yet. We remove
                # them from the queue so the proc runner never starts them, and post
                # a cancel result so the scheduler can decrement running_count.
                raw_queue = Dagger.payload(istate.queue)
                if targets === nothing
                    @opcounter :cancel_visits length(raw_queue)
                    queued_to_cancel = Sch.TaskSpec[]
                    for (task_spec, _) in raw_queue
                        push!(queued_to_cancel, task_spec)
                    end
                    for task_spec in queued_to_cancel
                        _cancel_queued!(istate, raw_queue, task_spec, task_spec.thunk_id)
                        any_cancelled = true
                        acted = true
                    end
                elseif !isempty(raw_queue)
                    @opcounter :cancel_visits length(targets)
                    for tid in targets
                        probe.thunk_id = tid
                        haskey(raw_queue, probe) || continue
                        _cancel_queued!(istate, raw_queue, probe, tid)
                        any_cancelled = true
                        acted = true
                    end
                end
            end
            if any_cancelled
                notify(istate.reschedule)
            end
        end
        return acted
    end
end

# Cancels the running task `tid` (`task`) of processor state `istate`. Returns
# whether the task is one to cancel, and whether this call cancelled it (as
# opposed to an earlier graceful cancellation).
function _cancel_running!(istate, tid::Int, task::Task, force::Bool, graceful::Bool)
    task_spec = istate.task_specs[tid]
    Tf = task_spec.Tf
    Tf === typeof(Sch.eager_thunk) && return (false, false)
    istaskdone(task) && return (false, false)
    if force
        @dagdebug tid :cancel "Interrupting running task ($Tf)"
        # Guard against the task finishing before the deferred throwto runs:
        # throwing into an exited task is a fatal "attempt to switch to exited
        # task" error.
        Threads.@spawn istaskdone(task) || Base.throwto(task, InterruptException())
        return (true, true)
    end
    # Skip if already cancelled to avoid duplicate results in the scheduler queue
    tid in istate.cancelled && return (true, false)
    @dagdebug tid :cancel "Cancelling running task ($Tf)"
    # Tell the processor to just drop this task
    istate.proc_occupancy[] -= task_spec.est_occupancy
    istate.time_pressure[] -= task_spec.est_time_util
    push!(istate.cancelled, tid)
    put!(istate.return_queue, Sch.TaskResult(myid(), istate.proc, tid, InterruptException(), nothing))
    cancel!(istate.cancel_tokens[tid]; graceful)
    return (true, true)
end

# Cancels task `tid`, dequeued by the processor runner of `istate` but not yet
# recorded in `istate.tasks`, through its cancel `token`. Returns whether it did.
function _cancel_token!(istate, tid::Int, token::CancelToken, graceful::Bool)
    haskey(istate.tasks, tid) && return false  # already handled above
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
