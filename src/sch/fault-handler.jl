"""
    handle_fault(...)

An internal function to handle a worker dying or being killed by the OS.
Attempts to determine which `Thunk`s were running on (or had their results
cached on) the dead worker, and stores them in a "deadlist". It uses this
deadlist to correct the scheduler's internal `ComputeState` struct to recover
from the fault.

Note: The logic for this functionality is not currently perfectly robust to
all failure modes, and is only really intended as a last-ditch attempt to
repair and continue executing. While it should never cause incorrect execution
of DAGs, it *may* cause a `KeyError` or other failures in the scheduler due to
the complexity of getting the internal state back to a consistent and proper
state.
"""
function handle_fault(ctx, state, deadproc, ready_out::Vector{Thunk})
    @assert !isempty(procs(ctx)) "No workers left for fault handling!"

    deadlist = Thunk[]

    # Evict cache entries that were stored on the worker
    lock(state.thunk_dict) do d
        for t in values(d)
            t = unwrap_weak_checked(t)
            has_result(state, t) || continue
            v = load_result(state, t)
            if v isa Chunk && v.handle isa DRef && v.handle.owner == deadproc.pid
                push!(deadlist, t)
                clear_result!(state, t)
                t.cancel_pending = false
                t.cancelled_on = 0
            end
        end
    end
    # Remove thunks that were running on the worker
    running_deadlist = Thunk[]
    lock(state.thunk_dict) do d
        for (_, wt) in d
            t = unwrap_weak(wt)
            t === nothing && continue
            ron = t.running_on
            ron === nothing && continue
            ron.pid == deadproc.pid || continue
            push!(deadlist, t)
            push!(running_deadlist, t)
            t.running_on = nothing
            @atomic t.running = false
        end
    end
    # Clear thunk.cache_ref
    for t in deadlist
        t.cache_ref = nothing
    end

    # Tasks that were in processor
    # queues on the dead worker had their results lost with the worker.
    # reschedule_syncdeps! will re-wire their edges and re-schedule them.

    # Reschedule inputs from deadlist. reschedule_syncdeps! collects any newly-
    # ready thunks into `ready_out`, incrementing `running_count` for each one
    # as it's found (see the comments in `reschedule_syncdeps!`); the caller
    # (scheduler_run) schedules them outside state.lock.
    seen = Set{Thunk}()
    for t in deadlist
        reschedule_syncdeps!(state, t, ready_out, seen)
    end

    # Release the "running" slots for the tasks that were actually in-flight
    # on the dead worker only *after* any replacement work above has already
    # been counted, so `running_count` never has a window where it looks like
    # 0 while replacement work is about to be scheduled.
    isempty(running_deadlist) ||
        Threads.atomic_sub!(state.running_count, length(running_deadlist))
end
