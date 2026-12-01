using ProgressMeter
using TaskLocalValues

const MONITOR_PRUNE_MIN = 1024
mutable struct MonitorTaskQueue <: AbstractTaskQueue
    upper_queue::AbstractTaskQueue
    running_tasks::Vector{WeakRef}
    prune_at::Int
    MonitorTaskQueue(upper_queue::AbstractTaskQueue) = new(upper_queue, WeakRef[], MONITOR_PRUNE_MIN)
end
MonitorTaskQueue() = MonitorTaskQueue(get_options(:task_queue, EagerTaskQueue()))

function monitor_task_pending(task_weak::WeakRef)
    task = task_weak.value
    return task !== nothing && !isready(task)
end
function prune_monitor_tasks!(queue::MonitorTaskQueue)
    before = length(queue.running_tasks)
    filter!(monitor_task_pending, queue.running_tasks)
    return before - length(queue.running_tasks)
end
function track_monitor_task!(queue::MonitorTaskQueue, task)
    if length(queue.running_tasks) >= queue.prune_at
        prune_monitor_tasks!(queue)
        queue.prune_at = max(MONITOR_PRUNE_MIN, 2 * length(queue.running_tasks))
    end
    push!(queue.running_tasks, WeakRef(task))
    return
end
function enqueue!(queue::MonitorTaskQueue, spec::Pair{EagerTaskSpec,EagerThunk})
    track_monitor_task!(queue, spec[2])
    enqueue!(queue.upper_queue, spec)
end

function enqueue!(queue::MonitorTaskQueue, specs::Vector{Pair{EagerTaskSpec,EagerThunk}})
    for (_, task) in specs
        track_monitor_task!(queue, task)
    end
    enqueue!(queue.upper_queue, specs)
end

# The long-lived default must not capture whichever scoped queue first needs it.
const MONITOR_QUEUE = TaskLocalValue{MonitorTaskQueue}(() -> MonitorTaskQueue(EagerTaskQueue()))

"""
    monitor() -> nothing

Wait for the current Julia task's monitored submissions while displaying progress.
Keep the returned task handles alive while monitoring them. Direct submissions
and the standard bulk, sequential and wait-all helpers use the default monitor;
custom task queues must forward to that monitor to be included. Submissions made
by other Julia tasks, including nested Dagger tasks, have their own monitors.

Completed or collected handles are removed. This function does not fetch results
or rethrow task failures; use `fetch` on the returned handles to check results.
"""
function monitor()
    queue = MONITOR_QUEUE[]
    running_tasks = queue.running_tasks
    isempty(running_tasks) && return

    ntasks = length(running_tasks)
    meter = Progress(ntasks;
                     desc="Waiting for $ntasks tasks...",
                     dt=0.01, showspeed=true)
    while !isempty(running_tasks)
        # Compact once: repeated deletions would shift the same pending tail.
        finished = prune_monitor_tasks!(queue)
        for _ in 1:finished
            next!(meter)
        end
        sleep(0.01)
    end
    finish!(meter)
    queue.prune_at = MONITOR_PRUNE_MIN

    return
end
