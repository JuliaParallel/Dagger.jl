"""
    ThreadProc <: Processor

Julia CPU (OS) thread, identified by Julia thread ID.

Dagger creates one `ThreadProc` per thread of Julia's default thread pool, and
none for interactive threads (see `Dagger.default_pool_tids`).
"""
struct ThreadProc <: Processor
    owner::Int
    tid::Int
end

"""
    default_pool_tids() -> Vector{Int}

The IDs of this process's default-pool threads: the threads that Dagger creates
a [`ThreadProc`](@ref) for, and so the only threads that run Dagger tasks.

Interactive threads are left out. Julia starts one by default since 1.12 (and
with `julia -t N,M` before that), and numbers them first. With `M` interactive
threads, the default pool is `M+1:M+N`; the usual single interactive thread puts
it at `2:N+1`. Thread 1 is then interactive. `Threads.nthreads()` counts
only the default pool. The main task (and the REPL) run on thread 1 in that
case. Julia reserves interactive threads for short, latency-sensitive work, and
running arbitrary tasks there would make the REPL, and anything else that
expects that thread to respond quickly, wait behind them.
"""
default_pool_tids() = Threads.threadpooltids(:default)

# `first(default_pool_tids())` without allocating a vector: Julia numbers the
# interactive pool first, so the default pool starts right after it (this is
# how `Threads.threadpooltids` itself computes the range).
first_default_tid() = Threads.threadpoolsize(:interactive) + 1

# Worker `pid`'s lowest-numbered CPU thread processor, for code that means "the
# worker's first thread". Not `ThreadProc(pid, 1)`: when the worker has an
# interactive thread, that is thread 1, and Dagger has no processor for it.
function first_thread_proc(pid::Int=myid())
    first_proc = nothing
    for proc in get_processors(OSProc(pid))
        proc isa ThreadProc || continue
        if first_proc === nothing || proc.tid < first_proc.tid
            first_proc = proc
        end
    end
    first_proc === nothing && error("Worker $pid has no CPU thread processors")
    return first_proc::ThreadProc
end

iscompatible(proc::ThreadProc, opts, f, args...) = true
iscompatible_func(proc::ThreadProc, opts, f) = true
iscompatible_arg(proc::ThreadProc, opts, x) = true
function execute!(proc::ThreadProc, @nospecialize(f), @nospecialize(args...); @nospecialize(kwargs...))
    tls = get_tls()
    if Threads.threadid() == proc.tid && Base.current_task().sticky
        # Already pinned to this processor's thread (the normal case when the
        # scheduler runs us on a pooled, pinned task): run inline instead of
        # spawning and fetching a second Task. TLS is already ours.
        return execute_thread_function(f, args...; kwargs...)
    end
    # FIXME: Use return type of the call to specialize container
    result = Ref{Any}()
    task = Task() do
        set_tls!(tls)
        if task_logging_enabled()
            TimespanLogging.prof_task_put!(tls.sch_handle.thunk_id.id)
        end
        # Clock the call here, on the thread it runs on (see
        # `KernelTimeMetric`); `tls` is the caller's, read after `fetch`.
        t0 = cputhreadtime()
        result[] = @invokelatest f(args...; kwargs...)
        tls.metrics_kernel_time = cputhreadtime() - t0
        return
    end
    set_task_tid!(task, proc.tid)
    schedule(task)
    try
        fetch(task)
        return result[]
    catch err
        if err isa InterruptException
            # Direct interrupt hit us, propagate cancellation signal
            # FIXME: We should tell the scheduler that the user hit Ctrl-C
            if !istaskdone(task)
                Threads.@spawn Base.throwto(task, InterruptException())
            end
        end
        err, frames = Base.current_exceptions(task)[1]
        rethrow(CapturedException(err, frames))
    end
end
get_parent(proc::ThreadProc) = OSProc(proc.owner)
default_enabled(proc::ThreadProc) = true
short_name(proc::ThreadProc) = "W: $(proc.owner), TID: $(proc.tid)"

# TODO: ThreadGroupProc?

# Shared by the pinned CPU fast path and accelerations that allow execution
# on whichever default-pool thread is currently running the scheduler task.
function execute_thread_function(@nospecialize(f), @nospecialize(args...); @nospecialize(kwargs...))
    if task_logging_enabled()
        TimespanLogging.prof_task_put!(get_tls().sch_handle.thunk_id.id)
    end
    try
        tls = get_tls()
        t0 = cputhreadtime()
        ret = @invokelatest f(args...; kwargs...)
        tls.metrics_kernel_time = cputhreadtime() - t0
        return ret
    catch err
        err isa InterruptException && rethrow()
        rethrow(CapturedException(err, catch_backtrace()))
    end
end
