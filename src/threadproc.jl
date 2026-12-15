"""
    ThreadProc <: Processor

Julia CPU (OS) thread, identified by Julia thread ID.
"""
struct ThreadProc <: Processor
    owner::Int
    tid::Int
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
        if task_logging_enabled()
            TimespanLogging.prof_task_put!(tls.sch_handle.thunk_id.id)
        end
        try
            return @invokelatest f(args...; kwargs...)
        catch err
            err isa InterruptException && rethrow()
            rethrow(CapturedException(err, catch_backtrace()))
        end
    end
    # FIXME: Use return type of the call to specialize container
    result = Ref{Any}()
    task = Task() do
        set_tls!(tls)
        if task_logging_enabled()
            TimespanLogging.prof_task_put!(tls.sch_handle.thunk_id.id)
        end
        result[] = @invokelatest f(args...; kwargs...)
        return
    end
    set_task_tid!(task, proc.tid)
    schedule(task)
    fetch_inner_task(task)
    return result[]
end

"""
    fetch_inner_task(task::Task)

For a processor's `execute!` that runs the Dagger task's function in a second
Julia task `task` (on another thread, or with a device context): waits for
`task` and returns its result, as `fetch` does, with these differences:

- If the current task is interrupted meanwhile (a forced cancellation, see
  `interrupt_task!`, which interrupts the Julia task running `execute!`), the
  interrupt is passed on to `task` (`forward_interrupt!`), and the call waits
  for `task` to finish before rethrowing. The function is thus interrupted, and
  never left running unwaited. (Device work it already submitted still runs to
  completion: only the Julia task is interrupted.)
- A failure of `task` is rethrown as a `CapturedException` carrying `task`'s
  backtrace.
"""
function fetch_inner_task(task::Task)
    try
        return fetch(task)
    catch err
        if err isa InterruptException && !istaskdone(task)
            forward_interrupt!(task)
        end
        istaskfailed(task) || rethrow()
        err, frames = Base.current_exceptions(task)[1]
        rethrow(CapturedException(err, frames))
    end
end

"""
    forward_interrupt!(task::Task)

Interrupts `task`, which runs a Dagger task's function on behalf of the current
task (itself interrupted), and waits for it to finish. Further interrupts of the
current task meanwhile are ignored: `task` was already asked to stop, and must
not be left running unwaited. Used by `fetch_inner_task`.
"""
function forward_interrupt!(task::Task)
    token = CancelToken()
    enter_interruptible!(token)
    interrupt_task!(task, token)
    while !istaskdone(task)
        try
            wait(task)
        catch err
            # `wait` throws `task`'s own failure once it is done
            err isa InterruptException || istaskdone(task) || rethrow()
        end
    end
    return
end
get_parent(proc::ThreadProc) = OSProc(proc.owner)
default_enabled(proc::ThreadProc) = true
short_name(proc::ThreadProc) = "W: $(proc.owner), TID: $(proc.tid)"

# TODO: ThreadGroupProc?
