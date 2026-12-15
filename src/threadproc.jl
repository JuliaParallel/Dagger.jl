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
    try
        fetch(task)
        return result[]
    catch err
        if err isa InterruptException && !istaskdone(task)
            # The interrupt (such as a forced cancellation, see
            # `interrupt_task!`) hit this task while it waits for `task`, which
            # runs the function: pass it on, and wait for the function to end
            forward_interrupt!(task)
        end
        istaskfailed(task) || rethrow()
        err, frames = Base.current_exceptions(task)[1]
        rethrow(CapturedException(err, frames))
    end
end

# Interrupts `task`, which runs a Dagger task's function on behalf of the
# current task (which was itself interrupted), and waits for it to finish.
# Further interrupts of the current task meanwhile are ignored: `task` was
# already asked to stop, and must not be left running unwaited.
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
