module PythonExt

if isdefined(Base, :get_extension)
    using PythonCall
else
    using ..PythonCall
end

import Dagger
import Dagger: Processor, OSProc, ThreadProc, Chunk
import Dagger: myid

const CPUProc = Union{OSProc, ThreadProc}

struct PythonProcessor <: Processor
    owner::Int
end

# PythonCall initializes its interpreter on the importing Julia thread, which
# need not be thread 1. Discover that thread once rather than sharing its
# request/response channel for every task execution.
const PYTHON_GIL_THREAD = Ref{Int}(0)

Dagger.root_worker_id(proc::PythonProcessor) = proc.owner
Dagger.get_parent(proc::PythonProcessor) = OSProc(proc.owner)
Dagger.default_enabled(::PythonProcessor) = true

Dagger.iscompatible_func(::ThreadProc, opts, ::Type{Py}) = false
Dagger.iscompatible_func(::PythonProcessor, opts, ::Type{Py}) = true
Dagger.iscompatible_arg(::PythonProcessor, opts, ::Type{Py}) = true
Dagger.iscompatible_arg(::PythonProcessor, opts, ::Type{<:PyArray}) = true

Dagger.move(from_proc::CPUProc, to_proc::PythonProcessor, x::Chunk) =
    Dagger.move(from_proc, to_proc, Dagger.move(from_proc, Dagger.get_parent(to_proc), x))
Dagger.move(::CPUProc, ::PythonProcessor, x) = Py(x)
Dagger.move(::CPUProc, ::PythonProcessor, x::Py) = x
Dagger.move(::CPUProc, ::PythonProcessor, x::PyArray) = x
# FIXME: Conversion from Python to Julia

function Dagger.execute!(::PythonProcessor, f, args...; kwargs...)
    @assert f isa Py "Function must be a Python object"
    # Dagger may run this task on any thread (the task is not pinned), but
    # CPython requires that the GIL is held by the calling thread. By default
    # the GIL is held by the thread that initialized Python (the main thread),
    # so calling into Python from a Dagger worker thread without the GIL
    # segfaults. Like PythonCall's own approach (see `Base.propertynames`),
    # if the current thread holds the GIL, call directly; otherwise hand the
    # call off to the GIL-holding main thread.
    if PythonCall.C.PyGILState_Check() == 1
        return f(args...; kwargs...)
    else
        # PythonCall's shared request/response channels neither associate a
        # reply with its caller nor keep exception rendering on the GIL owner.
        # A private task gives each invocation its own result, including when
        # its waiter is cancelled. Return exceptions as values so fetch does
        # not render a Python exception on the waiting CPU thread.
        # The old Python helper did not run with Dagger TLS. Keep that
        # behavior: a cancelled caller can recycle its pooled task metadata
        # while this Python invocation is still finishing.
        logging = Dagger.task_logging_enabled()
        task_id = logging ? (Dagger.task_id()::Int) : 0
        task = Task() do
            try
                PythonCall.C.PyGILState_Check() == 1 || error("Python's interpreter thread no longer holds the GIL")
                if logging
                    Dagger.TimespanLogging.prof_task_put!(task_id)
                end
                Some(f(args...; kwargs...))
            catch err
                CapturedException(err, catch_backtrace())
            end
        end
        Dagger.set_task_tid!(task, PYTHON_GIL_THREAD[])
        schedule(task)
        response = fetch(task)
        if response isa CapturedException
            response.ex isa InterruptException && throw(response.ex)
            throw(response)
        end
        return something(response)
    end
end

# CPU work stealing can select Python work through ThreadProc's broad
# compatibility predicate. Keep the CPU execution's profiling/error handling,
# but invoke Python through the same GIL-safe path as its own processor.
function Dagger.execute!(proc::ThreadProc, f::Py, args...; kwargs...)
    # Match this branch's inline CPU wrapper without changing its generic path.
    if Dagger.task_logging_enabled()
        Dagger.TimespanLogging.prof_task_put!(Dagger.get_tls().sch_handle.thunk_id.id)
    end
    try
        return Base.invokelatest(Dagger.execute!, PythonProcessor(proc.owner),
                                 f, args...; kwargs...)
    catch err
        err isa InterruptException && rethrow()
        rethrow(CapturedException(err, catch_backtrace()))
    end
end

# CPU work stealing can select Python work through ThreadProc's broad
# compatibility predicate. Keep the CPU execution's profiling/error handling,
# but invoke Python through the same GIL-safe path as its own processor.
function Dagger.execute!(proc::ThreadProc, f::Py, args...; kwargs...)
    return Dagger.execute_thread_function(Dagger.execute!, PythonProcessor(proc.owner),
                                         f, args...; kwargs...)
end

function __init__()
    PYTHON_GIL_THREAD[] = if PythonCall.C.PyGILState_Check() == 1
        Threads.threadid()
    else
        PythonCall.C.on_main_thread(Threads.threadid)::Int
    end
    Dagger.add_processor_callback!(:pythonproc) do
        return PythonProcessor(myid())
    end
end

end # module PythonExt
