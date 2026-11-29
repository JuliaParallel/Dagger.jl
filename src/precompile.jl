@compile_workload begin
    system_uuid()
    add_processor_callback!("__cpu_thread_1__") do
        ThreadProc(1, 1)
    end
    # FIXME: t1 = @spawn 1+1
    t1 = spawn(+, 1, 1)
    fetch(t1)
    t2 = spawn(+, 1, t1)
    fetch(t2)

    # Clean up refs
    t1 = nothing; t2 = nothing
    state = Sch.EAGER_STATE[]
    for i in 1:5
        lock(state.thunk_dict) do d; length(d); end == 1 && break
        GC.gc()
        yield()
    end

    # Halt scheduler
    notify(state.halt)
    put!(state.chan, Sch.TaskResult(1, OSProc(), 0, Sch.SchedulerHaltedException(), nothing))
    state = nothing

    # Wait for halt
    while Sch.EAGER_INIT[]
        sleep(0.5)
    end

    # Final clean-up
    Sch.EAGER_CONTEXT[] = nothing
    GC.gc(); sleep(0.5)
    lock(Sch.ERRORMONITOR_TRACKED) do tracked
        for (name, t) in tracked
            if t.state == :runnable
                Threads.@spawn Base.throwto(t, InterruptException())
            end
        end
    end
    # A `Task` cannot be serialized into the image, so the tracked list must be
    # empty when it is written. Let the interrupted tasks finish first, then
    # drop every entry (nothing sweeps the list in the background).
    waited = timedwait(10.0; pollint=0.01) do
        lock(Sch.ERRORMONITOR_TRACKED) do tracked
            all(o -> istaskdone(last(o)), tracked)
        end
    end
    still_running = lock(Sch.ERRORMONITOR_TRACKED) do tracked
        names = String[first(o) for o in tracked if !istaskdone(last(o))]
        empty!(tracked)
        Sch.ERRORMONITOR_SWEEP_AT[] = Sch.ERRORMONITOR_SWEEP_MIN
        names
    end
    # Reached only when an interrupted task ignored its `InterruptException`
    # for 10 s; say so rather than dropping it silently.
    if waited !== :ok && !isempty(still_running)
        @warn "Dagger precompile workload: $(length(still_running)) tracked task(s) still running after 10 s; dropping them" tasks=still_running
    end
    MemPool.exit_hook()
    GC.gc()
    yield()
    @assert isempty(Sch.WORKER_MONITOR_CHANS)
    @assert isempty(Sch.WORKER_MONITOR_TASKS)
    ID_COUNTER[] = 1
    # Clear the precompile-time UUID cache so it is not baked into the compiled
    # image; __init__ re-populates it from the shared UUID file at load time.
    delete!(SYSTEM_UUIDS, myid())
end
