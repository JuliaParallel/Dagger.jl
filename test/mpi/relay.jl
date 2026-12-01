# The broadcast relay must keep forwarding while the driver thread is busy. A relay that shares the
# driver's thread stalls behind a driver parked in a blocking call (a long non-yielding computation,
# an `MPI` collective), and the ranks that wait for what it forwards wait with it.
relay_union_value() = rand() < 2 ? 1 : "never"      # non-concrete result type: broadcast to every rank
relay_delayed_union_value(delay::Float64) = (sleep(delay); relay_union_value())
relay_stamp(x) = time()
relay_hog(seconds::Float64) = (t0 = time(); while time() - t0 < seconds; end; nothing)

@testset "Broadcast relay is independent of the driver thread" begin
    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    pin(r) = Dagger.ExactScope(last(filter(p -> p.rank == r, cpus)))
    # A driver that has scheduled an `@async` task (Distributed's transport does) is thread-bound for
    # good, and a `Task` it creates starts on its thread even with `sticky = false`. Restart the relay
    # from such a driver, as a session that used Distributed first would have started it.
    wait(@async nothing)
    @test Base.current_task().sticky
    MPI.Barrier(comm)
    MPIExt.stop_bcast_relay!(accel.comm)
    Dagger.with_options(; scope=pin(0)) do
        MPIExt.start_bcast_relay!(accel.comm)
    end
    relay = lock(MPIExt.BCAST_STATES) do states
        states[accel.comm].relay
    end
    @static if VERSION >= v"1.11-"
        @test getfield(relay, :scope) === nothing
    else
        @test getfield(relay, :logstate) === nothing
    end
    MPI.Barrier(comm)
    # Whatever its placement, it forwards broadcasts
    w = Dagger.@spawn scope=pin(0) relay_union_value()
    @test fetch(Dagger.@spawn scope=pin(nranks - 1) relay_stamp(w)) isa Float64
    MPI.Barrier(comm)
    if nranks >= 2 && Threads.nthreads(:default) >= 4
        # Warm the delayed producer and its consumer before measuring. Its
        # metadata must arrive after the destination driver starts its hog,
        # rather than slipping through during the planning sleep below.
        warm = Dagger.@spawn scope=pin(0) relay_delayed_union_value(0.0)
        fetch(Dagger.@spawn scope=pin(nranks - 1) relay_stamp(warm))
        MPI.Barrier(comm)
        x = Dagger.@spawn scope=pin(0) relay_delayed_union_value(0.6)
        s = Dagger.@spawn scope=pin(nranks - 1) relay_stamp(x)
        hog_start = hog_end = 0.0
        if rank == nranks - 1
            sleep(0.2)           # let the tasks be planned
            hog_start = time()
            relay_hog(1.5)
            hog_end = time()
        end
        started = fetch(s)
        # All three timestamps come from the destination. The consumer must
        # actually start while its driver is unable to forward the metadata.
        rank == nranks - 1 && @test hog_start < started < hog_end
        MPI.Barrier(comm)
    end
end
