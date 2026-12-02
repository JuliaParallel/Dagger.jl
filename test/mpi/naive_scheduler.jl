@testset "Naive MPI placement ignores rank-local costs" begin
    comm = MPI.COMM_WORLD
    rank = MPI.Comm_rank(comm)
    if MPI.Comm_size(comm) >= 2
        mpi_ext = Base.get_extension(Dagger, :MPIExt)
        accel = Dagger.current_acceleration()
        available = collect(Dagger.get_processors(mpi_ext.MPIClusterProc(comm)))
        Dagger.select_processors_uniform!(available, accel)
        candidates = Dagger.Processor[first(p for p in available if p.rank == r && p.innerProc isa Dagger.ThreadProc)
                                      for r in 0:1]
        Dagger.Sch.init_eager()
        sch_state = Dagger.Sch.EAGER_STATE[]
        saved = lock(sch_state.worker_time_pressure) do pressure
            old = get(pressure, 1, nothing)
            # Opposite metrics would make independent cost rankings disagree.
            pressure[1] = Dict{Dagger.Processor,Threads.Atomic{UInt64}}(
                candidates[1] => Threads.Atomic{UInt64}(iseven(rank) ? 10^12 : 0),
                candidates[2] => Threads.Atomic{UInt64}(iseven(rank) ? 0 : 10^12))
            old
        end
        try
            args = Dagger.Argument[Dagger.Argument(0, identity)]
            spec = Dagger.DTaskSpec(args, Dagger.Options())
            # This is metadata only: no task is submitted on any rank.
            task = Dagger.DTask(UInt(7), Dagger.ThunkFuture(), Dagger.DTaskMetadata(Any))
            state = Dagger.DataDepsState()
            chosen = Dagger.datadeps_schedule_task(Dagger.NaiveScheduler(), state,
                         candidates, Dagger.AnyScope(), Dagger.AnyScope(), spec, task)
            index = something(findfirst(==(chosen), candidates))
            choices = MPI.Allgather(index, comm)
            @test all(==(first(choices)), choices)
            @test index == mod1(task.uid, length(candidates))
            pinned = Dagger.datadeps_schedule_task(Dagger.NaiveScheduler(), state,
                         candidates, Dagger.AnyScope(), Dagger.ExactScope(candidates[2]), spec, task)
            @test pinned == candidates[2]
        finally
            lock(sch_state.worker_time_pressure) do pressure
                saved === nothing ? delete!(pressure, 1) : (pressure[1] = saved)
            end
        end
    end
end
