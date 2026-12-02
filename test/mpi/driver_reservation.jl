struct DriverReservationProbe <: Dagger.Processor
    enabled::Bool
    reserved::Bool
end
Dagger.default_enabled(p::DriverReservationProbe) = p.enabled
Dagger.is_driver_thread_proc(p::DriverReservationProbe) = p.reserved

@testset "Round-robin driver reservation uses eligible alternatives" begin
    # Model one CPU thread per rank alongside a disabled accelerator. This
    # selection probe does not execute on the synthetic processors.
    procs = Dagger.Processor[MPIExt.MPIProcessor(Dagger.ThreadProc(1, 1), comm, r) for r in 0:nranks-1]
    push!(procs, MPIExt.MPIProcessor(DriverReservationProbe(false, false), comm, 0))
    sched = Dagger.RoundRobinScheduler()
    state = Dagger.DataDepsState()
    spec = Dagger.DTaskSpec((), Dagger.Options())
    task = Dagger.DTask(0, Dagger.ThunkFuture(), Dagger.DTaskMetadata(Any))
    all_scope = Dagger.UnionScope(map(Dagger.ExactScope, procs))
    chosen = [Dagger.datadeps_schedule_task(sched, state, procs, all_scope,
                                           Dagger.DefaultScope(), spec, task).rank for _ in 1:4nranks]
    @test chosen == repeat(collect(0:nranks-1), 4)
    @test !Dagger.roundrobin_avoid_driver!(sched, procs)
    @test Dagger.is_driver_thread_proc(MPIExt.MPIProcessor(DriverReservationProbe(true, true), comm, 0))
    # A new region snapshot can contain an enabled non-driver CPU.
    next_procs = copy(procs)
    push!(next_procs, MPIExt.MPIProcessor(Dagger.ThreadProc(1, 2), comm, 0))
    @test Dagger.roundrobin_avoid_driver!(sched, next_procs)
    @test Dagger._with_default_acceleration() do
        !Dagger.roundrobin_avoid_driver!(sched, next_procs)
    end
    @test Dagger.roundrobin_avoid_driver!(sched, next_procs)
    @test similar(sched).driver_procs === nothing
end
