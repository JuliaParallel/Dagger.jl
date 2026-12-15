# Run directly in a fresh singleton process, never inside mpiexec: the
# workload starts and tears down the process-wide MPI acceleration/scheduler.
using Dagger, MPI, Test
const MPIExt = Base.get_extension(Dagger, :MPIExt)
const mode = only(ARGS)
mode in ("normal", "chunk-failure", "init-failure") || error("unknown workload test mode: $mode")

if mode == "chunk-failure"
    @eval Dagger tochunk(::Matrix{Float64}) = error("injected workload chunk failure")
elseif mode == "init-failure"
    # Initialization has started its relay/node map but has not installed the
    # acceleration in TLS yet. Cleanup must use the requested acceleration.
    @eval MPIExt sync_mpi_rng!(::MPI.Comm) = error("injected workload initialization failure")
end

try
    @testset "MPI precompile cleanup: $mode" begin
        if mode == "normal"
            @test MPIExt.mpi_precompile_workload() === nothing
        else
            @test_throws ErrorException MPIExt.mpi_precompile_workload()
        end
        @test MPI.Initialized() && MPI.Comm_size(MPI.COMM_WORLD) == 1
        @test lock(isempty, MPIExt.BCAST_STATES)
        @test lock(isempty, MPIExt.MPI_INITIALIZED_COMMS)
        @test lock(isempty, MPIExt.MPI_NODE_UUIDS)
        @test lock(MPIExt.MPI_PROC_CACHE_LOCK) do
            isempty(MPIExt.MPIClusterProcChildren) && isempty(MPIExt.MPIUniformProcsCache)
        end
        @test Dagger.current_acceleration() isa Dagger.DistributedAcceleration
    end
finally
    # Rescue a failed cleanup assertion before exiting; the regression must
    # report a failure rather than leave a relay or scheduler hanging.
    MPI.Initialized() && MPIExt.finalize_acceleration!(MPIExt.MPIAcceleration(MPI.COMM_WORLD))
    Dagger.set_task_acceleration!(Dagger.DistributedAcceleration())
    Dagger.Sch.EAGER_STATE[] === nothing || Dagger.shutdown_precompile_workload!()
end
