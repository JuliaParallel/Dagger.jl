# Run in fresh MPI processes, before any shared task warms the eager scheduler:
# julia --project=test/mpi/env test/mpi/run.jl 2 4,0 test/mpi/cold_rank_local.jl [distributed]
using Dagger, MPI, Test
Dagger.accelerate!(:mpi)
const comm = MPI.COMM_WORLD
const rank = MPI.Comm_rank(comm)
if rank == 0
    if isempty(ARGS) || ARGS[1] == "rank-local"
        Dagger.with_rank_local() do
            @test fetch(Dagger.@spawn identity(1)) == 1
        end
    else
        @test fetch(Dagger.@spawn acceleration=Dagger.DistributedAcceleration() identity(1)) == 1
    end
end
@test allequal(MPI.Allgather(Int(Dagger.ID_COUNTER[]), comm))
Dagger.barrier()
@test fetch(Dagger.@spawn +(2, 3)) == 5
Dagger.barrier()
println("COLD_LOCAL_OK rank=", rank)
