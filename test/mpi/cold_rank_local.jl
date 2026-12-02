using Dagger,MPI,Test
Dagger.accelerate!(:mpi)
const comm=MPI.COMM_WORLD
const rank=MPI.Comm_rank(comm)
if rank==0
 local_graph = isempty(ARGS) || ARGS[1] == "rank-local"
 if local_graph
 Dagger.with_rank_local() do
  @test fetch(Dagger.@spawn identity(1))==1
 end
 else
  @test fetch(Dagger.@spawn acceleration=Dagger.DistributedAcceleration() identity(1))==1
 end
end
@test allequal(MPI.Allgather(Int(Dagger.ID_COUNTER[]),comm))
Dagger.barrier()
@test fetch(Dagger.@spawn +(2,3))==5
println("COLD_LOCAL_OK rank=",rank)
