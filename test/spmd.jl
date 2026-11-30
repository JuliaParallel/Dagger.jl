using Dagger, Test, Distributed
using Dagger: DArray, DMatrix, Blocks
# Each rank supplies one tile over its local array, as spmd_reduce! does.
@testset "Split allreduce" begin
 for n in (1,2,3), dims in ((5,), (3,5)), split_dim in 1:length(dims), splits in (1,2,4)
  arrays = [fill(Float64(i),dims) for i in 1:n]
  xs = [Dagger.distribute(A,Blocks(dims...)) for A in arrays]
  Dagger.allreduce!(+,xs;num_splits=splits,split_dim)
  @test all(x->collect(x) == fill(sum(1:n),dims),xs)
 end
end
