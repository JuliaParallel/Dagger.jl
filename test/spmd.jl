using Dagger, Test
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

@testset "SPMD context lifetime" begin
    channels = fill!(Matrix{Union{Dagger.RemoteChannel,Nothing}}(undef,1,1),nothing)
    old = (Dagger.SPMD_INIT[], Dagger.SPMD_RANK[], Dagger.SPMD_SIZE[],
           Dagger.SPMD_ALL_CHANNELS[], Dagger.SPMD_SCOPE[])
    @test Dagger._spmd_exec(1,1,channels,Dagger.AnyScope()) do
        @test Dagger.spmd_rank() == 1
        @test Dagger.spmd_size() == 1
        42
    end == 42
    @test (Dagger.SPMD_INIT[], Dagger.SPMD_RANK[], Dagger.SPMD_SIZE[],
           Dagger.SPMD_ALL_CHANNELS[], Dagger.SPMD_SCOPE[]) == old
    @test_throws ErrorException Dagger._spmd_exec(()->error("rank failed"),1,1,channels,Dagger.AnyScope())
    @test (Dagger.SPMD_INIT[], Dagger.SPMD_RANK[], Dagger.SPMD_SIZE[],
           Dagger.SPMD_ALL_CHANNELS[], Dagger.SPMD_SCOPE[]) == old
    @test_throws ConcurrencyViolationError Dagger.spmd_rank()
end

@testset "Public SPMD reduction and processor strategies" begin
    for strategy in (nothing, :threads, :workers)
        n = strategy === :workers ? 1 : min(2,Threads.nthreads())
        arrays = [fill(Float64(i),5) for i in 1:n]
        tasks = Dagger.spmd(n, arrays; parallelize=strategy) do A
            Dagger.spmd_reduce!(+,A;num_splits=2)
            A
        end
        @test all(fetch(t) == fill(sum(1:n),5) for t in tasks)
    end
    @test_throws ArgumentError Dagger.spmd(()->nothing,0)
end

@testset "Nonmutating SPMD reduction" begin
    n = min(2,Threads.nthreads())
    arrays = [fill(Float64(i),5) for i in 1:n]
    tasks = Dagger.spmd(n,arrays;parallelize=:threads) do A
        result = Dagger.spmd_reduce(+,A;num_splits=2)
        result,A
    end
    values = fetch.(tasks)
    @test all(pair->pair[1] == fill(sum(1:n),5),values)
    @test all(values[i][2] == fill(Float64(i),5) for i in 1:n)
end
