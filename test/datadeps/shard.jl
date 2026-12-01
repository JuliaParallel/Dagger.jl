@testset "Shard piece selection" begin
    owner = Dagger.OSProc()
    proc = first(filter(p -> p isa Dagger.ThreadProc, Dagger.get_processors(owner)))
    parent_piece = Dagger.tochunk(zeros(4))
    exact_piece = Dagger.tochunk(ones(4))
    pieces = Dict{Dagger.Processor,Dagger.Chunk}(owner => parent_piece, proc => exact_piece)
    shard = Dagger.Shard(pieces)
    @test Dagger.shard_unwrap(shard, proc) === exact_piece
    @test Dagger.shard_unwrap(shard, owner) === parent_piece
    parent_only = Dagger.Shard(Dict{Dagger.Processor,Dagger.Chunk}(owner => parent_piece))
    @test Dagger.shard_unwrap(parent_only, proc) === parent_piece
    @test_throws KeyError Dagger.shard_unwrap(Dagger.Shard(Dict{Dagger.Processor,Dagger.Chunk}()), proc)
    @test_throws ArgumentError Dagger.aliasing(shard)

    # Pin both tasks so they select the same ancestor-owned piece. The reader
    # must observe the write, and the user's original piece remains accessible.
    result = Dagger.spawn_datadeps(; scheduler=:roundrobin) do
        Dagger.@spawn scope=Dagger.ExactScope(proc) fill!(InOut(parent_only), 3.0)
        Dagger.@spawn scope=Dagger.ExactScope(proc) sum(In(parent_only))
    end
    @test fetch(result) == 12.0
    @test fetch(parent_piece) == fill(3.0, 4)
    @test fetch(exact_piece) == ones(4)
end

@testset "Shard ordering on a remote piece" begin
    if length(Dagger.procs()) > 1
        worker = first(Dagger.workers())
        owner = Dagger.OSProc(worker)
        proc = first(filter(p -> p isa Dagger.ThreadProc, Dagger.get_processors(owner)))
        state = Dagger.shard(() -> zeros(4); workers=[worker])
        result = Dagger.spawn_datadeps(;scheduler=:roundrobin) do
            Dagger.@spawn scope=Dagger.ExactScope(proc) fill!(InOut(state), 5.0)
            Dagger.@spawn scope=Dagger.ExactScope(proc) sum(In(state))
        end
        @test fetch(result) == 20.0
        @test fetch(state.chunks[owner]) == fill(5.0,4)
    end
end
