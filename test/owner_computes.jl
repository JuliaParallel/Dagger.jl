include("owner_computes_defs.jl")
@testset "Owner-computes layer (one process)" begin
    owner_computes_checks(0, 1)
end

mutable struct DelayedTileReceive <: Dagger.TileTransport
    ready::Base.Event
    buffer::Any
end
Dagger.tile_rank(::DelayedTileReceive) = 0
Dagger.tile_nranks(::DelayedTileReceive) = 2
Dagger.tile_barrier(::DelayedTileReceive) = nothing
Dagger.tile_allreduce_max(::DelayedTileReceive, value::Int) = value
function Dagger.tile_post_recv(tr::DelayedTileReceive, array, source, tag)
    tr.buffer = array
    return tr.ready
end
@testset "Region completion waits for a receive without a consumer kernel" begin
    tr = DelayedTileReceive(Base.Event(), nothing)
    space = Dagger.TileSpace(1, _ -> 0, _ -> (4,), _ -> zeros(4); transport=tr)
    space.holders[1] = UInt64(2) # A newer version is held only on rank1.
    Dagger._tile_ensure!(space, 1, 0)
    entered = Base.Event()
    waiter = Threads.@spawn begin
        notify(entered)
        Dagger.tile_wait_all!(space)
    end
    wait(entered)
    try
        @test timedwait(() -> istaskdone(waiter), 0.05; pollint=0.001) == :timed_out
        fill!(tr.buffer, 7.0)
    finally
        notify(tr.ready)
    end
    @test timedwait(() -> istaskdone(waiter), 10) == :ok
    istaskdone(waiter) && @test fetch(waiter) == (nothing, 0)
    @test Dagger.tile_data(space, 1) == fill(7.0, 4)
end

mutable struct PendingTileSend <: Dagger.TileTransport
    posted::Base.Event
    done::Base.Event
    tags::Vector{Int}
end
Dagger.tile_rank(::PendingTileSend) = 0
Dagger.tile_nranks(::PendingTileSend) = 2
Dagger.tile_barrier(::PendingTileSend) = nothing
Dagger.tile_allreduce_max(::PendingTileSend, value::Int) = value
function Dagger.tile_post_send(tr::PendingTileSend, array, dest, tag)
    push!(tr.tags, tag)
    notify(tr.posted)
    return tr.done
end
@testset "Tile tags are reused only after pending sends complete" begin
    @test Dagger.TAG_MOD + 4999 <= 32767
    tr = PendingTileSend(Base.Event(), Base.Event(), Int[])
    space = Dagger.TileSpace(2, _ -> 0, _ -> (1,), id -> [Float64(id)]; transport=tr)
    Dagger._tile_ensure!(space, 1, 1)
    wait(tr.posted)
    space.pairseq[2] = Dagger.TAG_MOD # Force the next transfer to hit the reuse boundary.
    entered = Base.Event()
    next_transfer = Threads.@spawn begin
        notify(entered)
        Dagger._tile_ensure!(space, 2, 1)
    end
    wait(entered)
    try
        @test timedwait(() -> istaskdone(next_transfer), 0.05; pollint=0.001) == :timed_out
    finally
        notify(tr.done)
    end
    @test timedwait(() -> istaskdone(next_transfer), 10) == :ok
    istaskdone(next_transfer) && fetch(next_transfer)
    @test space.pairseq[2] == 1
    Dagger.tile_sync!(space)
    @test tr.tags == [1, 1]
    @test all(iszero, space.pairseq)
end

@testset "Tile spaces inside an outer threaded loop" begin
    values = zeros(Int, 4)
    Threads.@threads for i in eachindex(values)
        space = Dagger.TileSpace(1, _ -> 0, _ -> (1,), _ -> [i])
        Dagger.tile_spawn!(space, x -> (x[1] += 1), Dagger.TileRW(1); at=0)
        Dagger.tile_restore!(space)
        values[i] = Dagger.tile_data(space, 1)[1]
    end
    @test values == collect(2:5)
end

@testset "Internal tag drains defer kernel errors until finalization" begin
    tr = PendingTileSend(Base.Event(), Base.Event(), Int[])
    notify(tr.done)
    space = Dagger.TileSpace(1, _ -> 0, _ -> (1,), _ -> [1.0]; transport=tr)
    push!(space.all_tasks, Dagger.light_spawn(() -> error("drained kernel failure")))
    space.pairseq[2] = Dagger.TAG_MOD
    @test Dagger._tile_ensure!(space, 1, 1) === nothing
    err, failed = Dagger.tile_wait_all!(space)
    @test err !== nothing
    @test failed == 1
    @test_throws Exception Dagger.tile_sync!(space)
end
