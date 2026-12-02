# Owner-computes layer over MPI: Cholesky, LU, GEMM, a hopping chain and a failing kernel, each compared with the sequential result (rank 0 gathers).
include(joinpath(@__DIR__, "..", "owner_computes_defs.jl"))
@testset "Owner-computes layer over MPI ($(MPI.Comm_size(comm)) ranks)" begin
    owner_computes_checks(MPI.Comm_rank(comm), MPI.Comm_size(comm))
end

@testset "Owner-computes message contexts are isolated" begin
    completed = Threads.Atomic{Bool}(false)
    watchdog = Threads.@spawn begin
        for _ in 1:600
            completed[] && return
            sleep(0.1)
        end
        println(stderr, "Owner-computes isolated-transport test timed out on rank ", rank)
        exit(124)
    end
    try
        transport = Dagger.tile_transport(Dagger.current_acceleration())
        @test transport.comm != comm
        @test transport === Dagger.tile_transport(Dagger.current_acceleration())
        # Borrowed equivalent wrappers must share the hit even after rank-local GC.
        owned = MPI.Comm_dup(comm)
        borrowed = MPI.Comm(owned.val)
        borrowed_transport = MPIExt.MPITileTransport(borrowed)
        source_ref = WeakRef(borrowed)
        borrowed = nothing
        rank == 0 && GC.gc()
        @test source_ref.value isa MPI.Comm
        @test MPIExt.MPITileTransport(owned) === borrowed_transport
        lock(MPIExt.TILE_TRANSPORTS_LOCK) do
            delete!(MPIExt.TILE_TRANSPORTS, owned.val)
        end
        MPI.free(owned)
        first_space = Dagger.TileSpace(1, _ -> 0, _ -> (1,), _ -> [1.0]; transport)
        second_space = Dagger.TileSpace(1, _ -> 0, _ -> (1,), _ -> [2.0]; transport)
        @test first_space.tr.comm != transport.comm
        @test second_space.tr.comm != first_space.tr.comm
        # A context visited by only one rank must not alter another context's
        # tags, as happens after subgroup work before returning to world work.
        rank == 0 && Dagger.tile_next_collective!(first_space.tr)
        @test Dagger.tile_bcast_value(second_space.tr, 0, rank == 0 ? 17 : nothing) == 17
        # The same pair/tag is live in both spaces. Delaying the first producer must
        # never allow the second payload to satisfy the first receive.
        gate = Base.Event()
        if rank == 0
            first_space.tiles[1].ready = Dagger.light_spawn(() -> (wait(gate); nothing))
        end
        Dagger.tile_spawn!(first_space, x -> nothing, Dagger.TileIn(1); at=nranks - 1)
        Dagger.tile_spawn!(second_space, x -> nothing, Dagger.TileIn(1); at=nranks - 1)
        Dagger.tile_sync!(second_space)
        notify(gate)
        Dagger.tile_sync!(first_space)
        if rank == nranks - 1
            @test Dagger.tile_data(first_space, 1) == [1.0]
            @test Dagger.tile_data(second_space, 1) == [2.0]
        end
        @test timedwait(() -> lock(MPIExt.TILE_LOCK) do
            isempty(MPIExt.TILE_PENDING) && MPIExt.TILE_PROGRESS[] === nothing
        end, 10) == :ok
    finally
        completed[] = true
        wait(watchdog)
    end
end
