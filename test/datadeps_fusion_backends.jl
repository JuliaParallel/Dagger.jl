# Shared by the Distributed and MPI CPU and GPU suites. Each tile gets a
# distinct value range so cross-owner copies cannot accidentally swap tiles.
function test_datadeps_fusion_backends(owners; gpu=false, rebuild_scope=nothing)
    @testset "Fused Datadeps tile placement and writeback" begin
        scope = Dagger.UnionScope(map(Dagger.ExactScope, owners))
        Dagger.with_options(; scope) do
            part = Dagger.Blocks(4, 4)
            ntiles = length(owners)
            data = reshape(Float32.(1:16ntiles), 4, 4ntiles)
            placement = reshape(owners, 1, ntiles)
            A = Dagger.distribute(data, part, placement)
            tiles = vec(map(t -> fetch(t; raw=true), A.chunks))
            @test Dagger.processor.(tiles) == owners
            tile_type = gpu ? Dagger.GPUArraysCore.AbstractGPUArray : Array
            @test all(t -> Dagger.chunktype(t) <: tile_type, tiles)

            # Rotate the owners so multi-owner runs force both a copy to the
            # execution space and a writeback to the tile's original space.
            destinations = circshift(owners, 1)
            readers = Dagger.DTask[]
            matches_tile = function (tile, i, gpu)
                valid_type = gpu ? tile isa Dagger.GPUArraysCore.AbstractGPUArray : tile isa Array
                valid_type && size(tile) == (4, 4) || return false
                host = Array(tile)
                return all(j -> host[j] == -abs2(Float32(16(i - 1) + j)), eachindex(host))
            end
            queue = Dagger.spawn_datadeps_fused() do
                for (i, (tile, proc)) in enumerate(zip(tiles, destinations))
                    destination = Dagger.ExactScope(proc)
                    first_scope = rebuild_scope === nothing ? destination :
                                  Dagger.ProcessorTypeScope(typeof(proc), destination)
                    second_scope = rebuild_scope === true ?
                                   Dagger.ProcessorTypeScope(typeof(proc), destination) : first_scope
                    if rebuild_scope !== nothing
                        @test (first_scope === second_scope) == !rebuild_scope
                    end
                    Dagger.with_options(; scope=first_scope) do
                        Dagger.fusible_map!(abs2, tile)
                    end
                    Dagger.with_options(; scope=second_scope) do
                        Dagger.fusible_map!(-, tile)
                    end
                    push!(readers, Dagger.@spawn scope=destination matches_tile(Dagger.In(tile), i, gpu))
                end
                Dagger.get_options(:task_queue)
            end
            @test length(queue.seen_tasks) == 2ntiles # one fused map and one reader per tile
            writers = @view queue.seen_tasks[1:2:end]
            for (writer, reader, proc) in zip(writers, readers, destinations)
                @test Dagger.value(first(writer.spec.fargs)) isa Dagger.DatadepsMapChain
                @test Dagger.processor(fetch(writer.task; raw=true)) == proc
                @test Dagger.processor(fetch(reader; raw=true)) == proc
                @test fetch(reader)
            end

            # Check writeback on each original owner and fetch a scalar result.
            for (i, (tile, proc)) in enumerate(zip(tiles, owners))
                reader = Dagger.@spawn scope=Dagger.ExactScope(proc) matches_tile(tile, i, gpu)
                @test Dagger.processor(fetch(reader; raw=true)) == proc
                @test fetch(reader)
            end
        end
    end
end
