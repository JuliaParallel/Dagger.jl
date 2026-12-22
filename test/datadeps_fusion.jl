function datadeps_fusion_task_count(f)
    Dagger.enable_logging!(; all_task_deps=false, tasknames=false)
    try
        result = f()
        logs = Dagger.fetch_logs!()
        tasks = sum(values(logs)) do events
            count(e -> e.category == :compute && e.kind == :start, events[:core])
        end
        return result, tasks
    finally
        Dagger.disable_logging!()
    end
end

struct OpaqueDatadepsFusionScope <: Dagger.AbstractScope end

@testset "Datadeps map fusion" begin
    scope = Dagger.ExactScope(Dagger.ThreadProc(Dagger.myid(), 1))
    # Starting the eager scheduler can add an unrelated compute event.
    fetch(Dagger.spawn(identity, nothing))
    stages = (x -> Float64(x), abs)
    scalar = Dagger.DatadepsMapElement{Float32,typeof(stages)}(stages)
    @test (@inferred scalar(-2f0)) === 2f0

    # The first store rounds the Float64 result to Float32. The single
    # traversal must still make that rounded value available to the next stage.
    for (region, expected_tasks) in ((Dagger.spawn_datadeps, 2), (Dagger.spawn_datadeps_fused, 1))
        tile = Dagger.tochunk(fill(16777216f0, 4))
        shared = Dagger.Chunk(tile.chunktype, tile.domain, tile.handle, tile.processor,
                              tile.scope, tile.space)
        @test shared !== tile && shared == tile
        @test_throws ArgumentError Dagger.fusible_map!(identity, tile)
        result, tasks = datadeps_fusion_task_count() do
            Dagger.with_options(; scope) do
                region() do
                    @test Dagger.fusible_map!(x -> Float64(x) + 1, tile) === nothing
                    @test Dagger.fusible_map!(x -> x - 16777216f0, shared) === nothing
                    return :finished
                end
            end
        end
        @test result === :finished
        @test tasks == expected_tasks
        @test collect(tile) == zeros(Float32, 4)
    end

    tile = Dagger.tochunk(fill(-2.0, 4))
    result, tasks = datadeps_fusion_task_count() do
        Dagger.with_options(; scope) do
            Dagger.spawn_datadeps_fused(; launch_wait=true) do
                Dagger.fusible_map!(abs, tile)
                observed = Dagger.spawn(first, In(tile))
                Dagger.fusible_map!(abs2, tile)
                Dagger.fusible_map!(sqrt, tile)
                return observed
            end
        end
    end
    @test tasks == 3
    @test fetch(result) == 2.0
    @test fetch(Dagger.spawn(identity, result)) == 2.0
    @test collect(tile) == fill(2.0, 4)

    tile = Dagger.tochunk(fill(-2.0, 4))
    offset = Ref(3.0)[]
    _, tasks = datadeps_fusion_task_count() do
        Dagger.with_options(; scope) do
            Dagger.spawn_datadeps_fused(; hierarchical=false) do
                Dagger.fusible_map!(abs, tile)
                Dagger.fusible_map!(x -> x + offset, tile)
                Dagger.fusible_map!(abs2, tile)
            end
        end
    end
    @test tasks == 3
    @test collect(tile) == fill(25.0, 4)

    tile = Dagger.tochunk(fill(-2.0, 4))
    failed = Dagger.spawn(error, "external dependency failed")
    @test_throws Dagger.DTaskFailedException fetch(failed)
    @test_throws Dagger.DTaskFailedException Dagger.with_options(; scope) do
        Dagger.spawn_datadeps_fused() do
            Dagger.with_options(; syncdeps=Set([Dagger.ThunkSyncdep(failed)])) do
                Dagger.fusible_map!(abs, tile)
            end
            Dagger.fusible_map!(abs2, tile)
        end
    end
    @test collect(tile) == fill(-2.0, 4)

    tile = Dagger.tochunk(fill(-2.0, 4))
    _, tasks = datadeps_fusion_task_count() do
        Dagger.with_options(; scope) do
            Dagger.spawn_sequential() do
                Dagger.spawn_datadeps_fused() do
                    Dagger.fusible_map!(abs, tile)
                    Dagger.fusible_map!(abs2, tile)
                end
            end
        end
    end
    @test tasks == 2
    @test collect(tile) == fill(4.0, 4)

    tile = Dagger.tochunk(zeros(Int, 4))
    nstages = Dagger.DATADEPS_MAX_FUSED_MAPS + 1
    _, tasks = datadeps_fusion_task_count() do
        Dagger.with_options(; scope) do
            Dagger.spawn_datadeps_fused(; hierarchical=false) do
                for _ in 1:nstages
                    Dagger.fusible_map!(x -> x + 1, tile)
                end
            end
        end
    end
    @test tasks == 2
    @test collect(tile) == fill(nstages, 4)

    @testset "Equivalent and distinct scopes" begin
        first_scope = Dagger.ProcessorTypeScope(Dagger.ThreadProc, scope)
        equal_scope = Dagger.ProcessorTypeScope(Dagger.ThreadProc, scope)
        other_scope = Dagger.ProcessorTypeScope(Dagger.ThreadProc, Dagger.ProcessScope(Dagger.myid()))
        @test first_scope !== equal_scope
        @test Dagger.same_datadeps_fusion_scope(first_scope, equal_scope)
        @test !Dagger.same_datadeps_fusion_scope(first_scope, other_scope)

        # The same union can be constructed from different scope objects and
        # in a different order. A different admissible member is significant.
        first_union = Dagger.UnionScope(first_scope, Dagger.NodeScope())
        equal_union = Dagger.UnionScope(Dagger.NodeScope(), equal_scope)
        other_union = Dagger.UnionScope(Dagger.NodeScope(), other_scope)
        @test Dagger.same_datadeps_fusion_scope(first_union, equal_union)
        @test !Dagger.same_datadeps_fusion_scope(first_union, other_union)
        opaque = OpaqueDatadepsFusionScope()
        @test !Dagger.same_datadeps_fusion_scope(opaque, opaque)

        for (second_scope, expected_tasks) in ((equal_scope, 1), (other_scope, 2))
            tile = Dagger.tochunk(fill(-2.0, 4))
            _, tasks = datadeps_fusion_task_count() do
                Dagger.spawn_datadeps_fused() do
                    Dagger.with_options(; scope=first_scope) do
                        Dagger.fusible_map!(abs2, tile)
                    end
                    Dagger.with_options(; scope=second_scope) do
                        Dagger.fusible_map!(-, tile)
                    end
                end
            end
            @test tasks == expected_tasks
            @test collect(tile) == fill(-4.0, 4)
        end
    end
end

include("datadeps_fusion_queues.jl")
include("datadeps_fusion_backends.jl")
let pids = Dagger.procs()
    test_datadeps_fusion_backends([Dagger.ThreadProc(pid, 1) for pid in pids[1:min(2, end)]])
end
