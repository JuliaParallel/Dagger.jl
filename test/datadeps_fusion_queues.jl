@testset "Datadeps maps in nested bulk queues" begin
    function submit_maps(tile)
        Dagger.spawn_bulk() do
            Dagger.spawn_bulk() do
                Dagger.fusible_map!(abs2, tile)
                Dagger.fusible_map!(-, tile)
                return :submitted
            end
        end
    end

    input = [-1.0, 2.0, -3.0, 4.0]
    inspected_tile = Dagger.tochunk(copy(input))
    @test_throws ArgumentError submit_maps(inspected_tile)
    @test fetch(inspected_tile) == input

    ir = Dagger.datadeps_ir() do
        submit_maps(inspected_tile)
    end
    @test length(ir.tasks) == 2
    @test all(!istaskstarted(meta.pair.task) for meta in ir.tasks)
    @test fetch(inspected_tile) == input

    scope = Dagger.ExactScope(Dagger.ThreadProc(Dagger.myid(), 1))
    Dagger.with_options(; scope) do
        for region in (Dagger.spawn_datadeps, Dagger.spawn_datadeps_fused)
            tile = Dagger.tochunk(copy(input))
            @test region(() -> submit_maps(tile)) === :submitted
            @test fetch(tile) == -abs2.(input)
        end

        sequential_tile = Dagger.tochunk(copy(input))
        result = Dagger.spawn_sequential() do
            Dagger.spawn_datadeps_fused() do
                submit_maps(sequential_tile)
            end
        end
        @test result === :submitted
        @test fetch(sequential_tile) == -abs2.(input)
    end
end
