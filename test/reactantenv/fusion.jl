function reactant_fusible_pipeline!(tile, stages)
    Dagger.spawn_datadeps_fused() do
        for stage in stages
            Dagger.fusible_map!(stage, tile)
        end
    end
end

@testset "Datadeps fusion with Reactant" begin
    stages = (-, abs2)
    first_input = [-1.0 2.0; -3.0 4.0]
    second_input = [5.0 -6.0; 7.0 -8.0]

    @testset "Inner mode compiles and reuses the fused task" begin
        Dagger.reactant_cache_clear!()
        for input in (first_input, second_input)
            tile = Dagger.tochunk(copy(input))
            Dagger.@reactant mode=:inner must_opt=true reactant_fusible_pipeline!(tile, stages)
            @test fetch(tile) == abs2.(input)
            # Distinct stages share one executable, and a fresh tile of the
            # same shape reuses it with the current tile's contents.
            @test Dagger.reactant_cache_size() == 1
        end

        tile = Dagger.tochunk(copy(second_input))
        Dagger.@reactant mode=:inner must_opt=true reactant_fusible_pipeline!(tile, reverse(stages))
        @test fetch(tile) == -abs2.(second_input)
        @test Dagger.reactant_cache_size() == 2
    end

    @testset "Full mode delegates to region tracing and fallback" begin
        Dagger.reactant_cache_clear!()
        tile = Dagger.tochunk(copy(first_input))
        Dagger.@reactant mode=:full must_opt=true reactant_fusible_pipeline!(tile, stages)
        @test fetch(tile) == abs2.(first_input)
        @test Dagger.reactant_cache_size() == 1

        # The sequential queue must receive its tasks, which forces the
        # ordinary Datadeps fallback even with full mode enabled.
        tile = Dagger.tochunk(copy(second_input))
        Dagger.spawn_sequential() do
            Dagger.@reactant mode=:full reactant_fusible_pipeline!(tile, reverse(stages))
        end
        @test fetch(tile) == -abs2.(second_input)
        @test Dagger.reactant_cache_size() == 1
    end

    Dagger.reactant_cache_clear!()
end
