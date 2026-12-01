full_alias_increment!(X) = (X .+= 1; nothing)
function full_alias_region(left, right)
    Dagger.spawn_datadeps() do
        Dagger.@spawn full_alias_increment!(InOut(left))
        Dagger.@spawn full_alias_increment!(InOut(right))
    end
end

@testset "Full mode preserves aliases between region inputs" begin
    cases = (
        A -> (view(A, 1:3), view(A, 2:4)),
        A -> (A, view(A, 2:3)),
        A -> (reshape(A, 2, 2), view(A, 2:3)),
    )
    for make_inputs in cases
        A = zeros(4)
        Dagger.@reactant mode=:full full_alias_region(make_inputs(A)...)
        @test A == [1.0, 2.0, 2.0, 1.0]
        B = zeros(4)
        @test_throws Dagger.ReactantOptimizationError begin
            Dagger.@reactant mode=:full must_opt=true full_alias_region(make_inputs(B)...)
        end
        @test B == zeros(4)
    end

    # Repeated identity is represented by one input, including equal recreated
    # views; it remains eligible for compilation.
    A = zeros(4)
    Dagger.@reactant mode=:full must_opt=true full_alias_region(view(A, 1:3), view(A, 1:3))
    @test A == [2.0, 2.0, 2.0, 0.0]

    # The bounds of these strided views overlap, but their actual cells do not.
    # Keep the normal Datadeps alias oracle's precision rather than rejecting
    # every pair of views which has the same parent.
    B = zeros(4, 4)
    Dagger.@reactant mode=:full must_opt=true full_alias_region(view(B, 1:2, 1:2), view(B, 3:4, 1:2))
    @test B[:, 1:2] == ones(4, 2)
    @test B[:, 3:4] == zeros(4, 2)
end
