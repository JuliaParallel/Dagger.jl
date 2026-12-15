increment_both!(X, Y) = (X .+= 1; Y .+= 1; nothing)
increment_keyword!(X; other) = increment_both!(X, other)
increment_nested!(pair) = increment_both!(pair.left, pair.right)

@testset "Reactant cache preserves repeated-input identities" begin
    for call in (
        (A, B) -> Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn increment_both!(A, B))),
        (A, B) -> Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn increment_keyword!(A; other=B))),
        (A, B) -> Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn increment_nested!((left=A, right=B)))),
    ), shared_first in (true, false)
        Dagger.reactant_cache_clear!()
        for shared in (shared_first, !shared_first, shared_first)
            A = zeros(2)
            B = shared ? A : zeros(2)
            call(A, B)
            expected = fill(shared ? 2.0 : 1.0, 2)
            @test A == expected
            @test B == expected
        end
        # Fresh buffers with a previously seen identity pattern reuse the key.
        @test Dagger.reactant_cache_size() == 2
    end
end

overlap_two!(a, b) = (a .+= 1; b .*= 2; nothing)

@testset "Inner mode runs calls with overlapping arguments without Reactant" begin
    # Separate buffers cannot share writes, so two overlapping views (or an array
    # and a view of it) would each lose the other's writes
    A0 = reshape(collect(1.0:16.0), 4, 4)
    for (name, pick) in (("overlapping views", A -> (view(A, 1:3, :), view(A, 2:4, :))),
                         ("parent and view", A -> (A, view(A, 2:3, :))),
                         ("view and parent", A -> (view(A, 2:3, :), A)))
        @testset "$name" begin
            expected = copy(A0)
            overlap_two!(pick(expected)...)

            A = copy(A0)
            Dagger.reactant_cache_clear!()
            Logging.with_logger(Logging.NullLogger()) do
                Dagger.@reactant fetch(Dagger.@spawn overlap_two!(pick(A)...))
            end
            @test A == expected
            @test Dagger.reactant_cache_size() == 0

            # A task's failure is reported wrapped, as any other task failure is
            A = copy(A0)
            err = try
                Dagger.@reactant must_opt=true fetch(Dagger.@spawn overlap_two!(pick(A)...))
                nothing
            catch caught
                caught
            end
            @test Dagger.Sch.unwrap_nested_exception(err) isa Dagger.ReactantOptimizationError
            @test A == A0
        end
    end

    # Disjoint views, and a wrapper with its own parent (which share one
    # buffer), are still compiled
    for (name, pick) in (("disjoint views", A -> (view(A, 1:2, :), view(A, 3:4, :))),
                         ("transpose and parent", A -> (transpose(A), A)))
        @testset "$name" begin
            expected = copy(A0)
            overlap_two!(pick(expected)...)
            A = copy(A0)
            Dagger.reactant_cache_clear!()
            Dagger.@reactant must_opt=true fetch(Dagger.@spawn overlap_two!(pick(A)...))
            @test A == expected
            @test Dagger.reactant_cache_size() == 1
        end
    end
end
