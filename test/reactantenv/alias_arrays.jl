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
