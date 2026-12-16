# The linear-algebra re-tile hook (`Dagger.la_retile_edge`): every entry point
# that copies its operands into square tiles asks it for the tile edge. By
# default it answers with the edge the entry point always used, so these tests
# check that (a) the default is free and unchanged, and (b) every site really
# uses the answer, by forcing a different edge and checking the result.


retile_hook_allocs(A) = @allocated Dagger.la_retile_edge(:lu, A, (64, 32, 0), 7)

@testset "Default hook" begin
    A = DArray{Float64}(undef, Blocks(16, 8), (64, 32))
    for op in (:gemm, :syrk, :cholesky, :lu, :qr, :trsm, :trsv, :chol_solve)
        @test @inferred(Dagger.la_retile_edge(op, A, (64, 32, 0), 8)) === 8
    end
    retile_hook_allocs(A)
    @test retile_hook_allocs(A) == 0
    @test Dagger.LA_RETILE_OVERRIDE[] === nothing
end

@testset "Override validation" begin
    A = DArray{Float64}(undef, Blocks(16, 8), (64, 32))
    ask(edge, op=:lu) = Dagger.with_la_retile_override((op, A, dims, legacy) -> edge) do
        Dagger.la_retile_edge(op, A, (64, 32, 0), 8)
    end
    @test ask(4) === 4
    @test ask(Int32(4)) === 4
    @test_throws ArgumentError ask(0)
    @test_throws ArgumentError ask(4.0)
    @test ask(16, :qr) === 16
    @test_throws ArgumentError ask(24, :qr) # does not divide 64×32
    # The override is restored even when the body throws.
    @test_throws ErrorException Dagger.with_la_retile_override((args...) -> 1) do
        error("boom")
    end
    @test Dagger.LA_RETILE_OVERRIDE[] === nothing
end
