# The linear-algebra re-tile hook (`Dagger.la_retile_edge`): every entry point
# that copies its operands into square tiles asks it for the tile edge. By
# default it answers with the edge the entry point always used, so these tests
# check that (a) the default is free and unchanged, and (b) every site really
# uses the answer, by forcing a different edge and checking the result.

# Arrays whose re-tiling buffers we can observe: a test-local `concat` gives them
# their own `DArray` type, so this `allocate_copy_buffer` method (which
# `maybe_copy_buffered` calls on the caller for each operand it re-tiles)
# records the target partitioning without affecting any other array.
@everywhere retile_test_cat(xs...; dims) = cat(xs...; dims)
const RETILE_TEST_BUFFERS = Blocks[]
function Dagger.allocate_copy_buffer(part::Blocks{N}, A::DArray{T,N,<:Blocks{N},typeof(retile_test_cat)}) where {T,N}
    push!(RETILE_TEST_BUFFERS, part)
    return Dagger.allocate_tiled(Dagger.darray_tiletype(A), T, part, size(A))
end
function retile_test_distribute(M::AbstractArray, part::Blocks)
    D = distribute(M, part)
    return DArray(eltype(D), D.domain, D.subdomains, D.chunks, D.partitioning, retile_test_cat)
end

# Run `f` with an override that records every question the hook is asked and
# answers `choose(op, dims, legacy)`. Returns `(result, asks, buffers)`.
function with_retile_record(f, choose)
    asks = Tuple{Symbol,NTuple{3,Int},Int}[]
    empty!(RETILE_TEST_BUFFERS)
    override = (op, A, dims, legacy) -> begin
        push!(asks, (op, dims, legacy))
        return choose(op, dims, legacy)
    end
    result = Dagger.with_la_retile_override(f, override)
    return result, asks, copy(RETILE_TEST_BUFFERS)
end
retile_test_legacy(op, dims, legacy) = legacy
retile_test_force(edge) = (op, dims, legacy) -> edge

function retile_test_spd(T, n)
    M = rand(T, n, n)
    M = M * M'
    M[diagind(M)] .+= n
    return M
end
retile_test_wellcond(T, n) = rand(T, n, n) + n * I
retile_test_square_chol(M) = cholesky!(retile_test_distribute(copy(M), Blocks(32, 32)))

retile_hook_allocs(A) = @allocated Dagger.la_retile_edge(:lu, A, (64, 32, 0), 7)

# Packages add `Int64(::Integer)` methods: SentinelArrays, which test/logging.jl
# loads through DataFrames, adds one. With more than `max_methods` (3) of them,
# Julia 1.12 and later infer `Int(::Integer)` as `Any`, which used to make the
# hook's own return type `Any`. Add one here, so that the inference check below
# does not depend on which test files ran first in this process, and delete it
# afterwards, so that later files see the method table they would have seen.
struct RetileTestInt <: Integer
    i::Int
end
Base.Int64(x::RetileTestInt) = x.i

@testset "Default hook" begin
    A = DArray{Float64}(undef, Blocks(16, 8), (64, 32))
    for op in (:gemm, :syrk, :cholesky, :lu, :qr, :trsm, :trsv, :chol_solve)
        @test @inferred(Dagger.la_retile_edge(op, A, (64, 32, 0), 8)) === 8
    end
    retile_hook_allocs(A)
    @test retile_hook_allocs(A) == 0
    @test Dagger.LA_RETILE_OVERRIDE[] === nothing
end
Base.delete_method(which(Int64, (RetileTestInt,)))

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

# The partitions every product site re-tiles to, as master computes them. The
# hook is asked only when one of them differs from the operand's own, and when
# it answers `legacy` (as by default) the partitions are kept as they are, even
# where they are not square.
@testset "Matmul partitions (golden)" begin
    golden = [
        # (transA, transB, A===B, size(A), part(A), size(B), part(B), part(C)) =>
        #     (asked?, partC, partA, partB)
        ('N', 'N', false, (64, 48), (16, 8), (48, 32), (8, 16), (16, 16)) =>
            (false, (16, 16), (16, 8), (8, 16)),
        ('N', 'N', false, (64, 48), (16, 8), (48, 32), (8, 16), (8, 8)) =>
            (true, (16, 16), (16, 8), (8, 16)),
        ('N', 'N', false, (64, 48), (16, 16), (48, 32), (8, 16), (16, 16)) =>
            (true, (16, 16), (16, 8), (8, 16)),
        ('N', 'N', false, (64, 48), (16, 8), (48, 32), (8, 32), (8, 8)) =>
            (true, (8, 8), (8, 8), (8, 8)),
        ('T', 'N', false, (48, 64), (8, 16), (48, 32), (8, 16), (16, 16)) =>
            (false, (16, 16), (8, 16), (8, 16)),
        ('N', 'T', false, (64, 48), (32, 16), (32, 48), (32, 16), (32, 32)) =>
            (false, (32, 32), (32, 16), (32, 16)),
        ('N', 'C', true, (64, 48), (32, 16), (64, 48), (32, 16), (16, 16)) =>
            (true, (16, 16), (16, 16), (32, 16)),
        ('C', 'N', true, (48, 64), (16, 16), (48, 64), (16, 16), (16, 16)) =>
            (false, (16, 16), (16, 16), (16, 16)),
    ]
    for ((tA, tB, same, szA, pA, szB, pB, pC), (asked, gC, gA, gB)) in golden
        A = DArray{Float64}(undef, Blocks(pA...), szA)
        B = same ? A : DArray{Float64}(undef, Blocks(pB...), szB)
        m = tA == 'N' ? szA[1] : szA[2]
        n = tB == 'N' ? szB[2] : szB[1]
        C = DArray{Float64}(undef, Blocks(pC...), (m, n))
        expected = (Blocks(gC...), Blocks(gA...), Blocks(gB...))
        @test Dagger._repartition_matmatmul(C, A, B, tA, tB) == expected
        parts, asks, _ = with_retile_record(retile_test_legacy) do
            Dagger._repartition_matmatmul(C, A, B, tA, tB)
        end
        @test parts == expected
        @test !isempty(asks) == asked
        if asked
            k = tA == 'N' ? szA[2] : szA[1]
            op = same && tA != tB ? :syrk : :gemm
            @test asks == [(op, (m, n, k), minimum((pA..., pB...)))]
        end
        # Any other answer re-tiles every operand to that square edge.
        if asked
            parts, _, _ = with_retile_record(retile_test_force(4)) do
                Dagger._repartition_matmatmul(C, A, B, tA, tB)
            end
            @test parts == (Blocks(4, 4), Blocks(4, 4), Blocks(4, 4))
        end
    end
end

@testset "Routing: $T" for T in (Float64, ComplexF64)
    @testset "gemm" begin
        for (m, k, n, pA, pB, pC, legacy, edge) in [
                (256, 192, 128, (64, 32), (32, 64), (32, 32), 32, 16),
                (1009, 1013, 1011, (253, 128), (128, 128), (253, 253), 128, 101),
            ]
            A, B = rand(T, m, k), rand(T, k, n)
            DA = retile_test_distribute(A, Blocks(pA...))
            DB = retile_test_distribute(B, Blocks(pB...))
            DC = retile_test_distribute(zeros(T, m, n), Blocks(pC...))
            _, asks, bufs = with_retile_record(retile_test_force(edge)) do
                mul!(DC, DA, DB)
            end
            @test asks == [(:gemm, (m, n, k), legacy)]
            @test count(==(Blocks(edge, edge)), bufs) == 3
            @test DC.partitioning == Blocks(pC...)
            @test collect(DC) ≈ A * B
        end
    end
    @testset "syrk" begin
        # N.B. `A' * A`: Dagger's syrk rejects `A * A'` for a non-square `A`
        # with or without re-tiling (its block-count check assumes `A' * A`).
        A = rand(T, 192, 128)
        DA = retile_test_distribute(A, Blocks(64, 32))
        DC = retile_test_distribute(zeros(T, 128, 128), Blocks(64, 64))
        _, asks, bufs = with_retile_record(retile_test_force(16)) do
            mul!(DC, DA', DA)
        end
        @test asks == [(:syrk, (128, 128, 192), 32)]
        @test count(==(Blocks(16, 16)), bufs) == 2
        @test collect(DC) ≈ A' * A
    end
    @testset "cholesky $uplo, $n, $part" for uplo in (:U, :L),
            (n, part, legacy, edge) in [(256, (64, 32), 32, 16), (1009, (253, 128), 128, 101)]
        M = retile_test_spd(T, n)
        DA = retile_test_distribute(M, Blocks(part...))
        F, asks, bufs = with_retile_record(retile_test_force(edge)) do
            uplo == :U ? cholesky!(DA) : cholesky!(Hermitian(DA, :L))
        end
        @test asks == [(:cholesky, (n, n, 0), legacy)]
        @test Blocks(edge, edge) in bufs
        @test DA.partitioning == Blocks(part...)
        Fd = uplo == :U ? cholesky(M) : cholesky(Hermitian(M, :L))
        X = uplo == :U ? collect(F.U) : collect(F.L)
        @test (uplo == :U ? X' * X : X * X') ≈ M
        @test X ≈ (uplo == :U ? Fd.U : Fd.L)

        # Solving with the (still non-square-tiled) factor re-tiles it again.
        b = rand(T, n)
        Db = distribute(b, Blocks(part[1]))
        x, asks, bufs = with_retile_record(retile_test_force(edge)) do
            ldiv!(F, Db)
        end
        @test asks == [(:chol_solve, (n, 1, 0), legacy)]
        @test count(==(Blocks(edge, edge)), bufs) == 2
        @test norm(M * collect(x) - b) / norm(b) < 1e-8
    end
    @testset "lu $pivot, $sz, $part" for pivot in (RowMaximum(), NoPivot()),
            (sz, part, legacy, edge) in [((256, 256), (64, 32), 32, 16),
                                         ((1009, 1013), (253, 128), 128, 101),
                                         ((1013, 1009), (253, 128), 128, 101)]
        M = retile_test_wellcond(T, maximum(sz))[1:sz[1], 1:sz[2]]
        DA = retile_test_distribute(M, Blocks(part...))
        F, asks, bufs = with_retile_record(retile_test_force(edge)) do
            lu!(DA, pivot)
        end
        @test asks == [(:lu, (sz..., 0), legacy)]
        @test Blocks(edge, edge) in bufs
        @test DA.partitioning == Blocks(part...)
        # Pivoted LU may break ties differently from LAPACK: compare residuals.
        L, U, p = collect(F.L), collect(F.U), F.p
        @test norm(M[p, :] - L * U) / norm(M) < 1e-10
        if sz[1] == sz[2]
            b = rand(T, sz[1])
            @test norm(M * (F \ b) - b) / norm(b) < 1e-8
        end
    end
    @testset "qr $sz, $part" for (sz, part, legacy, edge) in [((256, 128), (64, 32), 32, 16),
                                                            ((300, 200), (70, 40), 25, 20)]
        M = rand(T, sz...)
        DA = retile_test_distribute(M, Blocks(part...))
        F, asks, bufs = with_retile_record(retile_test_force(edge)) do
            qr!(DA)
        end
        @test asks == [(:qr, (sz..., 0), legacy)]
        @test Blocks(edge, edge) in bufs
        Q = collect(DMatrix(F.Q))
        R = triu(collect(F.factors))[1:sz[2], :]
        @test norm(M - Q[:, 1:sz[2]] * R) / norm(M) < 1e-10
    end
    @testset "triangular ldiv!" begin
        n = 256
        M = retile_test_wellcond(T, n)
        for W in (UpperTriangular, LowerTriangular, UnitUpperTriangular, UnitLowerTriangular)
            DA = retile_test_distribute(M, Blocks(64, 32))
            b = rand(T, n)
            Db = distribute(b, Blocks(32))
            _, asks, bufs = with_retile_record(retile_test_force(16)) do
                ldiv!(W(DA), Db)
            end
            @test asks == [(:trsv, (n, 1, 0), 32)]
            @test bufs == [Blocks(16, 16)]
            @test collect(Db) ≈ W(M) \ b

            B = rand(T, n, 8)
            DB = distribute(B, Blocks(32, 8))
            _, asks, bufs = with_retile_record(retile_test_force(16)) do
                ldiv!(W(DA), DB)
            end
            @test asks == [(:trsm, (n, 8, 0), 32)]
            @test bufs == [Blocks(16, 16)]
            @test collect(DB) ≈ W(M) \ B
        end
    end
end

# Where nothing would be re-tiled, the hook is not asked, so it cannot introduce
# a copy.
@testset "Square tiles: no ask, no copy" begin
    T = Float64
    n = 128
    M = retile_test_spd(T, n)
    never(op, dims, legacy) = error("la_retile_edge asked for :$op")
    DA = retile_test_distribute(M, Blocks(32, 32))
    DB = retile_test_distribute(rand(T, n, n), Blocks(32, 32))
    DC = retile_test_distribute(zeros(T, n, n), Blocks(32, 32))
    _, asks, bufs = with_retile_record(never) do
        mul!(DC, DA, DB)
        mul!(DC, DA, DA')
        F = retile_test_square_chol(M)
        ldiv!(F, distribute(rand(T, n), Blocks(32)))
        lu!(retile_test_distribute(copy(M), Blocks(32, 32)), RowMaximum())
        lu!(retile_test_distribute(copy(M), Blocks(32, 32)), NoPivot())
        qr!(retile_test_distribute(copy(M), Blocks(32, 32)))
        ldiv!(UpperTriangular(DA), distribute(rand(T, n), Blocks(32)))
        ldiv!(UpperTriangular(DA), distribute(rand(T, n, n), Blocks(32, 32)))
    end
    @test isempty(asks)
    @test isempty(bufs)

    # A right-hand side that needs re-tiling does not make the hook choose an
    # edge for the (already square-tiled) matrix: the matrix keeps its tiles.
    # (`maybe_copy_buffered` still copies it alongside, as on master.)
    _, asks, bufs = with_retile_record(never) do
        ldiv!(UpperTriangular(DA), distribute(rand(T, n), Blocks(64)))
        ldiv!(UpperTriangular(DA), distribute(rand(T, n, 4), Blocks(32, 4)))
        ldiv!(retile_test_square_chol(M), distribute(rand(T, n), Blocks(64)))
    end
    @test isempty(asks)
    @test all(==(Blocks(32, 32)), bufs)
end
