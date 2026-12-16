# Fast, focused sparse matrix-multiply tests.
#
# This is intentionally a *small* subset of the full GEMM suite in `matmul.jl`,
# meant for quick iteration while developing sparse-array support (the full
# suite takes ~1hr). Run with:
#
#     julia test/runtests.jl --test array/linalg/matmul_sparse
#
# Keep this fast: only a couple of sizes/partitionings, just enough to exercise
# the out-of-place and in-place paths (incl. transposes) for both real and
# complex element types.

const SPARSE_DENSITY = 0.3

function test_sparse_gemm!(T, sz, partA, partB)
    rows, cols = sz
    @assert rows == cols "sparse quick-test uses square matrices so transposes line up"
    partC = Blocks(partA.blocksize[1], partB.blocksize[2])

    SA = sprand(T, sz..., SPARSE_DENSITY)
    SB = sprand(T, sz..., SPARSE_DENSITY)

    DSA = distribute(SA, partA)
    DSB = distribute(SB, partB)

    ## Out-of-place
    @test collect(DSA * DSB)   ≈ SA * SB     # N / N
    @test collect(DSA * DSB')  ≈ SA * SB'    # N / T
    @test collect(DSA' * DSB)  ≈ SA' * SB    # T / N
    @test collect(DSA' * DSB') ≈ SA' * SB'   # T / T

    ## Symmetric rank-k (syrk path: A === B with one operand transposed)
    @test collect(DSA' * DSA) ≈ Array(SA)' * Array(SA)
    @test collect(DSA * DSA') ≈ Array(SA) * Array(SA)'

    ## In-place
    SC = SA * SB
    DSC = distribute(sparse(zeros(T, sz...)), partC)
    mul!(DSC, DSA, DSB)
    @test collect(DSC) ≈ SC
end

const SPARSE_QUICK_CASES = [
    ((8, 8), Blocks(4, 4), Blocks(4, 4)),
    ((8, 8), Blocks(2, 4), Blocks(4, 2)),
    ((8, 8), Blocks(4, 2), Blocks(2, 4)),
]

@testset "Sparse GEMM (quick)" begin
    @testset "size=$sz part=$(partA.blocksize)/$(partB.blocksize)" for (sz, partA, partB) in SPARSE_QUICK_CASES
        @testset "T=$T" for T in (Float64, ComplexF64)
            test_sparse_gemm!(T, sz, partA, partB)
        end
    end
end

# Sparse matrix-vector multiply (SpMV): sparse matrix tiles, dense vectors. This
# is the core kernel for distributed iterative (Krylov) solvers.
function test_sparse_spmv!(T, n, part)
    bs = part.blocksize[1]
    SA = sprand(T, n, n, SPARSE_DENSITY)
    x = rand(T, n)

    DSA = distribute(SA, part)
    Dx = distribute(x, Blocks(bs))

    ## Out-of-place (N / T / C)
    @test collect(DSA * Dx)            ≈ SA * x
    @test collect(transpose(DSA) * Dx) ≈ transpose(SA) * x
    @test collect(DSA' * Dx)           ≈ SA' * x

    ## In-place 5-arg mul!: y = alpha*A*x + beta*y
    y = rand(T, n)
    Dy = distribute(copy(y), Blocks(bs))
    alpha, beta = T(2), T(3)
    mul!(Dy, DSA, Dx, alpha, beta)
    @test collect(Dy) ≈ alpha * (SA * x) + beta * y
end

const SPARSE_SPMV_CASES = [
    (8, Blocks(4, 4)),
    (8, Blocks(2, 2)),
]

@testset "Sparse SpMV (quick)" begin
    @testset "n=$n part=$(part.blocksize)" for (n, part) in SPARSE_SPMV_CASES
        @testset "T=$T" for T in (Float64, ComplexF64)
            test_sparse_spmv!(T, n, part)
        end
    end
end

# Any *partial* or *reinterpreted* access to a sparse container (views,
# transposes, adjoints, reshapes, and combinations thereof) must alias the
# *entire* container, so that Datadeps never tracks stale sub-spans of storage
# that may have been reallocated on write. This is enforced by `aliasing_root`,
# which resolves any such wrapper back to the container itself (via `Base.parent`)
# -- exposed to Datadeps through the fused `aliasing_unwrapped` -- plus a trapping
# `Base.pointer` that fires if a wrapper ever slips through to the strided path.
@testset "Sparse whole-container aliasing" begin
    M = Dagger.DSparseMatrix{Float64}(sprand(Float64, 6, 6, 0.4))

    @test Dagger.aliases_as_whole(M)
    @test !Dagger.aliases_as_whole(rand(Float64, 6, 6))
    # The container's aliasing is a bare `ObjectAliasing`, which also reports
    # whole-object (drives the Datadeps whole-object copy short-circuit).
    @test Dagger.aliasing(M) isa Dagger.ObjectAliasing
    @test Dagger.aliases_as_whole(Dagger.aliasing(M))
    @test !Dagger.aliases_as_whole(Dagger.aliasing(rand(Float64, 6, 6)))

    # `aliasing_root` peels any array wrapper back to the sparse container.
    @test Dagger.aliasing_root(M) === M
    @test Dagger.aliasing_root(view(M, 1:3, :)) === M
    @test Dagger.aliasing_root(view(M, 4:6, 2:4)) === M
    @test Dagger.aliasing_root(transpose(M)) === M
    @test Dagger.aliasing_root(M') === M
    @test Dagger.aliasing_root(reshape(M, 36)) === M
    @test Dagger.aliasing_root(view(transpose(M), 1:2, :)) === M

    # After unwrapping, all wrappers alias the same whole container.
    a_full = Dagger.aliasing(M)
    @test Dagger.will_alias(a_full, Dagger.aliasing_unwrapped(view(M, 1:3, :)))
    @test Dagger.will_alias(Dagger.aliasing_unwrapped(view(M, 1:3, :)),
                            Dagger.aliasing_unwrapped(view(M, 4:6, :)))

    # Distinct containers must not alias.
    M2 = Dagger.DSparseMatrix{Float64}(sprand(Float64, 6, 6, 0.4))
    @test !Dagger.will_alias(a_full, Dagger.aliasing(M2))

    # Dense arrays are untouched: not whole-object, views stay strided, and
    # `aliasing_root` returns them unchanged.
    A = rand(Float64, 6, 6)
    Av = view(A, 1:3, :)
    @test Dagger.aliasing_root(Av) === Av
    @test Dagger.aliasing_unwrapped(Av) isa Dagger.StridedAliasing

    # The `pointer` trap fires if a sparse container is treated as raw memory.
    @test_throws ArgumentError pointer(M)
end

# Re-tiling a sparse operator (`repartition`, or any `mul!` whose operands are
# tiled differently) copies sub-ranges between sparse tiles. That copy must stay
# O(nnz): an element-wise copy visits every entry of the region, zero or not,
# through scalar `getindex`/`setindex!` -- it made a 10^4 SpMV take seconds.
@testset "Sparse re-tiling copy" begin
    Random.seed!(1234)
    src = Dagger.DSparseMatrix{Float64}(sprand(Float64, 40, 30, 0.2))

    # Partial destination region: entries outside it are kept, entries inside
    # it (including existing nonzeros where the source is zero) are replaced.
    orig = sprand(Float64, 20, 25, 0.5)
    dst = Dagger.DSparseMatrix{Float64}(copy(orig))
    Dagger.copyto_view!(dst, CartesianIndices((3:12, 5:20)), src, CartesianIndices((11:20, 1:16)))
    expected = Matrix(orig)
    expected[3:12, 5:20] = Matrix(src.mat)[11:20, 1:16]
    @test dst.mat isa SparseMatrixCSC{Float64,Int}
    @test Matrix(dst.mat) == expected

    # Whole destination tile, with a different element type.
    dst = Dagger.DSparseMatrix{ComplexF64}(sprand(ComplexF64, 20, 16, 0.5))
    Dagger.copyto_view!(dst, CartesianIndices((1:20, 1:16)), src, CartesianIndices((11:30, 1:16)))
    @test dst.mat isa SparseMatrixCSC{ComplexF64,Int}
    @test dst.mat == src.mat[11:30, 1:16]

    # The element-wise path boxes one value per entry of the region (the
    # wrapper's `mat` is untyped), so a 2000x500 region would allocate ~10^6
    # times; the CSC slice allocates a handful of vectors.
    big = Dagger.DSparseMatrix{Float64}(sprand(Float64, 2000, 1000, 1e-3))
    function retile_allocs(big)
        part = Dagger.DSparseMatrix{Float64}(SparseArrays.spzeros(Float64, 2000, 500))
        whole = CartesianIndices((1:2000, 1:500))
        Dagger.copyto_view!(part, whole, big, CartesianIndices((1:2000, 501:1000)))
        half = Dagger.DSparseMatrix{Float64}(SparseArrays.spzeros(Float64, 2000, 1000))
        return @allocations(Dagger.copyto_view!(part, whole, big, CartesianIndices((1:2000, 501:1000)))),
               @allocations(Dagger.copyto_view!(half, CartesianIndices((1:2000, 1:500)), big, whole))
    end
    retile_allocs(big)
    whole_allocs, partial_allocs = retile_allocs(big)
    @test whole_allocs < 100
    @test partial_allocs < 100
    @test collect(Dagger.repartition(distribute(big.mat, Blocks(2000, 500)), Blocks(500, 1000))) == big.mat

    # End to end: the study's SpMV layout re-tiles only the output vector.
    S = sprand(Float64, 2000, 2000, 1e-3) + LinearAlgebra.I
    x = rand(2000)
    DS = distribute(S, Blocks(2000, 500))
    Dx = distribute(x, Blocks(500))
    @test collect(DS * Dx) ≈ S * x
end

# Mixed sparse/dense tile products must reach SparseArrays' CSC kernels. The
# generic `matmatmul!` would call `LinearAlgebra.generic_matmatmul!`, which
# SparseArrays does not specialize: a dense triple loop of scalar `getindex`
# calls on the sparse tile (each boxed through the wrapper's untyped `mat`).
@testset "Sparse x dense tile kernels" begin
    Random.seed!(1234)
    ap(X, t) = t == 'N' ? X : t == 'T' ? transpose(X) : adjoint(X)
    S = sprand(ComplexF64, 12, 12, 0.3)
    D = rand(ComplexF64, 12, 12)
    W = Dagger.DSparseMatrix{ComplexF64}(copy(S))
    alpha, beta = ComplexF64(2, 1), ComplexF64(3, -1)
    @testset "$tA$tB" for tA in ('N', 'T', 'C'), tB in ('N', 'T', 'C')
        C0 = rand(ComplexF64, 12, 12)
        C = copy(C0)
        Dagger.matmatmul!(C, tA, tB, W, D, alpha, beta)
        @test C ≈ alpha * (ap(Matrix(S), tA) * ap(D, tB)) + beta * C0
        C = copy(C0)
        Dagger.matmatmul!(C, tA, tB, D, W, alpha, beta)
        @test C ≈ alpha * (ap(D, tA) * ap(Matrix(S), tB)) + beta * C0
    end

    # A scalar path would allocate once per inner-product term (~10^6 here).
    big = Dagger.DSparseMatrix{Float64}(sprand(Float64, 1000, 200, 1e-2))
    B = rand(200, 50)
    C = zeros(1000, 50)
    tile_allocs(C, big, B) = @allocations Dagger.matmatmul!(C, 'N', 'N', big, B, 1.0, 0.0)
    tile_allocs(C, big, B)
    @test tile_allocs(C, big, B) < 50
    @test C ≈ big.mat * B

    # End to end, with operands already tiled compatibly.
    S = sprand(Float64, 256, 256, 1e-2)
    D = rand(256, 64)
    DS = distribute(S, Blocks(64, 64))
    DD = distribute(D, Blocks(64, 64))
    @test collect(DS * DD) ≈ S * D
    @test collect(distribute(Matrix(D'), Blocks(64, 64)) * DS) ≈ D' * S
end

# Dense x sparse is dense, as in LinearAlgebra, in every transpose combination:
# `*` would otherwise take sparse tiles from `similar` of the sparse second
# operand, holding dense storage that a further product can only multiply
# through the generic scalar loop. Sparse x sparse stays sparse.
@testset "Mixed product output is dense" begin
    Random.seed!(1234)
    S = sprand(Float64, 16, 16, 0.3)
    D = rand(16, 16)
    DS = distribute(S, Blocks(8, 8))
    DD = distribute(D, Blocks(8, 8))
    is_sparse_tiled(X) = Dagger.darray_tiletype(X) <: Dagger.DSparseArray
    for (dX, X) in ((DD * DS, D * S), (DD' * DS, D' * S),
                    (transpose(DD) * DS', transpose(D) * S'), (DS * DD, S * D))
        @test !is_sparse_tiled(dX)
        @test collect(dX) ≈ X
        @test collect(dX * DD) ≈ X * D
    end
    @test is_sparse_tiled(DS * DS)
    @test is_sparse_tiled(DS' * DS)
    @test collect(DS' * DS) ≈ S' * S

    # `mul!` into a sparse-tiled output keeps the dense product as tile
    # storage; later products must multiply it as dense, in either position.
    DSC = similar(DS)
    mul!(DSC, DD, DS)
    @test collect(DSC) ≈ D * S
    @test collect(DSC * DD) ≈ D * S * D
    @test collect(DD' * DSC) ≈ D' * D * S
    @test collect(DSC * DSC) ≈ (D * S) * (D * S)
    tile = fetch(DSC.chunks[1])
    @test tile.mat isa Matrix
    tile_allocs(C, A, B) = @allocations Dagger.matmatmul!(C, 'N', 'N', A, B, 1.0, 0.0)
    C = zeros(8, 8); B = rand(8, 8)
    tile_allocs(C, tile, B)
    @test tile_allocs(C, tile, B) < 10
    @test C ≈ tile.mat * B
end

# A product whose output is sparse-tiled is formed out of place on the generic
# tile path, which must apply the operands' transposes itself. `mul!` into a
# sparse `C` used to silently ignore the transpose and return `D * S`-shaped
# garbage of the right size. (So did `D' * S` and `D * S'`, back when `*` gave
# them sparse-tiled outputs; they are now dense, as in LinearAlgebra, and are
# kept here as transposed mixed products.)
@testset "Transposed products into a sparse output" begin
    Random.seed!(1234)
    @testset "T=$T" for T in (Float64, ComplexF64)
        S = sprand(T, 16, 16, 0.3)
        D = rand(T, 16, 16)
        DS = distribute(S, Blocks(8, 8))
        DD = distribute(D, Blocks(8, 8))
        @test collect(DD' * DS) ≈ D' * S
        @test collect(transpose(DD) * DS) ≈ transpose(D) * S
        @test collect(DD * DS') ≈ D * S'
        @test collect(DD * transpose(DS)) ≈ D * transpose(S)
        for (opS, ref) in ((DS', S' * D), (transpose(DS), transpose(S) * D))
            DSC = distribute(spzeros(T, 16, 16), Blocks(8, 8))
            mul!(DSC, opS, DD)
            @test collect(DSC) ≈ ref
        end
        # Accumulation (beta != 0) into existing sparse values.
        C0 = sprand(T, 16, 16, 0.3)
        DSC = distribute(C0, Blocks(8, 8))
        mul!(DSC, DS', DD, T(2), T(3))
        @test collect(DSC) ≈ 2 * (S' * D) + 3 * C0
    end
end
