# Shared `cat`/`hcat`/`vcat` DArray test bodies.
#
# `cat` either reuses its inputs' tiles or copies them into a new array, and
# the copy path moves tiles between processes, ranks and devices. Each
# acceleration x backend combination has its own entry point, so one
# definition here covers all of them (lesson 16):
#
#   Distributed x CPU  -> test/array/core.jl
#   Distributed x GPU  -> test/gpu.jl
#   MPI x CPU          -> test/mpi/cpu.jl
#   MPI x GPU          -> test/mpi/gpu_suite.jl
#
# `scope` selects the compute backend (`nothing` for the ambient one), `T` the
# floating-point element type, and `sparse` whether to include a sparse input.
#
# N.B. Every array is built from a seeded RNG. Under MPI these bodies run SPMD
# on every rank, so each rank must generate bit-identical inputs.

using SparseArrays

function _cat_defs_with_scope(f, scope)
    scope === nothing && return f()
    return Dagger.with_options(f; scope)
end

# The result of `cat` is tiled like its first input. Gluing the inputs' tile
# grids together instead left short tiles in the interior, under a `Blocks`
# label that lookups trust, so slicing, `copyto!` and `*` silently read the
# wrong tiles. `check_cat` exercises each of those against Base.
function check_cat(f, args...)
    R = f(map(collect, args)...)
    DR = f(args...)
    T = eltype(R)
    @test collect(DR) == R
    @test eltype(DR) == T
    # In each dimension, the tile size of the first input that has it.
    bs = ntuple(ndims(R)) do i
        for x in args
            ndims(x) >= i && return x.partitioning.blocksize[i]
        end
        return 1
    end
    @test DR.partitioning == Blocks(bs)
    @test size(DR.chunks) == map(cld, size(R), bs)
    @test collect(DR[2:end-1, 2:end]) == R[2:end-1, 2:end]
    D2 = zeros(Blocks(map(n->cld(n, 3), size(R))...), T, size(R)...)
    copyto!(D2, DR)
    @test collect(D2) == R
    v = rand(T, size(R, 2), 3)
    @test collect(DR * distribute(v, Blocks(7, 3))) ≈ R * v
    return DR
end

function test_cat(; scope=nothing, T=Float64, sparse=true)
    Random.seed!(889)
    A, B, C = rand(T, 100, 50), rand(T, 100, 30), rand(T, 100, 7)
    u, w, u2 = rand(T, 60), rand(T, 60), rand(T, 33)
    M = rand(T, 60, 3)
    I1 = rand(1:9, 100, 50)
    S1, S2 = sprand(T, 100, 50, 0.1), sprand(T, 100, 30, 0.1)

    _cat_defs_with_scope(scope) do
        # Tiles that line up are reused without a copy.
        DA, DB = distribute(A, Blocks(25, 25)), distribute(B, Blocks(25, 25))
        DR = check_cat(hcat, DA, DB)
        @test DR.chunks[1] === DA.chunks[1]
        @test DR.chunks[1, end] === DB.chunks[1, end]

        # A short interior tile along the joined dimension (50 is not a
        # multiple of 20).
        check_cat(hcat, distribute(A, Blocks(25, 20)), distribute(B, Blocks(25, 20)))
        # Tilings that differ along the joined dimension, the other one, or both.
        check_cat(hcat, distribute(A, Blocks(25, 25)), distribute(B, Blocks(25, 10)))
        check_cat(hcat, distribute(A, Blocks(25, 25)), distribute(B, Blocks(50, 10)))
        check_cat(vcat, distribute(A[1:60, 1:40], Blocks(20, 15)), distribute(A[61:90, 1:40], Blocks(10, 20)))
        # Default partitionings of differently shaped arrays.
        check_cat(hcat, distribute(A), distribute(B))
        check_cat(vcat, distribute(A[1:60, 1:40]), distribute(A[61:90, 1:40]))
        # More than two arguments.
        check_cat(hcat, distribute(A, Blocks(25, 25)), distribute(B, Blocks(50, 10)), distribute(C, Blocks(33, 3)))

        # Aligned tilings but different element types: the tiles must be
        # converted, not reused as tiles of the wrong type.
        DI = distribute(I1, Blocks(25, 25))
        DR = check_cat(hcat, DI, distribute(B, Blocks(25, 25)))
        @test DR.chunks[1] !== DI.chunks[1]
        @test eltype(Dagger.darray_tiletype(DR)) == T

        # A sparse first input gives sparse tiles.
        if sparse
            DS = check_cat(hcat, distribute(S1, Blocks(25, 25)), distribute(S2, Blocks(50, 10)))
            @test Dagger.darray_tiletype(DS) <: Dagger.DSparseArray
        end

        # Vectors concatenate as one-column matrices. A vector first takes the
        # column tile size from the first input that has columns.
        check_cat(hcat, distribute(u, Blocks(20)), distribute(w, Blocks(7)))
        check_cat(hcat, distribute(u, Blocks(20)), distribute(M, Blocks(7, 2)), distribute(w, Blocks(9)))
        DR = check_cat(hcat, distribute(A[:, 1], Blocks(25)), distribute(A, Blocks(20, 10)))
        @test size(DR.chunks) == (4, 6)
        DV = vcat(distribute(u, Blocks(20)), distribute(u2, Blocks(10)))
        @test collect(DV) == vcat(u, u2)
        @test DV.partitioning == Blocks(20)
        @test collect(DV[15:70]) == vcat(u, u2)[15:70]

        # A new trailing dimension that no input has.
        D3 = cat(distribute(A, Blocks(25, 25)), distribute(A, Blocks(50, 10)); dims=3)
        @test collect(D3) == cat(A, A; dims=3)
        @test D3.partitioning == Blocks(25, 25, 1)

        @test_throws DimensionMismatch hcat(distribute(A), distribute(B[1:99, :]))

        # The copy path under the flat Datadeps planner too (the default is
        # hierarchical). Several inputs write parts of each result tile.
        Dagger.with(Dagger.DATADEPS_HIERARCHICAL => false) do
            check_cat(hcat, distribute(A, Blocks(25, 20)), distribute(B, Blocks(50, 10)), distribute(C, Blocks(33, 3)))
        end
    end
end
