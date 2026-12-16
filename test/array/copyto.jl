function test_copyto(sz, partA, partB, T)
    # Full arrays
    A = rand(T, sz...)
    DA = distribute(A, partA)
    DB = zeros(partB, T, sz...)
    copyto!(DB, DA)
    @test collect(DB) == collect(DA) == A

    # Contiguous SubArrays
    A = rand(T, sz...)
    DA = distribute(A, partA)
    DB = zeros(partB, T, sz...)
    copyto!(view(DB, 1:fld1(sz[1], 2), 1:fld1(sz[2], 2)),
            view(DA, 1:fld1(sz[1], 2), 1:fld1(sz[2], 2)))
    @test collect(DB)[1:fld1(sz[1], 2), 1:fld1(sz[2], 2)] == collect(DA)[1:fld1(sz[1], 2), 1:fld1(sz[2], 2)]
    diff = setdiff(CartesianIndices(DB), CartesianIndices((1:fld1(sz[1], 2), 1:fld1(sz[2], 2))))
    @test all(collect(DB)[diff] .== 0)

    # Non-contiguous SubArrays (currently unsupported)
    A = rand(T, sz...)
    DA = distribute(A, partA)
    DB = zeros(partB, T, sz...)
    @test_throws ArgumentError copyto!(view(DB, 1:2:sz[1], 1:2:sz[2]), view(DA, 1:2:sz[1], 1:2:sz[2]))

    # Dimension mismatch
    A = rand(T, sz...)
    DA = distribute(A, partA)
    DB = zeros(partB, T, sz...)
    @test_throws DimensionMismatch copyto!(DB, view(DA, 1:2:sz[1], 1:2:sz[2]))
end

@testset "T=$T" for T in (Int8, Int32, Int64, Float64, ComplexF64)
    test_copyto((128, 128), Blocks(32, 32), Blocks(32, 32), T)
end
sizes_to_test = [
    (3, 7),
    (32, 16),
    (32, 32),
    (57, 83),
    (128, 128)
]
parts_to_test = map(sz->Blocks(sz...), sizes_to_test)
@testset "Partitioning=$partB<-$partA ($sz)" for partB in parts_to_test, partA in parts_to_test, sz in sizes_to_test
    test_copyto(sz, partA, partB, Float64)
end

@testset "empty index ranges" begin
    # An empty range whose `start` is past the end of the array is still a valid,
    # no-op copy. The chunk range it implies (`fld1(start):fld1(stop)`) can be
    # non-empty and point outside the chunk grid, so this used to throw.
    A = distribute(zeros(16, 16), Blocks(4, 4))
    B = distribute(ones(16, 16), Blocks(4, 4))
    reference = collect(A)
    @testset "rows=$rows" for rows in (1:0, 5:4, 16:15, 17:16, 18:17, 20:19)
        A[rows, 1] = @view B[rows, 1]
        @test collect(A) == reference
    end
    @testset "cols=$cols" for cols in (1:0, 18:17)
        A[1, cols] = @view B[1, cols]
        @test collect(A) == reference
    end
end

@testset "copy buffering re-tiles only mismatched arguments" begin
    A = rand(16, 16)
    x = rand(16)
    DA = distribute(A, Blocks(16, 4))
    Dx = distribute(x, Blocks(4))
    # `DA` and `Dx` are already tiled as requested and must be passed through as
    # themselves; only `Dy` needs a buffer. Buffering a matching argument copies
    # the whole array in and back out for nothing, which for a sparse operator
    # is two full re-tiling copies per call.
    Dy = distribute(zeros(16), Blocks(4))
    seen = Dagger.maybe_copy_buffered(Dy => Blocks(16), DA => Blocks(16, 4), Dx => Blocks(4)) do y, a, b
        @test y !== Dy
        @test y.partitioning == Blocks(16)
        @test a === DA
        @test b === Dx
        mul!(y, a, b)
        return y
    end
    # The written buffer is copied back, and the result maps to the original.
    @test seen === Dy
    @test Dy.partitioning == Blocks(4)
    @test collect(Dy) ≈ A * x
    # A passed-through argument is never freed with the buffers.
    @test collect(DA) == A
    @test collect(Dx) == x
end

@testset "Array destination of another shape" begin
    A = rand(8, 8)
    DA = distribute(A, Blocks(4, 4))
    # Base copies linearly into the start of the destination
    @testset "size $sz" for sz in ((64,), (80,), (4, 16), (9, 9), (8, 8))
        B = fill(-1.0, sz)
        @test copyto!(B, DA) === B
        @test B == copyto!(fill(-1.0, sz), A)
    end
    @test_throws BoundsError copyto!(zeros(10), DA)
end
