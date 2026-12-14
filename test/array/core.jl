@testset "treereduce_nd" begin
    xs = rand(1:10, 8,8,8)
    concats = [(x...)->cat(x..., dims=n) for n in 1:3]
    @test treereduce_nd(concats, xs) == xs
    @test treereduce_nd(reverse(concats), xs) == permutedims(xs, [3,2,1])
end

@testset "map" begin
    X1 = ones(Blocks(10, 10), 100, 100)
    X2 = map(x->x+1, X1)
    @test typeof(X1) === typeof(X2)
    @test collect(X1) .+ 1 == collect(X2)
end

@testset "map!" begin
    X = zeros(Blocks(10,10), Int, 40, 40)

    map!(_ -> 1, X)
    @test sum(X) == length(X)

    map!(x -> 2x+1, X, Matrix(X))
    @test sum(X) == 3*length(X)
end

@testset "DiffEq support" begin
    X = ones(Blocks(10), 100)
    X0 = zero(X)
    @test typeof(X) === typeof(X0)
    @test all(collect(X0) .== 0)
    @testset for T in (Int8, Int, Float32, Float64)
        DT = DArray{Base.promote_op(/, Float64, T), 1, Blocks{1}, typeof(cat)}
        @test Base.promote_op(/, typeof(X), T) === DT
        y = T(2)
        Xd = X / y
        # `DT` only names the first 4 of `DArray`'s 6 type params (T,N,B,F);
        # the chunks/subdomains container params (C,D) are inferred from the
        # concrete arrays underlying `Xd`, so `typeof(Xd)` is necessarily a
        # more specific (subtype) type than the partially-applied `DT`.
        @test typeof(Xd) <: DT
        @test collect(Xd) == collect(X) ./ y
    end
end

@testset "broadcast" begin
    X1 = rand(Blocks(10), 100)
    X2 = X1 .* 3.4
    @test typeof(X1) === typeof(X2)
    @test collect(X1) .* 3.4 == collect(X2)
    X3 = X1 .+ X1
    @test typeof(X1) === typeof(X3)
    @test collect(X1) .* 2 == collect(X3)
end

@testset "transpose" begin
    function test_transpose(X)
        x, y = size(X)
        X1 = distribute(X, Blocks(10, 20))
        @test X1' == X'
        Xc = fetch(X1')
        @test chunks(Xc) |> size == (div(y, 20), div(x,10))
        @test domainchunks(Xc) |> size == (div(y, 20), div(x, 10))
        @test map(x->size(x) == (20, 10), domainchunks(Xc)) |> all
    end
    test_transpose(rand(100, 100))
    test_transpose(rand(100, 120))
    test_transpose(sprand(100, 100, 0.1))
    test_transpose(sprand(100, 120, 0.1))
end

@testset "concat" begin
    m = rand(75,75)
    x = distribute(m, Blocks(10,20))
    y = distribute(m, Blocks(10,10))
    @test hcat(m,m) == collect(hcat(x,x)) == collect(hcat(x,y))
    @test vcat(m,m) == collect(vcat(x,x))
    @test vcat(m,m) == collect(vcat(x,y))
end

# The result of `cat` is tiled like its first input in every dimension. Gluing
# the inputs' tile grids together instead left short tiles in the interior,
# under a `Blocks` label that lookups trust, so slicing, `copyto!` and `*`
# silently read the wrong tiles. `check_cat` exercises each of those.
function check_cat(f, args...)
    R = f(map(collect, args)...)
    DR = f(args...)
    @test collect(DR) == R
    @test eltype(DR) == eltype(R)
    bs1 = args[1].partitioning.blocksize
    @test DR.partitioning == Blocks(ntuple(i->i <= length(bs1) ? bs1[i] : 1, ndims(R)))
    @test collect(DR[2:end-1, 2:end]) == R[2:end-1, 2:end]
    D2 = zeros(Blocks(map(n->cld(n, 3), size(R))...), eltype(R), size(R)...)
    copyto!(D2, DR)
    @test collect(D2) == R
    v = rand(size(R, 2), 3)
    @test collect(DR * distribute(v, Blocks(7, 3))) ≈ R * v
    return DR
end

@testset "concat with mixed partitionings" begin
    A, B, C = rand(100, 50), rand(100, 30), rand(100, 7)

    # Tiles that line up are reused without a copy.
    DA, DB = distribute(A, Blocks(25, 25)), distribute(B, Blocks(25, 25))
    DR = check_cat(hcat, DA, DB)
    @test DR.chunks[1] === DA.chunks[1]
    @test DR.chunks[1, end] === DB.chunks[1, end]

    # A short interior tile along the joined dimension (50 is not a multiple of 20).
    check_cat(hcat, distribute(A, Blocks(25, 20)), distribute(B, Blocks(25, 20)))
    # Tilings that differ along the joined dimension, the other one, or both.
    check_cat(hcat, distribute(A, Blocks(25, 25)), distribute(B, Blocks(25, 10)))
    check_cat(hcat, distribute(A, Blocks(25, 25)), distribute(B, Blocks(50, 10)))
    check_cat(vcat, distribute(rand(60, 40), Blocks(20, 15)), distribute(rand(30, 40), Blocks(10, 20)))
    # Default partitionings of differently shaped arrays.
    check_cat(hcat, distribute(A), distribute(B))
    check_cat(vcat, distribute(rand(60, 40)), distribute(rand(30, 40)))
    # More than two arguments, and mixed element types.
    check_cat(hcat, distribute(A, Blocks(25, 25)), distribute(B, Blocks(50, 10)), distribute(C, Blocks(33, 3)))
    check_cat(hcat, distribute(rand(1:9, 100, 50), Blocks(25, 25)), distribute(B, Blocks(25, 25)))
    # A sparse first input gives sparse tiles.
    DS = check_cat(hcat, distribute(sprand(100, 50, 0.1), Blocks(25, 25)), distribute(sprand(100, 30, 0.1), Blocks(50, 10)))
    @test Dagger.darray_tiletype(DS) <: Dagger.DSparseArray

    # Vectors concatenate as one-column matrices.
    u, w = rand(60), rand(60)
    check_cat(hcat, distribute(u, Blocks(20)), distribute(w, Blocks(7)))
    check_cat(hcat, distribute(u, Blocks(20)), distribute(rand(60, 3), Blocks(7, 2)), distribute(w, Blocks(9)))
    u2 = rand(33)
    DV = vcat(distribute(u, Blocks(20)), distribute(u2, Blocks(10)))
    @test collect(DV) == vcat(u, u2)
    @test DV.partitioning == Blocks(20)
    @test collect(DV[15:70]) == vcat(u, u2)[15:70]

    # A new trailing dimension.
    D3 = cat(distribute(A, Blocks(25, 25)), distribute(A, Blocks(50, 10)); dims=3)
    @test collect(D3) == cat(A, A; dims=3)
    @test D3.partitioning == Blocks(25, 25, 1)

    @test_throws DimensionMismatch hcat(distribute(A), distribute(rand(99, 3)))
end

@testset "scale" begin
    x = rand(10,10)
    X = distribute(x, Blocks(3,3))
    y = rand(10)

    @test Diagonal(y)*x == collect(Diagonal(y)*X)
end

@testset "reducedim" begin
    x = rand(1:10, 10, 5)
    X = distribute(x, Blocks(3,3))
    @test reduce(+, x, dims=1) == collect(reduce(+, X, dims=1))
    @test reduce(+, x, dims=2) == collect(reduce(+, X, dims=2))

    x = rand(1:10, 10, 5)
    X = distribute(x, Blocks(10, 10))
    @test sum(x, dims=1) == collect(sum(X, dims=1))
    @test sum(x, dims=2) == collect(sum(X, dims=2))
end

@testset "sort" begin
    x = shuffle(1:10)
    X = distribute(x, 4)
    @test collect(sort(X)) == sort(x)

    X = distribute(x, 10)
    @test collect(sort(X)) == sort(x)
    @test collect(sort(X, rev=true)) == sort(x, rev=true)

    X = distribute(x, 1)
    @test collect(sort(X)) == sort(x)
    @test collect(sort(X, rev=true)) == sort(x, rev=true)

    x = [("A",1), ("A",2), ("B",1)]
    y = distribute(x, 3)
    @test collect(sort(y)) == x

    x = ones(10)
    y = distribute(x, Blocks(3))
    @test_broken map(x->length(collect(x)), sort(y).chunks) == [3,3,3,1]
end

using MemPool

@testset "datasize" begin
    x = Dagger.tochunk([1:10;])
    @test Dagger.datasize(x) == sizeof(Int)*10
    @test Dagger.tochunk(x) === x
    f = MemPool.FileRef("/tmp/d", Dagger.datasize(x))
    @test Dagger.datasize(f) == sizeof(Int)*10
end
