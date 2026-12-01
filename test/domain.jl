import Dagger: indexes, project

@testset "UnitDomain" begin
    @test domain(1) == UnitDomain()
end

@testset "ArrayDomain" begin
    @test domain(rand(10, 10)) == ArrayDomain((1:10, 1:10))

    d1 = domain(Array{Int}(undef, (10, 10)))
    @test indexes(d1) == (1:10, 1:10)
    @test size(d1) == (10, 10,)
    @test length(d1) == 100

    d2 = ArrayDomain(5:10, 5:10)
    d3 = ArrayDomain((8:12, 1:8))
    @testset "Domain methods for ArrayDomain" begin
        @test intersect(d2,d2) == d2
        @test intersect(d2,d1) == d2
        @test intersect(d1,d2) == d2
        @test intersect(d2,d3) == ArrayDomain((8:10, 5:8))

        @test project(ArrayDomain((11:25, 21:100)), ArrayDomain((15:20, 30:40))) == ArrayDomain((5:10,10:20))
        # should this cause a BoundsError? vvv
        @test project(ArrayDomain((11:25, 21:35)), ArrayDomain((15:20, 30:40))) == ArrayDomain((5:10,10:20))

        @test ArrayDomain((11:20, 11:20))[ArrayDomain((5:8, 5:10))] == ArrayDomain((15:18, 15:20))
        @test_throws BoundsError ArrayDomain((11:20, 11:20))[ArrayDomain((5:8, 5:11))]

        @test alignfirst(ArrayDomain(11:25, 21:100)) == ArrayDomain((1:15), (1:80))
    end
end

import SparseArrays

@testset "ArrayDomain indexing remains available for ordinary arrays" begin
    dense = reshape(collect(1:12), 3, 4)
    selected = ArrayDomain(1:2, 2:3)
    @test dense[selected] == [4 7; 5 8]
    sparse_result = SparseArrays.sparse(dense)[selected]
    @test sparse_result == [4 7; 5 8]
    @test SparseArrays.issparse(sparse_result)
    values = [1, 0, 3, 0, 5, 0]
    selected_vector = ArrayDomain(2:5)
    @test values[selected_vector] == [0, 3, 0, 5]
    sparse_vector = SparseArrays.sparse(values)[selected_vector]
    @test sparse_vector == [0, 3, 0, 5]
    @test SparseArrays.issparse(sparse_vector)
end
