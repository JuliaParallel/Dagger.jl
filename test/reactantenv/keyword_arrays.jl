keyword_add(A; offset) = A .+ offset
keyword_write!(A; destination) = (destination .+= A; nothing)
@testset "Reactant keyword arrays are current runtime inputs" begin
    Dagger.reactant_cache_clear!()
    A=zeros(2,2)
    first_offset=ones(2,2)
    @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn keyword_add(A;offset=first_offset))) == ones(2,2)
    next_offset=fill(3.0,2,2)
    @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn keyword_add(A;offset=next_offset))) == fill(3.0,2,2)
    next_offset .= 4.0
    @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn keyword_add(A;offset=next_offset))) == fill(4.0,2,2)
    @test Dagger.reactant_cache_size()==1
    target=zeros(2,2)
    @test isnothing(Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn keyword_write!(ones(2,2);destination=target))))
    @test target==ones(2,2)
    target .= 10.0
    @test isnothing(Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn keyword_write!(ones(2,2);destination=target))))
    @test target==fill(11.0,2,2)
end
