# Transport may synthesize tuples that ordinary struct serialization never
# visits. A custom codec for those tuples must not change a payload's stream.
struct SyntheticRawHeader{Tag}
    value::Int
end
struct SyntheticRawRoot{N,H}
    a::Array{Float64,N}
    header::H
end

function synthetic_serialized_roundtrip(x)
    io = IOBuffer()
    Serialization.serialize(io, x)
    seekstart(io)
    return Serialization.deserialize(io)
end
synthetic_raw_equal(x, y) = typeof(x) === typeof(y) && x.a == y.a && x.header === y.header

@testset "Synthetic transport containers keep ordinary codec semantics" begin
    @testset "field tuple" begin
        x = SyntheticRawRoot(ones(3), SyntheticRawHeader{:fields}(7))
        @test Dagger.inplace_mpi_parts(x) !== nothing
        ordinary = synthetic_serialized_roundtrip(x)
        @eval Serialization.serialize(s::Serialization.AbstractSerializer,
                                      h::Tuple{SyntheticRawHeader{:fields}}) =
            error("synthetic field tuple codec must not run")
        @test Dagger.inplace_mpi_parts(x) === nothing
        @test synthetic_raw_equal(local_roundtrip(x), ordinary)
    end
    @testset "outer descriptor tuple" begin
        x = SyntheticRawRoot(ones(3), SyntheticRawHeader{:descriptor}(8))
        @test Dagger.inplace_mpi_parts(x) !== nothing
        ordinary = synthetic_serialized_roundtrip(x)
        @eval Serialization.serialize(s::Serialization.AbstractSerializer,
            h::Tuple{Tuple{SyntheticRawHeader{:descriptor}},Tuple{Tuple{Int}}}) =
            error("synthetic descriptor codec must not run")
        @test Dagger.inplace_mpi_parts(x) === nothing
        @test synthetic_raw_equal(local_roundtrip(x), ordinary)
    end
    @testset "exact tuple type-value codec" begin
        x = SyntheticRawRoot(ones(3), SyntheticRawHeader{:metadata}(9))
        @test Dagger.inplace_mpi_parts(x) !== nothing
        ordinary = synthetic_serialized_roundtrip(x)
        @eval Serialization.serialize(s::Serialization.AbstractSerializer,
                                      ::Type{Tuple{SyntheticRawHeader{:metadata}}}) =
            error("synthetic tuple metadata codec must not run")
        @test Dagger.inplace_mpi_parts(x) === nothing
        @test synthetic_raw_equal(local_roundtrip(x), ordinary)
    end
    # Dimensions contain only Ints, so their tuple types cannot include an
    # owned marker. Restore these temporary codecs before other MPI tests run.
    @testset "shape containers" begin
        x = SyntheticRawRoot(ones(ntuple(_ -> 1, 7)), SyntheticRawHeader{:shape}(10))
        ordinary = synthetic_serialized_roundtrip(x)
        for T in (NTuple{7,Int}, Tuple{NTuple{7,Int}})
            @test Dagger.inplace_mpi_parts(x) !== nothing
            @eval Serialization.serialize(s::Serialization.AbstractSerializer, h::$T) =
                error("synthetic shape codec must not run")
            method = which(Serialization.serialize, Tuple{Serialization.Serializer{IOBuffer},T})
            try
                @test Dagger.inplace_mpi_parts(x) === nothing
                if T === NTuple{7,Int}
                    # Array serialization already calls the dimensions codec;
                    # the fallback must retain its error too.
                    @test_throws ErrorException synthetic_serialized_roundtrip(x)
                    @test_throws ErrorException local_roundtrip(x)
                else
                    @test synthetic_raw_equal(local_roundtrip(x), ordinary)
                end
            finally
                Base.delete_method(method)
            end
        end
        @test Dagger.inplace_mpi_parts(x) !== nothing
    end
    # Unrelated custom tuple codecs must not disable ordinary raw payloads.
    x = SyntheticRawRoot(collect(1.0:4.0), SyntheticRawHeader{:plain}(11))
    @test Dagger.inplace_mpi_parts(x) !== nothing
    @test synthetic_raw_equal(local_roundtrip(x), synthetic_serialized_roundtrip(x))
end
