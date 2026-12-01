# A custom codec can hide array identity in a registry, with no array field for
# the graph walk to inspect. Even an isbits key must keep the ordinary stream.
const RAW_HEADER_REGISTRY = Dict{Any,Vector{Float64}}()
struct RegistryRawHeader{K}
    key::K
end
struct RegistryRawRoot{H}
    a::Vector{Float64}
    header::H
end
struct NestedBitsRawHeader
    header::RegistryRawHeader{Int}
end
function Serialization.serialize(s::Serialization.AbstractSerializer, h::RegistryRawHeader)
    Serialization.serialize_type(s, typeof(h))
    Serialization.serialize(s, RAW_HEADER_REGISTRY[h.key])
end
function Serialization.deserialize(s::Serialization.AbstractSerializer, ::Type{RegistryRawHeader{K}}) where {K}
    a = Serialization.deserialize(s)
    key = K === Symbol ? gensym(:received) : length(RAW_HEADER_REGISTRY) + 1000
    RAW_HEADER_REGISTRY[key] = a
    return RegistryRawHeader(key)
end
registry_raw_make(::Int) = begin
    a = ones(3)
    RAW_HEADER_REGISTRY[1] = a
    RegistryRawRoot(a, RegistryRawHeader(1))
end
registry_raw_check(x) = x.a === RAW_HEADER_REGISTRY[x.header.key]
struct LateRawHeader
    key::Int
end

@testset "Custom header codecs retain one serialization stream" begin
    @test isbitstype(RegistryRawHeader{Int})
    @test isbitstype(NestedBitsRawHeader)
    for key in (:original, 1)
        a = ones(3)
        RAW_HEADER_REGISTRY[key] = a
        h = RegistryRawHeader(key)
        for x in (RegistryRawRoot(a, h), HeaderGraphSharing(a, h),
                  HeaderGraphSharing(a, Ref(h)), HeaderGraphSharing(a, Dict(:header => h)))
            @test Dagger.inplace_mpi_parts(x) === nothing
            result = local_roundtrip(x)
            header = result.header isa Ref ? result.header[] :
                     result.header isa Dict ? result.header[:header] : result.header
            @test result.a === RAW_HEADER_REGISTRY[header.key]
        end
    end
    a = ones(3)
    RAW_HEADER_REGISTRY[1] = a
    nested = RegistryRawRoot(a, NestedBitsRawHeader(RegistryRawHeader(1)))
    @test Dagger.inplace_mpi_parts(nested) === nothing
    result = local_roundtrip(nested)
    @test result.a === RAW_HEADER_REGISTRY[result.header.header.key]

    # The initial reflection answer must not survive a later codec definition.
    late = RegistryRawRoot(a, LateRawHeader(1))
    @test Dagger.inplace_mpi_parts(late) !== nothing
    @eval Serialization.serialize(s::Serialization.AbstractSerializer, h::LateRawHeader) =
        (Serialization.serialize_type(s, LateRawHeader); Serialization.serialize(s, h.key))
    @test Dagger.inplace_mpi_parts(late) === nothing

    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    pin(r) = Dagger.ExactScope(last(filter(p -> p.rank == r, cpus)))
    source = Dagger.@spawn scope=pin(0) return_type=RegistryRawRoot{RegistryRawHeader{Int}} registry_raw_make(0)
    @test fetch(Dagger.@spawn(scope=pin(nranks - 1), return_type=Bool, registry_raw_check(source)))
    MPI.Barrier(comm)
end
