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
struct RawTypeHeader
end
struct RawTypeHeaderRoot
    a::Vector{Float64}
    header::Type
end
struct ParametricRawHeader{H}
end
struct ParametricRawRoot{H}
    a::Vector{Float64}
end
parametric_raw_make(::Int) = begin
    a = ones(3)
    RAW_HEADER_REGISTRY[1] = a
    ParametricRawRoot{RegistryRawHeader(1)}(a)
end
parametric_raw_check(x) = x.a === RAW_HEADER_REGISTRY[typeof(x).parameters[1].key]

struct RegistryModuleRawHeader
    key::Int
end
# Defining an extension inside Serialization is valid too; module ownership
# does not make these methods part of the supported standard codec set.
@eval Serialization begin
    function serialize(s::AbstractSerializer, h::Main.RegistryModuleRawHeader)
        serialize_type(s, Main.RegistryModuleRawHeader)
        serialize(s, Main.RAW_HEADER_REGISTRY[h.key])
    end
    function deserialize(s::AbstractSerializer, ::Type{Main.RegistryModuleRawHeader})
        a = deserialize(s)
        key = length(Main.RAW_HEADER_REGISTRY) + 2000
        Main.RAW_HEADER_REGISTRY[key] = a
        return Main.RegistryModuleRawHeader(key)
    end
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

    module_header = RegistryRawRoot(a, RegistryModuleRawHeader(1))
    @test Dagger.inplace_mpi_parts(module_header) === nothing
    result = local_roundtrip(module_header)
    @test result.a === RAW_HEADER_REGISTRY[result.header.key]

    # The initial reflection answer must not survive a later codec definition.
    late = RegistryRawRoot(a, LateRawHeader(1))
    @test Dagger.inplace_mpi_parts(late) !== nothing
    late_parameter = RawTypeHeaderRoot(a, ParametricRawHeader{LateRawHeader(1)})
    @test Dagger.inplace_mpi_parts(late_parameter) !== nothing
    @eval Serialization.serialize(s::Serialization.AbstractSerializer, h::LateRawHeader) =
        (Serialization.serialize_type(s, LateRawHeader); Serialization.serialize(s, h.key))
    @test Dagger.inplace_mpi_parts(late) === nothing
    @test Dagger.inplace_mpi_parts(late_parameter) === nothing

    # Type{T} describes equality, while the runtime's exact type-value
    # dispatch key can be narrower (Core.TypeEgal on Julia 1.14+).
    typed = RawTypeHeaderRoot(ones(3), RawTypeHeader)
    @test Dagger.inplace_mpi_parts(RawTypeHeaderRoot(ones(3), Int)) !== nothing
    @test Dagger.inplace_mpi_parts(typed) !== nothing
    @test local_roundtrip(typed).header === RawTypeHeader
    @eval Serialization.serialize(s::Serialization.AbstractSerializer, ::Type{RawTypeHeader}) =
        error("custom type-value codec must not be bypassed")
    @test Dagger.inplace_mpi_parts(typed) === nothing
    @test_throws ErrorException local_roundtrip(typed)

    # Standard type codecs serialize parameters, which can themselves have
    # custom codecs. Type metadata is also sent for the outer raw value.
    RAW_HEADER_REGISTRY[1] = a
    for parameter in (RegistryRawHeader(1), (RegistryRawHeader(1),))
        header = ParametricRawHeader{parameter}
        value = RawTypeHeaderRoot(a, header)
        @test Dagger.inplace_mpi_parts(value) === nothing
        result = local_roundtrip(value)
        key = result.header.parameters[1]
        key = key isa Tuple ? only(key) : key
        @test result.a === RAW_HEADER_REGISTRY[key.key]
    end
    dictionary = HeaderGraphSharing(a, Dict(:type => ParametricRawHeader{RegistryRawHeader(1)}))
    @test Dagger.inplace_mpi_parts(dictionary) === nothing
    result = local_roundtrip(dictionary)
    @test result.a === RAW_HEADER_REGISTRY[result.header[:type].parameters[1].key]
    declared = HeaderGraphSharing(a, Dict{ParametricRawHeader{RegistryRawHeader(1)},Int}())
    @test Dagger.inplace_mpi_parts(declared) === nothing
    result = local_roundtrip(declared)
    parameter = keytype(typeof(result.header)).parameters[1]
    @test result.a === RAW_HEADER_REGISTRY[parameter.key]
    outer = parametric_raw_make(0)
    @test Dagger.inplace_mpi_parts(outer) === nothing
    @test parametric_raw_check(local_roundtrip(outer))
    @test Dagger.inplace_mpi_parts(RawTypeHeaderRoot(a, ParametricRawHeader{Int})) !== nothing
    @test Dagger.inplace_mpi_parts(HeaderGraphSharing(a, Dict(:type => Int))) !== nothing
    @test Dagger.inplace_mpi_parts((a = a, flag = 1)) !== nothing

    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    pin(r) = Dagger.ExactScope(last(filter(p -> p.rank == r, cpus)))
    source = Dagger.@spawn scope=pin(0) return_type=RegistryRawRoot{RegistryRawHeader{Int}} registry_raw_make(0)
    @test fetch(Dagger.@spawn(scope=pin(nranks - 1), return_type=Bool, registry_raw_check(source)))
    parametric = Dagger.@spawn scope=pin(0) parametric_raw_make(0)
    @test fetch(Dagger.@spawn(scope=pin(nranks - 1), return_type=Bool, parametric_raw_check(parametric)))
    MPI.Barrier(comm)
end
