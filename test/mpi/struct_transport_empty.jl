struct RawHeaderVector <: AbstractVector{Float64}
    parent::Vector{Float64}
end
Base.size(x::RawHeaderVector) = size(x.parent)
Base.getindex(::RawHeaderVector, ::Int) = error("Header transport must not require scalar indexing")
Base.dataids(x::RawHeaderVector) = Base.dataids(x.parent)

function empty_shared_check(x::SharedBundle)
    x.a === x.b || return false
    push!(x.a, 7.0)
    return x.b == [7.0]
end
empty_ref_make(::Int) = (a = Float64[]; HeaderGraphSharing(a, Ref(a)))
function empty_ref_check(x::HeaderGraphSharing)
    x.a === x.header[] || return false
    push!(x.a, 7.0)
    return x.header[] == [7.0]
end
empty_wrapper_make(::Int) = (a = Float64[]; HeaderGraphSharing(a, RawHeaderVector(a)))
function empty_wrapper_check(x::HeaderGraphSharing)
    x.a === x.header.parent || return false
    push!(x.a, 7.0)
    return x.header.parent == [7.0]
end

@testset "Empty raw arrays preserve shared object identity" begin
    for (make, check) in ((shared_make, empty_shared_check),
                          (empty_ref_make, empty_ref_check),
                          (empty_wrapper_make, empty_wrapper_check))
        x = make(0)
        @test Dagger.inplace_mpi_parts(x) === nothing
        @test check(local_roundtrip(x))
    end
    # Distinct empty arrays remain eligible; sharing needs object identity,
    # since mightalias correctly reports that empty arrays share no memory.
    @test Dagger.inplace_mpi_parts(SharedBundle(Float64[], Float64[])) !== nothing
    @test Dagger.inplace_mpi_parts(HeaderGraphSharing(ones(4), RawHeaderVector(zeros(4)))) !== nothing
    @test Dagger.inplace_mpi_parts(view_make(3)) === nothing
    @test Dagger.inplace_mpi_parts(ViewBundle(ones(4), view(rand(4, 4), 1:2, 1:2))) !== nothing
    # Match Serialization's own copy semantics for an empty ordinary view.
    a = Float64[]
    x = HeaderGraphSharing(a, view(a, :))
    io = IOBuffer(); Serialization.serialize(io, x); seekstart(io)
    ordinary = Serialization.deserialize(io)
    raw = local_roundtrip(x)
    @test (ordinary.a === parent(ordinary.header)) == (raw.a === parent(raw.header))

    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    pin(r) = Dagger.ExactScope(last(filter(p -> p.rank == r, cpus)))
    for (make, check, result_type) in ((shared_make, empty_shared_check, SharedBundle),
                                      (empty_ref_make, empty_ref_check, HeaderGraphSharing),
                                      (empty_wrapper_make, empty_wrapper_check, HeaderGraphSharing))
        source = Dagger.@spawn scope=pin(0) return_type=result_type make(0)
        @test fetch(Dagger.@spawn(scope=pin(nranks - 1), return_type=Bool, check(source)))
    end
    MPI.Barrier(comm)
end
