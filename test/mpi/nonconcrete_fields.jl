# A struct field declared with a non-concrete type (here, untyped) may or may
# not hold mutable memory, so Datadeps decides from each value. A value that
# holds none must be passed through untracked: its aliasing has no address, so
# tracking it would give every such value the same key in the aliased-object
# cache, and a task would receive another task's value.
struct UntypedFieldVal; part::Int; x; end
untyped_field_val(part::Int) = UntypedFieldVal(part, part)
function check_untyped_field_val!(buf::Vector{Float64}, x::UntypedFieldVal)
    buf[1] = x.part
    buf[2] = x.x
    return
end

@testset "Values of non-concrete fields keep their own value" begin
    owner_of(i) = (i - 1) ÷ 2
    P = 2 * nranks
    bufs = [Dagger.tochunk(zeros(2), proc_for_rank(owner_of(i)), space_for_rank(owner_of(i))) for i in 1:P]
    # From upstream tasks (as `Chunk`s), and as plain values
    for vals in ([Dagger.@spawn(scope=Dagger.scope(mpi_rank=owner_of(i)), untyped_field_val(i)) for i in 1:P],
                 [untyped_field_val(i) for i in 1:P])
        Dagger.spawn_datadeps() do
            for i in 1:P
                Dagger.@spawn scope=Dagger.scope(mpi_rank=owner_of(i)) check_untyped_field_val!(InOut(bufs[i]), vals[i])
            end
        end
        seen = [fetch(Dagger.@spawn(scope=Dagger.scope(mpi_rank=owner_of(i)), copy(bufs[i]))) for i in 1:P]
        @test seen == [[i, i] for i in 1:P]
    end
end

# Storage-sharing wrappers need explicit rewrap hooks when their headers differ.
struct MPILeafMetadataBox
    id::Int
    data
end
struct MPIRewrappedMetadataBox
    id::Int
    data
end
Dagger.find_object_holding_ptr(x::Union{MPILeafMetadataBox,MPIRewrappedMetadataBox}, ::UInt64) = x.data
function Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace, to::T, from::T) where {T<:Union{MPILeafMetadataBox,MPIRewrappedMetadataBox}}
    copyto!(dep_mod(to.data),dep_mod(from.data))
    nothing
end
Dagger.move_rewrap_parts(x::MPIRewrappedMetadataBox) = ((x.data,),x.id)
Dagger.move_rewrap_build(::Type{MPIRewrappedMetadataBox}, (data,), id) = MPIRewrappedMetadataBox(id,data)
Dagger.move_rewrap_child_types(::Type{MPIRewrappedMetadataBox}) = (Vector{Float64},)
Dagger.move_rewrap_header_mode(::Type{MPIRewrappedMetadataBox}) = :broadcast
Dagger.move_rewrap_result_type(::Type{MPIRewrappedMetadataBox}, _, _) = MPIRewrappedMetadataBox
mpi_metadata_write!(x) = (x.data .+= 1; nothing)
mpi_metadata_read(x) = (x.id,sum(x.data))
@testset "Cross-rank slots preserve wrapper metadata" begin
    for hierarchical in (false,true)
        data=zeros(4)
        a,b=MPILeafMetadataBox(1,data),MPILeafMetadataBox(1,data)
        task=Dagger.spawn_datadeps(;hierarchical) do
            Dagger.@spawn scope=rank_scope(min(1,nranks-1)) mpi_metadata_write!(InOut(a))
            Dagger.@spawn scope=rank_scope(min(1,nranks-1)) mpi_metadata_read(In(b))
        end
        @test fetch(task)==(1,4.0)
        rank==0 && (@test data==ones(4))
        data=zeros(4)
        a,b=MPILeafMetadataBox(1,data),MPILeafMetadataBox(2,data)
        err=try
            Dagger.spawn_datadeps(;hierarchical) do
                Dagger.@spawn scope=rank_scope(min(1,nranks-1)) mpi_metadata_write!(InOut(a))
                Dagger.@spawn scope=rank_scope(min(1,nranks-1)) mpi_metadata_read(In(b))
            end
            nothing
        catch ex
            ex
        end
        @test err!==nothing
        @test occursin("move_rewrap_parts",sprint(showerror,err))
        data=zeros(4)
        a,b=MPIRewrappedMetadataBox(1,data),MPIRewrappedMetadataBox(2,data)
        task=Dagger.spawn_datadeps(;hierarchical) do
            Dagger.@spawn scope=rank_scope(min(1,nranks-1)) mpi_metadata_write!(InOut(a))
            Dagger.@spawn scope=rank_scope(min(1,nranks-1)) mpi_metadata_read(In(b))
        end
        @test fetch(task)==(2,4.0)
        rank==0 && (@test data==ones(4))
        @test fetch(Dagger.@spawn scope=rank_scope(0) identity(19))==19
    end
end
