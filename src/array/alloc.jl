import Base: cat
import Random: MersenneTwister, rand!, randn!
export partition

mutable struct AllocateArray{T,N} <: ArrayOp{T,N}
    eltype::Type{T}
    f
    want_index::Bool
    domain::ArrayDomain{N}
    domainchunks
    partitioning::AbstractBlocks{N}
    procgrid::Union{AbstractProcGrid{N}, Nothing}
    # Optional concrete tile type for staged `@spawn`s. When `nothing`, leave
    # `return_type` unset so inference (and MPI `post_stage_array_chunks!`,
    # which defaults dense tiles to `Array{T,N}`) decide. Sparse allocators
    # pass e.g. `DSparseArray{T,N}` so MPI does not overwrite with `Array`.
    return_type::Union{Type,Nothing}

    function AllocateArray(eltype::Type{T}, f, want_index::Bool, d::ArrayDomain{N},
                           domainchunks, p::AbstractBlocks{N},
                           assignment::Union{AssignmentType{N},Nothing} = nothing;
                           return_type::Union{Type,Nothing} = nothing) where {T,N}
        sizeA = map(length, d.indexes)
        procgrid = build_procgrid(something(assignment, :arbitrary), Tuple(sizeA), p.blocksize, current_acceleration())
        return new{T,N}(eltype, f, want_index, d, domainchunks, p, procgrid, return_type)
    end
end
size(a::AllocateArray) = size(a.domain)

function _cumlength(len, step)
    nice_pieces = div(len, step)
    extra = rem(len, step)
    ps = [step for i=1:nice_pieces]
    cumsum(extra > 0 ? vcat(ps, extra) : ps)
end

function partition(p::AbstractBlocks, dom::ArrayDomain)
    DomainBlocks(map(first, indexes(dom)),
        map(_cumlength, map(length, indexes(dom)), p.blocksize))
end

function allocate_array(f, T, idx, sz)
    new_f = allocate_array_func(task_processor(), f)
    return new_f(idx, T, sz)
end
function allocate_array(f, T, sz)
    new_f = allocate_array_func(task_processor(), f)
    return new_f(T, sz)
end
allocate_array_func(::Processor, f) = f
function stage(ctx, A::AllocateArray)
    tasks = emit_chunk_tasks!(A.domainchunks, A.procgrid, A.eltype,
        (scope, I, i) -> begin
        x = A.domainchunks[I]
        nd = ndims(A.domainchunks)
        # Default `return_type` is dense `Array`, matching the pre-sparse
        # allocator. Sparse/GPU callers that produce another tile type pass
        # `return_type` explicitly (see `spzeros` / `allocate_tiled`).
        ret_type = something(A.return_type, Array{A.eltype, nd})
        if A.want_index
            Dagger.@spawn compute_scope=scope return_type=ret_type allocate_array(A.f, A.eltype, i, size(x))
        else
            Dagger.@spawn compute_scope=scope return_type=ret_type allocate_array(A.f, A.eltype, size(x))
        end
    end)
    return DArray(A.eltype, A.domain, A.domainchunks, tasks, A.partitioning)
end

const BlocksOrAuto = Union{Blocks{N} where N, AutoBlocks}

function Base.rand(p::Blocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary)
    d = ArrayDomain(map(x->1:x, dims))
    a = AllocateArray(T, rand, false, d, partition(p, d), p, assignment)
    return _to_darray(a)
end
Base.rand(p::BlocksOrAuto, T::Type, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    rand(p, T, dims; assignment)
Base.rand(p::BlocksOrAuto, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    rand(p, Float64, dims; assignment)
Base.rand(p::BlocksOrAuto, dims::Dims; assignment::AssignmentType = :arbitrary) =
    rand(p, Float64, dims; assignment)
Base.rand(::AutoBlocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary) =
    rand(auto_blocks(dims), T, dims; assignment)

function Base.randn(p::Blocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary)
    d = ArrayDomain(map(x->1:x, dims))
    a = AllocateArray(T, randn, false, d, partition(p, d), p, assignment)
    return _to_darray(a)
end
Base.randn(p::BlocksOrAuto, T::Type, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    randn(p, T, dims; assignment)
Base.randn(p::BlocksOrAuto, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    randn(p, Float64, dims; assignment)
Base.randn(p::BlocksOrAuto, dims::Dims; assignment::AssignmentType = :arbitrary) =
    randn(p, Float64, dims; assignment)
Base.randn(::AutoBlocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary) =
    randn(auto_blocks(dims), T, dims; assignment)

function Base.ones(p::Blocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary)
    d = ArrayDomain(map(x->1:x, dims))
    a = AllocateArray(T, ones, false, d, partition(p, d), p, assignment)
    return _to_darray(a)
end
Base.ones(p::BlocksOrAuto, T::Type, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    ones(p, T, dims; assignment)
Base.ones(p::BlocksOrAuto, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    ones(p, Float64, dims; assignment)
Base.ones(p::BlocksOrAuto, dims::Dims; assignment::AssignmentType = :arbitrary) =
    ones(p, Float64, dims; assignment)
Base.ones(::AutoBlocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary) =
    ones(auto_blocks(dims), T, dims; assignment)

function Base.zeros(p::Blocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary)
    d = ArrayDomain(map(x->1:x, dims))
    a = AllocateArray(T, zeros, false, d, partition(p, d), p, assignment)
    return _to_darray(a)
end
Base.zeros(p::BlocksOrAuto, T::Type, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    zeros(p, T, dims; assignment)
Base.zeros(p::BlocksOrAuto, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    zeros(p, Float64, dims; assignment)
Base.zeros(p::BlocksOrAuto, dims::Dims; assignment::AssignmentType = :arbitrary) =
    zeros(p, Float64, dims; assignment)
Base.zeros(::AutoBlocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary) =
    zeros(auto_blocks(dims), T, dims; assignment)

function Base.zero(x::DArray{T,N}) where {T,N}
    dims = ntuple(i->x.domain.indexes[i].stop, N)
    sd = first(x.subdomains)
    part_size = ntuple(i->sd.indexes[i].stop, N)
    a = zeros(Blocks(part_size...), T, dims)
    return _to_darray(a)
end

# Weird LinearAlgebra dispatch in `\` needs this. `LinearAlgebra.ldiv`, which
# `\` calls, stages the right-hand side into a buffer from `_zeros`; for a
# plain `AbstractVecOrMat` that buffer is a dense `zeros(...)`, so without
# these the result of `\` comes back as an `Array` with its distribution lost.
#
# Julia <= 1.13 passes the width of the factorization as an `Integer`;
# JuliaLang/LinearAlgebra.jl#1746, in Julia 1.14, changed that third argument
# to the factorization itself. Both signatures are defined so that one Dagger
# version spans the change; whichever does not match is simply never called.
function LinearAlgebra._zeros(::Type{T}, B::DVector, n::Integer) where T
    m = max(size(B, 1), n)
    sz = (m,)
    return zeros(auto_blocks(sz), T, sz)
end
function LinearAlgebra._zeros(::Type{T}, B::DMatrix, n::Integer) where T
    m = max(size(B, 1), n)
    sz = (m, size(B, 2))
    return zeros(auto_blocks(sz), T, sz)
end
LinearAlgebra._zeros(::Type{T}, B::DVector, F::LinearAlgebra.Factorization) where T =
    LinearAlgebra._zeros(T, B, size(F, 2))
LinearAlgebra._zeros(::Type{T}, B::DMatrix, F::LinearAlgebra.Factorization) where T =
    LinearAlgebra._zeros(T, B, size(F, 2))

# LinearAlgebra 1.14 passes the factorization rather than its column count.
# Preserve distributed RHS storage through that allocation path as well.
LinearAlgebra._zeros(::Type{T}, B::DVecOrMat, F::LinearAlgebra.Factorization) where T =
    LinearAlgebra._zeros(T, B, size(F, 2))

Base.view(A::AbstractArray{T,N}, p::Blocks{N}) where {T,N} = _view(A, p)
# GPUArrays supplies a broad view(A::AbstractGPUArray, indices...) method.
# Specify both the GPU array and Blocks axes to disambiguate tiled views.
Base.view(A::GPUArraysCore.AbstractGPUArray{T,N}, p::Blocks{N}) where {T,N} = _view(A, p)
function _view(A::AbstractArray{T,N}, p::Blocks{N}) where {T,N}
    d = ArrayDomain(Base.index_shape(A))
    dc = partition(p, d)
    # N.B. We use `tochunk` because we only want to take the view locally, and
    # taking views should be very fast
    chunks = [tochunk(view(A, x.indexes...)) for x in dc]
    return DArray(T, d, dc, chunks, p)
end
Base.view(A::AbstractArray, ::AutoBlocks) =
    view(A, auto_blocks(size(A)))

function unsafe_free!(A::DArray)
    spawn_datadeps() do
        for chunk in A.chunks
            scope = UnionScope(map(ExactScope, collect(processors(memory_space(chunk)))))
            Dagger.@spawn scope=scope unsafe_free!(chunk)
        end
    end
end

# Initializers

function Base.fill!(A::DArray, x)
    spawn_datadeps() do
        for chunk in A.chunks
            Dagger.@spawn fill!(chunk, x)
        end
    end
    return A
end
