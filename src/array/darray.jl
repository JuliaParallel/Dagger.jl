import Base: ==, fetch, length, isempty, size

export DArray, DVector, DMatrix, DVecOrMat, Blocks, AutoBlocks
export distribute
export relax_chunks


###### Array Domains ######

"""
    ArrayDomain{N}

An `N`-dimensional domain over an array.
"""
struct ArrayDomain{N,T<:Tuple}
    indexes::T
end

ArrayDomain(xs::T) where T<:Tuple = ArrayDomain{length(xs),T}(xs)
ArrayDomain(xs::NTuple{N,Base.OneTo}) where N =
    ArrayDomain{N,NTuple{N,UnitRange{Int}}}(ntuple(i->UnitRange(xs[i]), N))
ArrayDomain(xs::NTuple{N,Int}) where N =
    ArrayDomain{N,NTuple{N,UnitRange{Int}}}(ntuple(i->xs[i]:xs[i], N))
ArrayDomain(::Tuple{}) = ArrayDomain{0,Tuple{}}(())
ArrayDomain(xs...) = ArrayDomain((xs...,))
ArrayDomain(xs::Array) = ArrayDomain((xs...,))

include("../lib/domain-blocks.jl")

indexes(a::ArrayDomain) = a.indexes
chunks(a::ArrayDomain{N}) where {N} = DomainBlocks(
    ntuple(i->first(indexes(a)[i]), Val(N)), map(x->[length(x)], indexes(a)))

(==)(a::ArrayDomain, b::ArrayDomain) = indexes(a) == indexes(b)
Base.getindex(arr::AbstractArray, d::ArrayDomain) = arr[indexes(d)...]
Base.getindex(arr::AbstractArray{T,0} where T, d::ArrayDomain{0}) = arr
Base.getindex(arr::GPUArraysCore.AbstractGPUArray, d::ArrayDomain) = arr[indexes(d)...]
Base.getindex(arr::GPUArraysCore.AbstractGPUArray{T,0} where T, d::ArrayDomain{0}) = arr

function Base.intersect(a::ArrayDomain, b::ArrayDomain)
    if a === b
        return a
    end
    ArrayDomain(map((x, y) -> _intersect(x, y), indexes(a), indexes(b)))
end

function project(a::ArrayDomain, b::ArrayDomain)
    map(indexes(a), indexes(b)) do p, q
        q .- (first(p) - 1)
    end |> ArrayDomain
end

function getindex(a::ArrayDomain, b::ArrayDomain)
    ArrayDomain(map(getindex, indexes(a), indexes(b)))
end

"""
    alignfirst(a) -> ArrayDomain

Make a subdomain a standalone domain.

# Example
```julia-repl
julia> alignfirst(ArrayDomain(11:25, 21:100))
ArrayDomain((1:15), (1:80))
```
"""
alignfirst(a::ArrayDomain) =
    ArrayDomain(map(r->1:length(r), indexes(a)))

function size(a::ArrayDomain, dim)
    idxs = indexes(a)
    length(idxs) < dim ? 1 : length(idxs[dim])
end
size(a::ArrayDomain) = map(length, indexes(a))
length(a::ArrayDomain) = prod(size(a))
Base.ndims(a::ArrayDomain) = length(size(a))
isempty(a::ArrayDomain) = length(a) == 0


"""
    domain(x::AbstractArray) -> ArrayDomain

The domain of an array is an ArrayDomain.
"""
domain(x::AbstractArray) = ArrayDomain(map(l -> 1:l, size(x)))   # a tuple, not a Vector splat: no dynamic call, no allocation

abstract type ArrayOp{T, N} <: AbstractArray{T, N} end
Base.IndexStyle(::Type{<:ArrayOp}) = IndexCartesian()


collect(x::ArrayOp) = collect(fetch(x))

_to_darray(x::ArrayOp) = stage(Context(global_context()), x)::DArray
Base.fetch(x::ArrayOp) = fetch(_to_darray(x))

collect(x::Computation) = collect(fetch(x))

Base.fetch(x::Computation) = fetch(stage(Context(global_context()), x))

abstract type AbstractBlocks{N} end

abstract type AbstractMultiBlocks{N}<:AbstractBlocks{N} end

abstract type AbstractSingleBlocks{N}<:AbstractBlocks{N} end

struct Blocks{N} <: AbstractMultiBlocks{N}
    blocksize::NTuple{N, Int}
end

"""
    Blocks(xs...)

Indicates the size of an array operation, specified as `xs`, whose length
indicates the number of dimensions in the resulting array.
"""
Blocks(xs::Int...) = Blocks(xs)

const DArrayDomain{N} = ArrayDomain{N, NTuple{N, UnitRange{Int}}}

"""
    DArray{T,N,F}(domain, subdomains, chunks, concat)
    DArray(T, domain, subdomains, chunks, [concat=cat])

An N-dimensional distributed array of element type T, with a concatenation function of type F.

# Arguments
- `T`: element type
- `domain::ArrayDomain{N}`: the whole ArrayDomain of the array
- `subdomains::AbstractArray{ArrayDomain{N}, N}`: a `DomainBlocks` of the same dimensions as the array
- `chunks::AbstractArray{Union{Chunk,Thunk}, N}`: an array of chunks of dimension N
- `concat::F`: a function of type `F`. `concat(x, y; dims=d)` takes two chunks `x` and `y`
  and concatenates them along dimension `d`. `cat` is used by default.

`chunks` and `subdomains` are stored using their concrete container types, `C`
and `D` respectively, which are inferred from whatever is passed to the
constructor. This allows e.g. `A.chunks[i,j]` to infer concretely when
`chunks` was constructed with a concrete eltype (such as `Array{DTask,N}`),
instead of always falling back to `Array{Any,N}`.
"""
mutable struct DArray{T,N,B<:AbstractBlocks{N},F,
                       C<:AbstractArray{<:Any,N},
                       D<:AbstractArray{DArrayDomain{N},N}} <: ArrayOp{T, N}
    domain::DArrayDomain{N}
    subdomains::D
    chunks::C
    partitioning::B
    concat::F
    function DArray{T,N,B,F,C,D}(domain, subdomains::D, chunks::C, partitioning::B, concat::Function) where {T,N,B,F,C,D}
        new{T,N,B,F,C,D}(domain, subdomains, chunks, partitioning, concat)
    end
end

const WrappedDArray{T,N} = Union{<:DArray{T,N}, Transpose{T, <:DArray{T,N}}, Adjoint{T, <:DArray{T,N}}}
const WrappedDMatrix{T} = WrappedDArray{T,2}
const WrappedDVector{T} = WrappedDArray{T,1}
const DMatrix{T} = DArray{T,2}
const DVector{T} = DArray{T,1}
const DVecOrMat{T} = Union{DVector{T}, DMatrix{T}}

# mainly for backwards-compatibility
DArray{T, N}(domain, subdomains, chunks, partitioning, concat=cat) where {T,N} =
    DArray(T, domain, subdomains, chunks, partitioning, concat)

"""
    narrow_chunks(chunks::AbstractArray) -> AbstractArray

If `chunks` has an abstract element type — usually `Any`, the result of code
that allocated a chunk-holding array without declaring a tighter element type
— rebuild it with the tightest type (a concrete type, or a small `Union`) that
actually covers its contents. If the element type is already concrete, return
`chunks` unchanged. This keeps "honest" producers (which already declare e.g.
`DTask` or `Chunk{...}`) free of any scanning cost, while still recovering a
narrow element type for genuinely mixed producers (e.g. `setindex.jl`,
`Concat`).
"""
function narrow_chunks(chunks::AbstractArray{<:Any,N}) where N
    isconcretetype(eltype(chunks)) && return chunks
    isempty(chunks) && return chunks
    types = Set{Any}()
    for c in chunks
        push!(types, typeof(c))
    end
    U = length(types) == 1 ? first(types) : Union{types...}
    U === Any && return chunks
    narrowed = Array{U,N}(undef, size(chunks))
    copyto!(narrowed, chunks)
    return narrowed
end

function DArray(T, domain::DArrayDomain{N},
                subdomains::AbstractArray{DArrayDomain{N}, N},
                chunks::AbstractArray{<:Any, N}, partitioning::B, concat=cat) where {N,B<:AbstractBlocks{N}}
    chunks = narrow_chunks(chunks)
    DArray{T,N,B,typeof(concat),typeof(chunks),typeof(subdomains)}(domain, subdomains, chunks, partitioning, concat)
end

function DArray(T, domain::DArrayDomain{N},
                subdomains::DArrayDomain{N},
                chunks::Any, partitioning::B, concat=cat) where {N,B<:AbstractSingleBlocks{N}}
    _subdomains = Array{DArrayDomain{N}, N}(undef, ntuple(i->1, N)...)
    _subdomains[1] = subdomains
    _chunks = Array{typeof(chunks), N}(undef, ntuple(i->1, N)...)
    _chunks[1] = chunks
    DArray(T, domain, _subdomains, _chunks, partitioning, concat)
end

domain(d::DArray) = d.domain
chunks(d::DArray) = d.chunks
domainchunks(d::DArray) = d.subdomains
size(x::DArray) = size(domain(x))
Base.ndims(d::DArray{T,N}) where {T,N} = N
stage(ctx, c::DArray) = c

"""
    relax_chunks(A::DArray) -> DArray

Return a copy of `A` whose `chunks` field is stored as a plain `Array{Any,N}`,
undoing the automatic element-type narrowing normally performed by the
`DArray` constructor. Useful when you need to store a chunk whose type isn't
a member of `A`'s current (possibly narrow) chunks element type — e.g.
replacing a single element in-place with something of a different concrete
type than every other chunk.
"""
function relax_chunks(A::DArray{T,N}) where {T,N}
    chunks = Array{Any,N}(undef, size(A.chunks))
    copyto!(chunks, A.chunks)
    return DArray{T,N,typeof(A.partitioning),typeof(A.concat),typeof(chunks),typeof(A.subdomains)}(
        A.domain, A.subdomains, chunks, A.partitioning, A.concat)
end

# Named so the spawned function is rank-uniform under MPI (anonymous
# closures get non-uniform ArgumentWrapper hashes).
#
# Sparse tiles are densified before the `cat` (`_collect_cat_tile` is overloaded
# for `DSparseArray` in array/sparse.jl). Generic `cat` fills its output element
# by element, which is scalar indexing -- illegal on a device sparse tile, and
# these gather tasks do run on the device when the caller is under a GPU compute
# scope. `collect` densifies its result anyway (`_collect_dense`), so this only
# moves that step earlier.
#
# For the same reason every operand is brought to the host, not just the sparse
# ones. Densifying on the host makes the tree *mixed*: the level's host result
# is a task result, so the next level's task -- on a device processor -- has
# Datadeps move it back to the device, while its sibling operand arrives as a
# fresh host densification. `cat` then takes its output type from the first
# operand and fills it element by element from the other, so a host/device pair
# is exactly the scalar-indexing error the densification was meant to avoid,
# just one level up. It only appears with enough tiles to need a second cat
# level. The host round trip this costs is bounded by `collect`'s own transfer
# (which moves every tile to the host regardless).
_collect_cat_tile(x) = x
_collect_cat_tile(x::AbstractArray) =
    value_memory_space(x) isa CPURAMMemorySpace ? x : Adapt.adapt(Array, x)
_collect_cat(concat, dims::Int, xs...) = concat(map(_collect_cat_tile, xs)...; dims)

# Finalize a gathered DArray to a dense `Array{T,N}`. Sparse tile cats may yield
# a `DSparseArray` / `SparseMatrixCSC`, and `Base.collect` does not densify those.
# A fully-reduced single chunk is a bare scalar (e.g. `sum` over one partition);
# wrap it as a 1×1×… `Array{T,N}` rather than `Array{T,N}(scalar)`, which has
# no such constructor.
_collect_dense(::Type{T}, ::Val{N}, x::Array{T,N}) where {T,N} = x
_collect_dense(::Type{T}, ::Val{N}, x::AbstractArray) where {T,N} = Array{T,N}(x)
_collect_dense(::Type{T}, ::Val{N}, x) where {T,N} =
    fill(convert(T, x), ntuple(_ -> 1, Val(N)))

function Base.collect(d::DArray{T,N}; tree=true, copyto=false) where {T,N}
    a = fetch(d)
    if isempty(d.chunks)
        return Array{eltype(d)}(undef, size(d)...)
    end

    if ndims(d) == 0
        return fetch(a.chunks[1])
    end

    if copyto
        C = Array{T,N}(undef, size(a))
        DC = view(C, Blocks(size(a)...))
        copyto!(DC, a)
        return C
    end

    concat = d.concat
    if uniform_execution()
        return _collect_uniform(current_acceleration(), a)
    end
    # Default dense concatenation has a known rectangular result. Copy each
    # finished host tile into that result once rather than allocating every
    # level of a concatenation tree. Keep MPI's uniform gather protocol and
    # custom/structured concatenation on their existing paths.
    if concat === cat && all(c -> _collect_is_dense_tile(c, Val(N)), a.chunks)
        return _collect_dense_tiles(a)
    end
    # Distributed: fetch chunks directly and concat in-process. This avoids
    # routing chunk data through datadeps aliasing, which requires an
    # aliasing-resolvable (e.g. isbits) element type.
    #
    # Sparse tiles (`DSparseArray`) are unwrapped to host storage before `cat`:
    # GPU sparse types (CuSparse/ROCSparse/DeviceSparseMatrixCSC) disallow the
    # scalar indexing that generic `cat` would use. Dense GPU tiles are brought
    # to host too: tiles may live on different devices (with no peer access),
    # which a device-side `cat` cannot combine, and the result is a host
    # `Array` regardless.
    dimcatfuncs = [(x...) -> concat(x..., dims=i) for i in 1:N]
    tiles = asyncmap(_collect_host_tile, a.chunks)
    return _collect_dense(T, Val(N), treereduce_nd(dimcatfuncs, tiles))
end

_collect_uniform(::Acceleration, a::DArray) = _collect_uniform_tree(a)

function _collect_uniform_tree(a::DArray{T,N}) where {T,N}
    # Generic SPMD fallback: keep custom concatenation and structured tiles
    # in the rank-uniform task graph. Accelerations may specialize dense gather.
    concat = a.concat
    spawn_catfuncs = ntuple(Val(N)) do i
        (args...) -> Dagger.@spawn _collect_cat(concat, i, map(In, args)...)
    end
    result = Dagger.spawn_datadeps() do
        treereduce_nd(spawn_catfuncs, a.chunks)
    end
    return _collect_dense(T, Val(N), fetch(result))
end

_collect_is_dense_tile(c, ::Val{N}) where {N} = c isa DenseArray{<:Any,N}
_collect_is_dense_tile(c::Union{Chunk,DTask,Thunk}, ::Val{N}) where {N} =
    chunktype(c) <: DenseArray{<:Any,N}

function _collect_dense_tiles(a::DArray{T,N}) where {T,N}
    result = Array{T,N}(undef, size(a))
    for i in eachindex(a.chunks, a.subdomains)
        tile = _collect_host_tile(a.chunks[i])
        ranges = indexes(project(domain(a), a.subdomains[i]))
        copyto!(view(result, ranges...), tile)
    end
    return result
end

# Host copy of a finished tile for `collect`'s in-process `cat`. GPU `execute!`
# does not synchronize, so a tile's kernels may still be running on Dagger's
# stream for that device. The caller's stream is a different one, and only
# some array libraries synchronize the previous owner when another stream
# touches a buffer (oneAPI does not). Wait on the tile's own processor and copy
# under its context instead, on the owner: the synchronization has to happen
# where the stream lives, and a host copy is also cheaper to send.
_collect_host_tile(t::DTask) = _collect_host_tile(fetch(t; raw=true))
function _collect_host_tile(chunk::Chunk)
    owner = root_worker_id(chunk)
    owner == myid() && return _collect_host_tile_local(chunk)
    return remotecall_fetch(_collect_host_tile_local, owner, chunk)
end
# Chunks may also hold plain values (e.g. `sort`'s result tiles)
_collect_host_tile(x) = _collect_host_tile_value(x)
function _collect_host_tile_local(chunk::Chunk)
    proc = chunk.processor
    x = fetch(chunk)
    x isa DSparseArray || x isa GPUArraysCore.AbstractGPUArray || return x
    gpu_synchronize(proc)
    return with_context(() -> _collect_host_tile_value(x), proc)
end
_collect_host_tile_value(x) =
    x isa DSparseArray ? _sparse_collect(x.mat) :
    x isa GPUArraysCore.AbstractGPUArray ? Array(x) : x

Array{T,N}(A::DArray{S,N}) where {T,N,S} = convert(Array{T,N}, collect(A))

Base.wait(A::DArray) = foreach(wait, A.chunks)

### show

# Keep compact output (array summaries, etc.) readable by eliding the chunks
# and subdomains container params, which are long and rarely what the reader
# wants. Non-compact output prints every param, so `DArray` types remain fully
# introspectable at the REPL and in error messages.
function Base.show(io::IO, TT::Type{<:DArray{T,N,B,F}}) where {T,N,B,F}
    if get(io, :compact, false)
        print(io, "DArray{$T,$N,$B,$F,…}")
    else
        invoke(show, Tuple{IO,Type}, io, TT)
    end
end

#= FIXME
@static if isdefined(Base, :AnnotatedString)
    # FIXME: Import StyledStrings
    struct ColorElement{T}
        color::Symbol
        value::T
    end
    function Base.show(io::IO, ::MIME"text/plain", x::ColorElement)
        print(io, styled"{(foreground=$(x.color)):$(x.value)}")
    end
else
=#
    struct ColorElement{T}
        color::Symbol
        value::Union{Some{T},Nothing}
    end
    function Base.show(io::IO, ::MIME"text/plain", x::ColorElement)
        if x.value !== nothing
            printstyled(io, something(x.value); color=x.color)
        else
            printstyled(io, "..."; color=x.color)
        end
    end
    Base.alignment(io::IO, x::ColorElement) =
        Base.alignment(io, something(x.value, "..."))
#end
Base.show(io::IO, x::ColorElement) = show(io, MIME("text/plain"), x)
struct ColorArray{T,N} <: DenseArray{T,N}
    A::DArray{T,N}
    color_map::Vector{Symbol}
    seen_values::Dict{NTuple{N,Int},Union{Some{T},Nothing}}
    function ColorArray(A::DArray{T,N}) where {T,N}
        colors = [:red, :green, :yellow, :blue, :magenta, :cyan]
        color_map = [colors[mod1(idx, length(colors))] for idx in 1:length(A.chunks)]
        return new{T,N}(A, color_map, Dict{NTuple{N,Int},Union{Some{T},Nothing}}())
    end
end
Base.size(A::ColorArray) = size(A.A)
Base.getindex(A::ColorArray, idx::Integer) = getindex(A, (idx,))
Base.getindex(A::ColorArray, idxs::Integer...) = getindex(A, (idxs...,))
function Base.getindex(A::ColorArray{T,N}, idxs::NTuple{N,Int}) where {T,N}
    sd_idx_tuple, _ = partition_for(A.A, idxs)
    sd_idx = CartesianIndex(sd_idx_tuple)
    sd_idx_linear = LinearIndices(A.A.chunks)[sd_idx]
    if !haskey(A.seen_values, idxs)
        chunk = A.A.chunks[sd_idx]
        if chunk isa Chunk || isready(chunk)
            value = A.seen_values[idxs] = allowscalar() do
                Some(getindex(A.A, idxs))
            end
        else
            # Show a placeholder instead
            value = A.seen_values[idxs] = nothing
        end
    else
        value = A.seen_values[idxs]
    end
    if value !== nothing
        color = A.color_map[sd_idx_linear]
    else
        color = :light_black
    end
    return ColorElement{T}(color, value)
end
function Base.getindex(A::ColorArray{T,N}, idxs::Dims{S}) where {T,N,S}
    if S > N
        if all(idxs[(N+1):end] .== 1)
            return getindex(A, idxs[1:N])
        else
            throw(BoundsError(A, idxs))
        end
    elseif S < N
        throw(BoundsError(A, idxs))
    end
end
function Base.show(io::IO, ::MIME"text/plain", A::DArray{T,N}) where {T,N}
    if N == 1
        write(io, "$(length(A))-element ")
        write(io, string(DVector{T}))
    elseif N == 2
        write(io, "$(join(size(A), 'x')) ")
        write(io, string(DMatrix{T}))
    elseif N == 0
        write(io, "0-dimensional ")
        write(io, "DArray{$T, $N}")
    else
        write(io, "$(join(size(A), 'x')) ")
        write(io, "DArray{$T, $N}")
    end
    nparts = N > 0 ? size(A.chunks) : 1
    partsize = N > 0 ? A.partitioning.blocksize : 1
    write(io, " with $(join(nparts, 'x')) partitions of size $(join(partsize, 'x')):")
    pct_complete = 100 * (sum(c->c isa Chunk ? true : isready(c), A.chunks) / length(A.chunks))
    if pct_complete < 100
        println(io)
        printstyled(io, "~$(round(Int, pct_complete))% completed"; color=:yellow)
    end
    println(io)
    # FIXME: with_index_caching(1) do
        Base.print_array(IOContext(io, :compact=>true), ColorArray(A))
    # end
end

function (==)(x::ArrayOp, y::ArrayOp)
    x === y || reduce((a,b)->a&&b, map(==, x, y))
end

function Base.hash(x::ArrayOp, i::UInt)
    7*objectid(x)-2
end

function Base.isequal(x::ArrayOp, y::ArrayOp)
    x === y
end

aliasing(x::DArray) =
    throw(ConcurrencyViolationError("DArray aliasing may be mixed and unstable"))
memory_space(x::DArray) =
    throw(ConcurrencyViolationError("DArray memory spaces may be mixed and unstable"))

function Base.similar(D::DArray{T,N} where T, ::Type{S}, dims::Dims{N}) where {S,N}
    # Allocate independently of `D`'s tiles. Tying result allocation to the
    # source chunks (`similar(chunk, ...)`) looks like a convenient way to
    # preserve tile backend, but it is a false data-dependency: every `A * A`
    # then fetches `A` into the allocation tasks, and those tasks have no
    # concrete `return_type`. That is a 2× hit on the small dense GEMM bench.
    # `allocate_tiled` keeps sparse tiles sparse (and `DArray(undef)` still
    # goes through `AllocateUndef`, which GPU processors override).
    return allocate_tiled(darray_tiletype(D), S, D.partitioning, dims)
end
Base.similar(D::DArray{T,N1} where T, ::Type{S}, dims::Dims{N2}) where {S,N1,N2} =
    DArray{S,N2}(undef, auto_blocks(dims), dims)

Base.copy(x::DArray{T,N,B,F}) where {T,N,B,F} =
    map(identity, x)::DArray{T,N,B,F}

# Because OrdinaryDiffEq uses `Base.promote_op(/, ::DArray, ::Real)`
Base.:(/)(x::DArray{T,N,B,F}, y::U) where {T<:Real,U<:Real,N,B,F} =
    (x ./ y)::DArray{Base.promote_op(/, T, U),N,B,F}

function group_indices(cumlength, idxs,at=1, acc=Any[])
    at > length(idxs) && return acc
    f = idxs[at]
    fidx = searchsortedfirst(cumlength, f)
    current_block = (get(cumlength, fidx-1,0)+1):cumlength[fidx]
    start_at = at
    end_at = at
    for i=(at+1):length(idxs)
        if idxs[i] in current_block
            end_at += 1
            at += 1
        else
            break
        end
    end
    push!(acc, fidx=>idxs[start_at:end_at])
    group_indices(cumlength, idxs, at+1, acc)
end

function group_indices(cumlength, idx::Int)
    group_indices(cumlength, [idx])
end

function group_indices(cumlength, idxs::AbstractRange)
    f = searchsortedfirst(cumlength, first(idxs))
    l = searchsortedfirst(cumlength, last(idxs))
    out = cumlength[f:l]
    isempty(out) && return []
    out[end] = last(idxs)
    map(=>, f:l, map(UnitRange, vcat(first(idxs), out[1:end-1].+1), out))
end

_cumsum(x::AbstractArray) = length(x) == 0 ? Int[] : cumsum(x)
function lookup_parts(A::DArray, ps::AbstractArray, subdmns::DomainBlocks{N}, d::ArrayDomain{N}) where N
    groups = map(group_indices, subdmns.cumlength, indexes(d))
    sz = map(length, groups)
    pieces = Array{Any}(undef, sz)
    for i = CartesianIndices(sz)
        idx_and_dmn = map(getindex, groups, i.I)
        idx = map(x->x[1], idx_and_dmn)
        dmn = ArrayDomain(map(x->x[2], idx_and_dmn))
        pieces[i] = Dagger.@spawn getindex(ps[idx...], project(subdmns[idx...], dmn))
    end
    out_cumlength = map(g->_cumsum(map(x->length(x[2]), g)), groups)
    out_dmn = DomainBlocks(ntuple(x->1,Val(N)), out_cumlength)
    return pieces, out_dmn
end
function lookup_parts(A::DArray, ps::AbstractArray, subdmns::DomainBlocks{N}, d::ArrayDomain{S}) where {N,S}
    if S != 1
        throw(BoundsError(A, d.indexes))
    end
    inds = CartesianIndices(A)[d.indexes...]
    new_d = ntuple(i->first(inds).I[i]:last(inds).I[i], N)
    return lookup_parts(A, ps, subdmns, ArrayDomain(new_d))
end

"""
    Base.fetch(c::DArray)

If a `DArray` tree has a `DTask` in it, `fetch` each one (as a `Chunk`,
without moving its data) and return a new `DArray` with all partitions
resolved to `Chunk`s.
"""
function Base.fetch(c::DArray{T}) where T
    thunks = chunks(c)
    if any(istask, thunks)
        dmn = domain(c)
        dmnchunks = domainchunks(c)
        new_chunks = similar(thunks, Any)
        for idx in eachindex(thunks)
            part = thunks[idx]
            new_chunks[idx] = istask(part) ? fetch(part; raw=true) : part
        end
        return DArray(T, dmn, dmnchunks, new_chunks, c.partitioning, c.concat)
    else
        return c
    end
end

Base.@deprecate_binding Cat DArray
Base.@deprecate_binding ComputedArray DArray

struct Distribute{T,N,B<:AbstractBlocks} <: ArrayOp{T, N}
    domainchunks
    partitioning::B
    data::AbstractArray{T,N}
    procgrid::Union{AbstractProcGrid{N}, Nothing}
end

size(x::Distribute) = size(domain(x.data))

Base.@deprecate BlockPartition Blocks


Distribute(p::Blocks, data::AbstractArray, procgrid::Union{AbstractProcGrid,AbstractArray{<:Processor},Nothing} = nothing) =
    Distribute(partition(p, domain(data)), p, data, normalize_procgrid(procgrid))

function Distribute(domainchunks::DomainBlocks{N}, data::AbstractArray{T,N}, procgrid::Union{AbstractProcGrid{N},AbstractArray{<:Processor, N},Nothing} = nothing) where {T,N}
    p = Blocks(ntuple(i->first(domainchunks.cumlength[i]), N))
    Distribute(domainchunks, p, data, normalize_procgrid(procgrid))
end

function Distribute(data::AbstractArray{T,N}, procgrid::Union{AbstractProcGrid{N},AbstractArray{<:Processor, N},Nothing} = nothing) where {T,N}
    nprocs = sum(w->length(get_processors(OSProc(w))),procs())
    p = Blocks(ntuple(i->max(cld(size(data, i), nprocs), 1), N))
    return Distribute(partition(p, domain(data)), p, data, normalize_procgrid(procgrid))
end

function stage(ctx::Context, d::Distribute)
    if isa(d.data, ArrayOp)
        # distributing a distributed array
        x = stage(ctx, d.data)
        if d.domainchunks == domainchunks(x)
            return x # already properly distributed
        end
        Nd = ndims(x)
        T = eltype(d.data)
        concat = x.concat
        cs = map(CartesianIndices(d.domainchunks)) do I
            idx = d.domainchunks[I]
            chunks = stage(ctx, x[idx]).chunks
            shape = size(chunks)
            scope = procgrid_scope(d.procgrid, I)
            options = Options(compute_scope=scope)
            t = Dagger.spawn(options, shape, chunks...) do shape, parts...
                if prod(shape) == 0
                    return Array{T}(undef, shape)
                end
                dimcatfuncs = [(x...) -> concat(x..., dims=i) for i in 1:length(shape)]
                ps = reshape(Any[parts...], shape)
                collect(treereduce_nd(dimcatfuncs, ps))
            end
            note_chunk_placement!(current_acceleration(), t, scope)
            t
        end
        cs = post_stage_array_chunks!(current_acceleration(), cs, T, Nd)
    else
        T = eltype(d.data)
        cs = emit_chunk_tasks!(d.domainchunks, d.procgrid, T,
            (scope, I, i) -> begin
            c = d.domainchunks[I]
            Dagger.@spawn compute_scope=scope maybe_wrap_tile(d.data[c])
        end)
    end
    return DArray(eltype(d.data),
                  domain(d.data),
                  d.domainchunks,
                  cs,
                  d.partitioning)
end

"""
    AutoBlocks

Automatically determines the size and number of blocks for a distributed array.
This may construct any kind of `Dagger.AbstractBlocks` partitioning.
"""
struct AutoBlocks end
function auto_blocks(dims::Dims{N}) where N
    # TODO: Allow other partitioning schemes
    np = num_processors()
    p = N > 0 ? cld(dims[end], np) : 1
    return Blocks(ntuple(i->i == N ? p : dims[i], N))
end
auto_blocks(A::AbstractArray{T,N}) where {T,N} = auto_blocks(size(A))

distribute(A::AbstractArray, assignment::AssignmentType = :arbitrary) = distribute(A, AutoBlocks(), assignment)
function distribute(A::AbstractArray{T,N}, dist::Blocks{N}, assignment::AssignmentType{N} = :arbitrary) where {T,N}
    procgrid = build_procgrid(assignment, size(A), dist.blocksize, current_acceleration())
    return _to_darray(Distribute(dist, A, procgrid))
end

distribute(A::AbstractArray, ::AutoBlocks, assignment::AssignmentType = :arbitrary) = distribute(A, auto_blocks(A), assignment)
function distribute(x::AbstractArray{T,N}, n::NTuple{N}, assignment::AssignmentType{N} = :arbitrary) where {T,N}
    p = map((d, dn)->ceil(Int, d / dn), size(x), n)
    distribute(x, Blocks(p), assignment)
end
distribute(x::AbstractVector, n::Int, assignment::AssignmentType{1} = :arbitrary) = distribute(x, (n,), assignment)


DVector(A::AbstractVector{T}, part::Blocks{1}, assignment::AssignmentType{1} = :arbitrary) where T = distribute(A, part, assignment)
DMatrix(A::AbstractMatrix{T}, part::Blocks{2}, assignment::AssignmentType{2} = :arbitrary) where T = distribute(A, part, assignment)
DArray(A::AbstractArray{T,N}, part::Blocks{N}, assignment::AssignmentType{N} = :arbitrary) where {T,N} = distribute(A, part, assignment)

DVector(A::AbstractVector{T}, assignment::AssignmentType{1} = :arbitrary) where T = DVector(A, AutoBlocks(), assignment)
DMatrix(A::AbstractMatrix{T}, assignment::AssignmentType{2} = :arbitrary) where T = DMatrix(A, AutoBlocks(), assignment)
DArray(A::AbstractArray, assignment::AssignmentType = :arbitrary) = DArray(A, AutoBlocks(), assignment)

DVector(A::AbstractVector{T}, ::AutoBlocks, assignment::AssignmentType{1} = :arbitrary) where T = DVector(A, auto_blocks(A), assignment)
DMatrix(A::AbstractMatrix{T}, ::AutoBlocks, assignment::AssignmentType{2} = :arbitrary) where T = DMatrix(A, auto_blocks(A), assignment)
DArray(A::AbstractArray, ::AutoBlocks, assignment::AssignmentType = :arbitrary) = DArray(A, auto_blocks(A), assignment)

struct AllocateUndef{S} end
(::AllocateUndef{S})(T, dims::Dims{N}) where {S,N} = Array{S,N}(undef, dims)
function DArray{T,N}(::UndefInitializer, dist::Blocks{N}, dims::NTuple{N,Int}; assignment::AssignmentType{N} = :arbitrary) where {T,N}
    domain = ArrayDomain(map(x->1:x, dims))
    subdomains = partition(dist, domain)
    a = AllocateArray(T, AllocateUndef{T}(), false, domain, subdomains, dist, assignment)
    return _to_darray(a)
end
DArray{T,N}(::UndefInitializer, dist::Blocks{N}, dims::Vararg{Int,N}; assignment::AssignmentType{N} = :arbitrary) where {T,N} =
    DArray{T,N}(undef, dist, (dims...,); assignment)
DArray{T,N}(::UndefInitializer, dims::NTuple{N,Int}; assignment::AssignmentType{N} = :arbitrary) where {T,N}  =
    DArray{T,N}(undef, auto_blocks(dims), dims; assignment)
DArray{T,N}(::UndefInitializer, dims::Vararg{Int,N}; assignment::AssignmentType{N} = :arbitrary) where {T,N} =
    DArray{T,N}(undef, auto_blocks((dims...,)), (dims...,); assignment)

DArray{T}(::UndefInitializer, dist::Blocks{N}, dims::NTuple{N,Int}; assignment::AssignmentType{N} = :arbitrary) where {T,N} =
    DArray{T,N}(undef, dist, dims; assignment)
DArray{T}(::UndefInitializer, dist::Blocks{N}, dims::Vararg{Int,N}; assignment::AssignmentType{N} = :arbitrary) where {T,N} =
    DArray{T,N}(undef, dist, (dims...,); assignment)
DArray{T}(::UndefInitializer, dims::NTuple{N,Int}; assignment::AssignmentType{N} = :arbitrary) where {T,N}  =
    DArray{T,N}(undef, auto_blocks(dims), dims; assignment)
DArray{T}(::UndefInitializer, dims::Vararg{Int,N}; assignment::AssignmentType{N} = :arbitrary) where {T,N} =
    DArray{T,N}(undef, auto_blocks((dims...,)), (dims...,); assignment)

# Generic array code often allocates as `typeof(x)(undef, dims)` (e.g. Krylov's
# `S = ktypeof(b)` workspaces). A `DArray`'s type parameters record only *that*
# it is `Blocks`-partitioned, not the block size, so there is nothing to recover
# from `S` and these fall back to `auto_blocks` -- the same choice the
# element-type-only constructors above make. The result may therefore be
# partitioned differently from the array `S` was taken from; that is correct but
# costs a repartition on each op that mixes them, so prefer `similar` where the
# prototype is in hand.
DArray{T,N,B,F,C,D}(::UndefInitializer, dims::NTuple{N,Int}; assignment::AssignmentType{N} = :arbitrary) where {T,N,B<:Blocks{N},F,C,D} =
    DArray{T,N}(undef, auto_blocks(dims), dims; assignment)
DArray{T,N,B,F,C,D}(::UndefInitializer, dims::Vararg{Int,N}; assignment::AssignmentType{N} = :arbitrary) where {T,N,B<:Blocks{N},F,C,D} =
    DArray{T,N}(undef, auto_blocks((dims...,)), (dims...,); assignment)

function DArray(A::WrappedDArray{T}; assignment::AssignmentType = :arbitrary) where T
    B = DArray{T}(undef, size(A); assignment)
    copyto!(B, A)
    return B
end

function Base.:(==)(x::ArrayOp{T,N}, y::AbstractArray{S,N}) where {T,S,N}
    collect(x) == y
end

function Base.:(==)(x::AbstractArray{T,N}, y::ArrayOp{S,N}) where {T,S,N}
    return collect(x) == y
end

function logs_annotate!(ctx::Context, A::DArray, name::Union{String,Symbol})
    for (idx, chunk) in enumerate(A.chunks)
        sd = A.subdomains[idx]
        Dagger.logs_annotate!(ctx, chunk, name*'['*join(sd.indexes, ',')*']')
    end
end

# TODO: Allow `f` to return proc
mapchunk(f, chunk) = tochunk(f(poolget(chunk.handle)))
function mapchunks(f, d::DArray{T,N,F}) where {T,N,F}
    chunks = map(d.chunks) do chunk
        owner = root_worker_id(chunk.processor)
        remotecall_fetch(mapchunk, owner, f, chunk)
    end
    DArray{T,N,F}(d.domain, d.subdomains, chunks, d.concat)
end
