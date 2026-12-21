#### Map

struct Map{T,N} <: ArrayOp{T,N}
    f::Function
    inputs::Tuple
end
size(x::Map) = size(x.inputs[1])

Map(f, inputs::Tuple) = Map{Any, ndims(inputs[1])}(f, inputs)

function stage(ctx::Context, node::Map)
    inputs = Any[stage(ctx, n) for n in node.inputs]
    primary = inputs[1] # all others will align to this
    domains = domainchunks(primary)
    thunks = similar(domains, DTask)
    partitioning = primary.partitioning
    concat = primary.concat
    f = node.f
    if uniform_execution()
        # Under uniform (MPI) execution, spawn per-chunk datadeps tasks: wrap
        # each chunk in In(...), not the whole chunks(::DArray) array. The plain
        # `@spawn` path below issues a concurrent `execute!` status-broadcast wave
        # that deadlocks under MPI. Datadeps serializes those moves safely.
        Dagger.spawn_datadeps() do
            for i in eachindex(domains)
                inps = ntuple(j -> In(chunks(inputs[j])[i]), length(inputs))
                thunks[i] = Dagger.spawn(map, f, inps...)
            end
        end
    else
        # Non-uniform (e.g. Distributed) execution: spawn directly, without
        # datadeps. This avoids forcing datadeps aliasing analysis on the chunk
        # element type, which is unsupported for non-isbits eltypes.
        for i in eachindex(domains)
            inps = map(x->chunks(x)[i], inputs)
            thunks[i] = Dagger.@spawn map(f, inps...)
        end
    end
    RT = Base.promote_op(node.f, map(eltype, node.inputs)...)
    return DArray(RT, domain(primary), domainchunks(primary), thunks, partitioning, concat)
end

Base.map(f, x::DArray, xs::DArray...) = _to_darray(Map(f, (x, xs...)))

#### MapReduce

struct MapReduce{T,N} <: ArrayOp{T,N}
    f::Function
    op_inner::Union{Function,Nothing}
    op_outer::Function
    input::DArray
    dims::Union{Tuple,Nothing}
    init
end
function MapReduce(f, op_inner, op_outer, input::DArray{T,N}, dims, init) where {T,N}
    # `op_outer` combines the values `f` produces, not the input elements
    T_f = _mapped_type(f, op_inner, T)
    if !(init isa Base._InitialValue)
        # ... starting from `init`, which may widen them
        T_init = Base._return_type(op_outer, Tuple{typeof(init), T_f})
        T_init === Union{} || (T_f = T_init)
    end
    T_new = Base._return_type(op_outer, Tuple{T_f, T_f})
    if T_new === Union{}
        T_new = Any
    end
    _dims = dims === nothing ? ntuple(identity, N) : Tuple(dims)
    N_new = N - length(_dims)
    return MapReduce{T_new,N_new}(f, op_inner, op_outer, input, dims, init)
end

_mapped_type(f, op_inner, ::Type{T}) where T = Base._return_type(f, Tuple{T})

# `Base._InitialValue` only means "no `init`" to `Base`'s own reductions. GPU
# arrays take it for the initial value, so leave `init` out instead.
_reduce_kwargs(dims, init) = init isa Base._InitialValue ? (; dims) : (; dims, init)

function stage(ctx::Context, r::MapReduce{T,N}) where {T,N}
    inp = stage(ctx, r.input)

    # Reduce partitions individually
    dims = r.dims === nothing ? Colon() : r.dims
    kwargs = _reduce_kwargs(dims, r.init)
    reduced_parts = map(chunks(inp)) do part
        if r.op_inner !== nothing
            Dagger.@spawn r.op_inner(r.f, part; kwargs...)
        else
            Dagger.@spawn mapreduce(r.f, r.op_outer, part; kwargs...)
        end
    end

    # Tree-reduce intermediate reductions
    dims_materialized = dims === Colon() ? ntuple(identity, ndims(inp)) : dims
    function to_array(x, N)
        A = Array{typeof(x),N}(undef, ntuple(i->1, N))
        A[1] = x
        return A
    end
    to_array(x::AbstractArray, N) = x
    function treered_f(op, x, y, N)
        value = op.(x, y)
        return to_array(value, N)
    end
    thunks = treereducedim(reduced_parts, dims_materialized) do x, y
        Dagger.@spawn treered_f(r.op_outer, x, y, length(dims_materialized))
    end

    c = domainchunks(inp)
    colons = Any[Colon() for x in size(c)]
    nd = ndims(domain(inp))
    colons[[Iterators.filter(d->d<=nd, dims_materialized)...]] .= 1
    dmn = c[colons...]
    d = reduce(domain(inp); dims=dims_materialized)
    ds = reduce(domainchunks(inp); dims=dims_materialized)
    return DArray(T, d, ds, thunks, inp.partitioning, inp.concat)
end

# Async reduction
_mapreduce_maybesync(f, op_inner, op_outer, x, dims::Int, init) =
    _to_darray(MapReduce(f, op_inner, op_outer, x, (dims,), init))
_mapreduce_maybesync(f, op_inner, op_outer, x, dims::Tuple, init) =
    _to_darray(MapReduce(f, op_inner, op_outer, x, dims, init))
# Sync reduction
_mapreduce_maybesync(f, op_inner, op_outer, x, ::Colon, init) =
    _mapreduce_maybesync(f, op_inner, op_outer, x, nothing, init)
function _mapreduce_maybesync(f, op_inner, op_outer, x::DArray{T,N}, dims::Nothing, init) where {T,N}
    Dx = _to_darray(MapReduce(f, op_inner, op_outer, x, dims, init))
    return only(collect(Dx))
end

function Base.size(r::MapReduce)
    sz = size(r.input)
    ntuple(length(sz)) do i
        if i in r.dims
            1
        else
            sz[i]
        end
    end
end

function Base.reduce(dom::ArrayDomain; dims)
    if dims isa Int
        ArrayDomain(setindex(indexes(dom), dims, 1:1))
    else
        reduce((a,d)->reduce(a,dims=d), dims, init=dom)
    end
end

#### High-Level MapReduce

import Statistics: mean, var, std

Base.mapreduce(f::Function, op::Function, x::DArray; dims=nothing, init=Base._InitialValue()) =
    _mapreduce_maybesync(f, nothing, op, x, dims, init)

Base.sum(x::DArray; dims=nothing, init=Base._InitialValue()) =
    sum(identity, x; dims, init)
Base.sum(f::Function, x::DArray; dims=nothing, init=Base._InitialValue()) =
    _mapreduce_maybesync(f, sum, Base.add_sum, x, dims, init)

Base.prod(x::DArray; dims=nothing, init=Base._InitialValue()) =
    prod(identity, x; dims, init)
Base.prod(f::Function, x::DArray; dims=nothing, init=Base._InitialValue()) =
    _mapreduce_maybesync(f, prod, Base.mul_prod, x, dims, init)

Base.extrema(x::DArray; dims=nothing, init=Base._InitialValue()) =
    extrema(identity, x; dims, init)
function Base.extrema(f::Function, x::DArray; dims=nothing, init=Base._InitialValue())
    if length(x) == 0
        if init == Base._InitialValue()
            # Throws an appropriate error
            Base.reduce_empty(extrema, eltype(x))
        else
            return init
        end
    end
    result = _mapreduce_maybesync(f, _extrema_inner, _extrema_outer, x, dims, init)
    return map(x->(x.min, x.max), result)
end
# We need a custom type because the `Tuple` return type of `extrema` should
# really act as a `Number`
struct Extrema{T} <: Number
    min::T
    max::T
end
Extrema(minmax::NTuple{2,T}) where T = Extrema{T}(minmax[1], minmax[2])
function _extrema_inner(f, X; dims, init=Base._InitialValue())
    result = extrema(f, X; _reduce_kwargs(dims, init)...)
    if dims === Colon()
        return Extrema(result)
    else
        return map(Extrema, result)
    end
end
_extrema_outer(x::Extrema, y::Extrema) =
    Extrema(min(x.min, y.min), max(x.max, y.max))
_mapped_type(f, ::typeof(_extrema_inner), ::Type{T}) where T =
    Extrema{Base._return_type(f, Tuple{T})}

# Built from `sum`, so these run wherever `sum` does (GPU partitions included)
mean(x::DArray; dims=nothing) = mean(identity, x; dims)
function mean(f::Function, x::DArray; dims=nothing)
    n = dims isa Union{Nothing,Colon} ? length(x) : prod(d->size(x, d), dims)
    return map(s->s / n, sum(f, x; dims))
end

var(x::DArray; dims=nothing) = var(identity, x; dims)
function var(f::Function, x::DArray; dims=nothing)
    n = dims isa Union{Nothing,Colon} ? length(x) : prod(d->size(x, d), dims)
    m = mean(f, x; dims)
    # A scalar mean needs no temporary; per-slice means broadcast against `x`
    ss = dims isa Union{Nothing,Colon} ? sum(y->abs2(f(y) - m), x) : sum(abs2, f.(x) .- m; dims)
    return map(s->s / (n - 1), ss)
end

std(x::DArray; dims=nothing) = std(identity, x; dims)
std(f::Function, x::DArray; dims=nothing) =
    map(sqrt, var(f, x; dims))

#### Accumulate

# `Base`'s fallback scans element by element, which `getindex(::DArray, ...)`
# cannot do. Scan each partition on its own instead, then combine the running
# last slice of the partitions before it along `dims` into it. Like `reduce`,
# this assumes `op` is associative.
function _accumulate_part(op, x, RT, dims, kw)
    part = _widen(x, RT)
    # Some array backends default generic accumulate to a zero initializer,
    # including for multiplication. Their native product scan supplies the
    # correct operation-specific initialization. An explicit init still belongs
    # to the first partition; later partitions use the ordinary product scan.
    if op === Base.mul_prod && isempty(kw)
        return cumprod(part; dims)
    end
    return accumulate(op, part; dims, kw...)
end
# Only the first partition along `dims` starts from `init`. When `init` widens
# the eltype, the others would scan in the narrower one and could overflow or
# lose precision before the carry reaches them, so widen the partitions first.
function _widen(x, ::Type{RT}) where RT
    T = eltype(x)
    widen = T <: Number && T !== RT && isconcretetype(RT) && promote_type(T, RT) === RT
    return widen ? RT.(x) : x
end
_add_carry(op, carry, x) = op.(carry, x)
function _next_carry(op, carry, x, dims)
    n = size(x, dims)
    slice = selectdim(x, dims, n:n)
    return carry === nothing ? copy(slice) : op.(carry, slice)
end

function Base.accumulate(op, A::DArray; dims::Union{Nothing,Integer}=nothing, kw...)
    if dims === nothing
        # Without `dims`, `Base` scans any other array in linear order
        ndims(A) == 1 || return invoke(accumulate, Tuple{Any,Any}, op, A; kw...)
        return accumulate(op, A; dims=1, kw...)
    end
    dims > 0 || throw(ArgumentError("dims must be a positive integer"))
    isempty(kw) || keys(kw) === (:init,) ||
        throw(ArgumentError("accumulate does not support the keyword arguments $(setdiff(keys(kw), (:init,)))"))
    return _accumulate(op, A, Int(dims), values(kw))
end

function _accumulate(op, A::DArray{T,N}, dims::Int, kw::NamedTuple) where {T,N}
    # The eltype `Base` gives for a plain array
    RT = eltype(Base.promote_op(x -> accumulate(op, x; dims, kw...), Array{T,N}))

    parts = chunks(A)
    thunks = similar(parts, DTask)
    carries = similar(parts, DTask)
    prev = CartesianIndex(ntuple(d -> Int(d == dims), N))
    for I in CartesianIndices(parts)
        k = dims <= N ? I[dims] : 1
        scanned = Dagger.@spawn _accumulate_part(op, parts[I], RT, dims, k == 1 ? kw : (;))
        carry = k == 1 ? nothing : carries[I - prev]
        thunks[I] = k == 1 ? scanned : Dagger.@spawn _add_carry(op, carry, scanned)
        if k < size(parts, dims)
            carries[I] = Dagger.@spawn _next_carry(op, carry, scanned, dims)
        end
    end
    return DArray(RT, domain(A), domainchunks(A), thunks, A.partitioning, A.concat)
end

Base.cumsum(A::DArray; dims::Integer) = accumulate(Base.add_sum, A; dims)
Base.cumsum(A::DVector) = cumsum(A; dims=1)
Base.cumprod(A::DArray; dims::Integer) = accumulate(Base.mul_prod, A; dims)
Base.cumprod(A::DVector) = cumprod(A; dims=1)

# `Base` searches a whole array with an elementwise loop, which scalar-indexes a
# `DArray`. Search each partition locally instead, then map the hits back to
# indices of the whole array. A partition is a block of the array, so its own
# column-major order agrees with the array's, and `CartesianIndex`es compare in
# that same order.
function _global_index(A::DArray, i, local_idx)
    offset = first.(indexes(A.subdomains[i])) .- 1
    return CartesianIndex(offset .+ Tuple(local_idx))
end
_array_index(A::DArray, idx::CartesianIndex) = ndims(A) == 1 ? only(Tuple(idx)) : idx

# `pick` is `first` for `findfirst` and `last` for `findlast`. (`minimum` and
# `maximum` would be wrong: they take the elementwise extremes of the indices.)
function _findfirstlast(find, pick, A::DArray, f...)
    # An empty array has no partitions; let `Base` give its usual answer
    isempty(A) && return find(f..., Array{eltype(A)}(undef, size(A)))
    parts = [Dagger.@spawn find(f..., c) for c in A.chunks]
    hits = CartesianIndex{ndims(A)}[]
    for i in eachindex(parts)
        local_idx = fetch(parts[i])
        local_idx === nothing || push!(hits, _global_index(A, i, local_idx))
    end
    return isempty(hits) ? nothing : _array_index(A, pick(sort!(hits)))
end
Base.findfirst(A::DArray) = _findfirstlast(findfirst, first, A)
Base.findfirst(f::Function, A::DArray) = _findfirstlast(findfirst, first, A, f)
Base.findlast(A::DArray) = _findfirstlast(findlast, last, A)
Base.findlast(f::Function, A::DArray) = _findfirstlast(findlast, last, A, f)

function _findall(A::DArray, f...)
    isempty(A) && return findall(f..., Array{eltype(A)}(undef, size(A)))
    parts = [Dagger.@spawn findall(f..., c) for c in A.chunks]
    hits = CartesianIndex{ndims(A)}[]
    for i in eachindex(parts), local_idx in fetch(parts[i])
        push!(hits, _global_index(A, i, local_idx))
    end
    sort!(hits)
    return ndims(A) == 1 ? Int[only(Tuple(idx)) for idx in hits] : hits
end
# `Base` also has `findall` methods for `Bool` arrays and for `in` predicates,
# so these are spelled out to keep the calls unambiguous
Base.findall(A::DArray) = _findall(A)
Base.findall(A::DArray{Bool}) = _findall(A)
Base.findall(f::Function, A::DArray) = _findall(A, f)
Base.findall(f::Base.Fix2{typeof(in)}, A::DArray) = _findall(A, f)
