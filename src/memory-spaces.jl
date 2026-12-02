struct CPURAMMemorySpace <: MemorySpace
    owner::Int
end
CPURAMMemorySpace() = CPURAMMemorySpace(myid())
Base.hash(space::CPURAMMemorySpace, h::UInt) = hash(space.owner, hash(:CPURAMMemorySpace, h))
root_worker_id(space::CPURAMMemorySpace) = space.owner

# Stable textual key for deterministic space ordering
short_name(space::MemorySpace) = string(space)
short_name(space::CPURAMMemorySpace) = "CPU: $(space.owner)"

memory_space(x, proc::Processor=default_processor()) = first(memory_spaces(proc))
# Non-allocating direct accessors for the common CPU processors (avoids Set
# iteration + boxing tuple getindex in dynamic contexts)
memory_space(proc::ThreadProc) = CPURAMMemorySpace(proc.owner)
memory_space(proc::OSProc) = CPURAMMemorySpace(proc.pid)

# Acceleration-free memory space of a raw value, used to label chunk records;
# GPU package extensions add methods for device array types (e.g.
# CuArray -> CUDAVRAMMemorySpace)
value_memory_space(x) = CPURAMMemorySpace(myid())
memory_space(x::Processor) = first(memory_spaces(x))
memory_space(x::Chunk) = x.space
memory_space(x::DTask) = memory_space(fetch(x; move_value=false, unwrap=false))

memory_spaces(::P) where {P<:Processor} =
    throw(ArgumentError("Must define `memory_spaces` for `$P`"))
# N.B. The returned `Set`s are cached and shared; callers must not mutate them.
const CPU_MEMORY_SPACES_CACHE = LockedObject(Dict{Int,Set{CPURAMMemorySpace}}())
function _cached_cpu_memory_spaces(owner::Int)
    @safe_lock1 CPU_MEMORY_SPACES_CACHE cache begin
        value = get(cache, owner, nothing)
        if value === nothing
            value = Set([CPURAMMemorySpace(owner)])
            cache[owner] = value
        end
        return value
    end
end
memory_spaces(proc::ThreadProc) = _cached_cpu_memory_spaces(proc.owner)
memory_spaces(proc::OSProc) = _cached_cpu_memory_spaces(proc.pid)
processors(::S) where {S<:MemorySpace} =
    throw(ArgumentError("Must define `processors` for `$S`"))
# Invalidated alongside OSPROC_PROCESSOR_CACHE when processor callbacks change
const CPU_SPACE_PROCESSORS_CACHE = LockedObject(Dict{Int,Set{ThreadProc}}())
function processors(space::CPURAMMemorySpace)
    @safe_lock1 CPU_SPACE_PROCESSORS_CACHE cache begin
        value = get(cache, space.owner, nothing)
        if value === nothing
            value = Set{ThreadProc}(proc for proc in get_processors(OSProc(space.owner)) if proc isa ThreadProc)
            cache[space.owner] = value
        end
        return value
    end
end

"""
    memory_space_scope(space::MemorySpace) -> AbstractScope

A scope restricting execution to `space`, for tasks that must run where their data
already lives. Picks a single processor, like Datadeps does for its copy and free
tasks: under uniform (SPMD) execution every rank must pick the same one, and
`processors` is ordered deterministically while a `UnionScope` of all of them
would not be.

Memoized per space so the returned scope is *identity*-stable, not merely equal.
`Sch.compatible_processors_cached` keys on `objectid(scope)` and only takes a hit
when the stored scope is `===` the query, so handing out a fresh `ExactScope` per
call would miss that cache on every spawn, pay a full `compatible_processors`
scan, and evict live entries from its fixed-size LFU. Datadeps' exec scopes are
identity-stable for exactly this reason; callers here (e.g. `stencil_halo`
spawns) need the same property.
"""
const MEMORY_SPACE_SCOPE_CACHE = LockedObject(Dict{MemorySpace,ExactScope}())
function memory_space_scope(space::MemorySpace)
    @safe_lock1 MEMORY_SPACE_SCOPE_CACHE cache begin
        value = get(cache, space, nothing)
        if value === nothing
            value = ExactScope(first(processors(space)))
            cache[space] = value
        end
        return value
    end
end

### Uninitialized slot allocation

"""
    can_alloc_uninit(space::MemorySpace, ::Type{T}) -> Bool

Whether a value of type `T` can be conjured in `space` without moving any bytes
into it. Only dense, `isbits`-element arrays qualify: a pointer-ful element type
would leave the buffer holding garbage references rather than merely garbage
numbers, and a non-dense type is not described by its dimensions alone.

Must depend only on `space` and `T`, both of which are rank-uniform under SPMD
execution, because the decision is taken before any collective (see
`slot_may_be_uninit`).
"""
can_alloc_uninit(::MemorySpace, ::Type) = false
can_alloc_uninit(::CPURAMMemorySpace, ::Type{<:Array{T}}) where {T} = isbitstype(T)

"""
    alloc_header(x) -> header

The value-derived metadata [`alloc_uninit`](@ref) needs in order to conjure an
uninitialized stand-in for `x`. For a dense array that is its `size`; a type
whose shape is not described by dimensions alone supplies whatever its own
`alloc_uninit` method consumes.

Kept distinct from `alloc_uninit` because the two run in different places: the
header is derived where the *value* lives, while the allocation happens in the
destination space. Under SPMD execution that separation is the point -- the
header is exactly what crosses the wire, so it should be as small as the type
allows (see `mpi_endpoint_alloc` in `ext/MPIExt.jl`).
"""
alloc_header(x::DenseArray) = size(x)

"""
    alloc_header_type(::Type{T}) -> Type

The type of `alloc_header(::T)`. Needed wherever the header is obtained before
any value of `T` exists locally -- the MPI slot path types its `recv` with it --
so it must follow from `T` alone, which also makes it rank-uniform.
"""
alloc_header_type(::Type{<:DenseArray{T,N}}) where {T,N} = Dims{N}

"""
    alloc_uninit(space::MemorySpace, ::Type{T}, header) -> T

Allocate an uninitialized `T` in `space`, shaped by `header` (see
[`alloc_header`](@ref)). Only called when [`can_alloc_uninit`](@ref) returned
`true` for the same `space`/`T`.

The CPU allocation is Libc-backed from the start rather than allocated and then
copied into Libc memory (what `libc_backed` would do), since there is nothing to
copy: the buffer's contents are established later by Datadeps' copy-to phase.
"""
alloc_uninit(::CPURAMMemorySpace, ::Type{<:Array{T,N}}, dims::Dims{N}) where {T,N} =
    alloc_libc_array(T, dims)

"""
    slot_may_be_uninit(from_space, to_space, ::Type{T}) -> Bool

Whether a Datadeps slot of type `T` being created in `to_space` for data living
in `from_space` may be left uninitialized, skipping the transfer entirely.

This is sound because a slot's contents are never assumed to be current.
`generate_slot!` explicitly does not sync with the owner, and
`compute_remainder_for_arg!` decides what to copy purely from `arg_history` /
`arg_owner` — never from the buffer. A slot in a space that does not yet appear
in the argument's history is therefore always filled by a copy-to (`FullCopy`,
or a span-exact `MultiRemainderAliasing` once part of it is current) before any
task can read it.

`from_space != to_space` is the load-bearing guard. When the two coincide,
`move_rewrap`'s leaf transfer is the identity, so the "slot" *is* the original
data, and `compute_remainder_for_arg!` returns `NoAliasing()` (owner space ==
target space, empty history) — no copy is scheduled, and handing back a fresh
buffer there would silently discard the argument's contents.

What may be conjured is decided entirely by `can_alloc_uninit`, so a type opts
in by defining that plus [`alloc_header`](@ref) / [`alloc_uninit`](@ref) — there
is deliberately no `DenseArray` bound here to be extended around.
"""
slot_may_be_uninit(from_space::MemorySpace, to_space::MemorySpace, ::Type{T}) where {T} =
    from_space != to_space && can_alloc_uninit(to_space, T)

### In-place Data Movement

unwrap(x::Chunk) = unwrap(x.handle)
function unwrap(handle::DRef)
    @assert root_worker_id(handle) == myid() "DRef $handle is not owned by this process: $(root_worker_id(handle)) != $(myid())"
    return MemPool.poolget(handle)
end
move!(dep_mod, to_space::MemorySpace, from_space::MemorySpace, to::T, from::F) where {T,F} =
    throw(ArgumentError("No `move!` implementation defined for $F -> $T"))
function move!(dep_mod, to_space::MemorySpace, from_space::MemorySpace, to::Chunk, from::Chunk)
    to_w = root_worker_id(to_space)
    remotecall_wait(to_w, dep_mod, to_space, from_space, to, from) do dep_mod, to_space, from_space, to, from
        to_raw = unwrap(to)
        from_w = root_worker_id(from_space)
        # TODO: Use dep_mod to fetch with less memory usage
        from_raw = to_w == from_w ? unwrap(from) : fetch_copy_source(from, to)
        if dep_mod === aliasing_root
            move!(identity, to_space, from_space, aliasing_root(to_raw), aliasing_root(from_raw))
        else
            move!(dep_mod, to_space, from_space, to_raw, from_raw)
        end
    end
    return
end

# Device backends track copy tasks separately from user kernels so a completed
# transfer does not acquire dependencies on unrelated compute-stream work.
is_move_task(f) = f === move!

fetch_copy_source(from::Chunk, to::Chunk) =
    remotecall_fetch(unwrap, root_worker_id(from), from)
# GPU allocations must travel through the backend's transport, which stages
# or imports them on the receiving worker without serializing device handles.
fetch_copy_source(from::Chunk{<:GPUArraysCore.AbstractGPUArray}, to::Chunk) =
    move(to.processor, from)
function move!(dep_mod, to_space::MemorySpace, from_space::MemorySpace, to::Base.RefValue{T}, from::Base.RefValue{T}) where {T}
    to[] = from[]
    return
end
function move!(dep_mod::Symbol, to_space::MemorySpace, from_space::MemorySpace, to::Base.RefValue{T}, from::Base.RefValue{T}) where {T}
    to_f = getfield(to, dep_mod)
    from_f = getfield(from, dep_mod)
    if to_f isa AbstractArray && from_f isa AbstractArray && axes(to_f) == axes(from_f)
        # Update the field's storage in place: aliasing spans computed when the
        # destination slot was created point into that storage, and rebinding
        # the field would silently disconnect them
        move!(to_space, from_space, to_f, from_f)
    else
        setfield!(to, dep_mod, from_f)
    end
    return
end
function move!(dep_mod, to_space::MemorySpace, from_space::MemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
    move!(to_space, from_space, dep_mod(to), dep_mod(from))
end
# AbstractArray and Diagonal move! are defined in utils/span_copy.jl (after
# multi-span helpers) so GPU views can share one KA path without method overwrite.
# FIXME: Bidiagonal (need direction specified in type)
function move!(::Type{<:Tridiagonal}, to_space::MemorySpace, from_space::MemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
    copyto!(view(to, diagind(to, -1)), view(from, diagind(from, -1)))
    copyto!(view(to, diagind(to)), view(from, diagind(from)))
    copyto!(view(to, diagind(to, 1)), view(from, diagind(from, 1)))
    return
end

# FIXME: Take MemorySpace instead
function move_type(from_proc::Processor, to_proc::Processor, ::Type{T}) where T
    if from_proc == to_proc
        return T
    end
    return Base._return_type(move, Tuple{typeof(from_proc), typeof(to_proc), T})
end
move_type(from_proc::Processor, to_proc::Processor, ::Type{<:Chunk{T}}) where T =
    move_type(from_proc, to_proc, T)

### Raw-bytes transport decomposition

# Hooks for MPIExt's out-of-place raw-bytes path: decompose a value into
# contiguous bitstype buffers plus a small serializable header, so the payload
# travels as MPI buffers instead of a full Julia `serialize`. Same style as
# `move_rewrap_parts`/`move_rewrap_build`; a type that opts out (the default)
# falls back to serialization, so these are purely a transport optimization.
#
# Declared in core, rather than in MPIExt, so that container-specific methods
# live in the extension that owns the container. `SparseMatrixCSC` support, for
# instance, belongs to `MPISparseExt` (triggered on MPI *and* SparseArrays) --
# putting it in MPIExt would make MPI acceleration require SparseArrays to be
# loaded at all. This matches the MPI/GPU interop hooks in `gpu.jl`.

# Decompose `x` -> `(parts::Tuple, header)`, where each part is a `DenseArray`
# with a bitstype eltype. Return `nothing` to opt out of the raw-bytes path.
inplace_mpi_parts(x) = nothing
# Allocate the receive buffers for `T` from `header` (host-resident; the sender
# host-stages device arrays, and callers convert to the destination space).
inplace_mpi_alloc(::Type{T}, header) where T =
    error("inplace_mpi_alloc not defined for $T")
# Rebuild a value of type `T` from received `parts` and `header`.
inplace_mpi_build(::Type{T}, parts, header) where T =
    error("inplace_mpi_build not defined for $T")

### Aliasing and Memory Spans

"""
    type_may_alias(T) -> Bool

Whether a value of type `T` may hold mutable memory, and so must be tracked by
Datadeps. A `false` answer is a promise: Datadeps passes such values to tasks
as plain, untracked arguments, without ordering their readers and writers.

A non-concrete type (an abstract type, a `Union`, or a `UnionAll` -- e.g. a
field declared `v::AbstractVector`, `v::Union{Nothing,Vector{Float64}}`, or
left untyped) is `true`, since such a field can hold a mutable value. Whether a
particular value actually does is then decided from the value; see
`type_alias_depends_on_value`.
"""
type_may_alias(::Type{String}) = false
type_may_alias(::Type{Symbol}) = false
type_may_alias(::Type{<:Type}) = false
type_may_alias(::Type{C}) where C<:Chunk{T} where T = type_may_alias(T)
function type_may_alias(::Type{T}) where T
    if isbitstype(T)
        return false
    elseif _is_bits_union(T)
        # e.g. `Union{Nothing,Int}`: every member is immutable plain data
        return false
    elseif !isconcretetype(T)
        # The declared type cannot rule out a mutable value.
        return true
    elseif ismutabletype(T)
        return true
    elseif isstructtype(T)
        for FT in fieldtypes(T)
            type_may_alias(FT) && return true
        end
    end
    return false
end
_is_bits_union(T) = T isa Union && _is_bits_union_member(T.a) && _is_bits_union_member(T.b)
_is_bits_union_member(T) = T isa Union ? _is_bits_union(T) : isbitstype(T)

"""
    type_alias_depends_on_value(T) -> Bool

Whether `type_may_alias(T)` is `true` only because some (possibly nested)
field of `T` has a non-concrete declared type. Then the type alone cannot say
whether a value of `T` holds mutable memory: `struct S; x::Any; end` does for
`S([1.0])` and does not for `S(1)`. Datadeps checks such values individually
(see `value_may_alias`), rather than tracking every one.

`false` whenever some field certainly may alias (a concretely typed mutable
field such as a `Vector`), since every value of `T` then needs tracking.
"""
type_alias_depends_on_value(::Type{C}) where C<:Chunk{T} where T = type_alias_depends_on_value(T)
function type_alias_depends_on_value(::Type{T}) where T
    type_may_alias(T) || return false
    isconcretetype(T) || return true
    (isbitstype(T) || ismutabletype(T) || !isstructtype(T)) && return false
    depends = false
    for FT in fieldtypes(T)
        type_may_alias(FT) || continue
        type_alias_depends_on_value(FT) || return false
        depends = true
    end
    return depends
end

may_alias(::MemorySpace, ::MemorySpace) = false
may_alias(space1::M, space2::M) where M<:MemorySpace = space1 == space2
may_alias(space1::CPURAMMemorySpace, space2::CPURAMMemorySpace) = space1.owner == space2.owner

abstract type AbstractAliasing end
memory_spans(::T) where T<:AbstractAliasing = throw(ArgumentError("Must define `memory_spans` for `$T`"))
memory_spans(x) = memory_spans(aliasing(x))
memory_spans(x, T) = memory_spans(aliasing(x, T))

### Type-generic aliasing info wrapper

mutable struct AliasingWrapper <: AbstractAliasing
    inner::AbstractAliasing
    hash::UInt64
    # Lazily memoized memory_spans(inner): most implementations build a fresh
    # Vector per call, and the wrapper's spans are queried repeatedly on the
    # datadeps remainder path. `inner` is never rebound, so the cache is valid
    # for the wrapper's lifetime. Callers must not mutate the returned Vector.
    spans::Union{Vector,Nothing}
    AliasingWrapper(inner::AbstractAliasing) = new(inner, hash(inner), nothing)
end
function memory_spans(x::AliasingWrapper)
    spans = x.spans
    spans === nothing || return spans
    spans = memory_spans(x.inner)
    x.spans = spans
    return spans
end
"""
    equivalent_structure(x::AbstractAliasing, y::AbstractAliasing) -> Bool

Returns `true` if `x` and `y` describe aliasing regions of the same *structure*,
ignoring absolute memory addresses. Two aliasings that originate from different
allocations of identically-shaped data should compare equal.

Used as the default `datadeps_ainfo_equivalent` for `DAGSpec` cache lookups,
which lets schedulers reuse a previously-computed schedule across re-runs of
the same algorithm with freshly-allocated inputs.

Default fallback returns `false` when the two arguments are of differing
concrete subtypes; specialized methods exist for each concrete subtype.
"""
equivalent_structure(x::AbstractAliasing, y::AbstractAliasing) = false
equivalent_structure(x::AliasingWrapper, y::AliasingWrapper) =
    x.hash == y.hash || equivalent_structure(x.inner, y.inner)
equivalent_structure(x::AliasingWrapper, y::AbstractAliasing) =
    equivalent_structure(x.inner, y)
equivalent_structure(x::AbstractAliasing, y::AliasingWrapper) =
    equivalent_structure(x, y.inner)
Base.hash(x::AliasingWrapper, h::UInt64) = hash(x.hash, h)
Base.isequal(x::AliasingWrapper, y::AliasingWrapper) = x.hash == y.hash
Base.:(==)(x::AliasingWrapper, y::AliasingWrapper) = x.hash == y.hash
will_alias(x::AliasingWrapper, y::AliasingWrapper) = will_alias(x.inner, y.inner)

### Small dictionary type

struct SmallDict{K,V} <: AbstractDict{K,V}
    keys::Vector{K}
    vals::Vector{V}
end
SmallDict{K,V}() where {K,V} = SmallDict{K,V}(Vector{K}(), Vector{V}())
function Base.getindex(d::SmallDict{K,V}, key) where {K,V}
    key_idx = findfirst(==(convert(K, key)), d.keys)
    if key_idx === nothing
        throw(KeyError(key))
    end
    return @inbounds d.vals[key_idx]
end
function Base.setindex!(d::SmallDict{K,V}, val, key) where {K,V}
    key_conv = convert(K, key)
    key_idx = findfirst(==(key_conv), d.keys)
    if key_idx === nothing
        push!(d.keys, key_conv)
        push!(d.vals, convert(V, val))
    else
        d.vals[key_idx] = convert(V, val)
    end
    return val
end
Base.haskey(d::SmallDict{K,V}, key) where {K,V} = in(convert(K, key), d.keys)
Base.keys(d::SmallDict) = d.keys
Base.length(d::SmallDict) = length(d.keys)
Base.iterate(d::SmallDict) = iterate(d, 1)
Base.iterate(d::SmallDict, state) = state > length(d.keys) ? nothing : (d.keys[state] => d.vals[state], state+1)

### Type-stable lookup structure for AliasingWrappers

struct AliasingLookup
    # The set of memory spaces that are being tracked
    spaces::Vector{MemorySpace}
    # The set of AliasingWrappers that are being tracked
    # One entry for each AliasingWrapper
    ainfos::Vector{AliasingWrapper}
    # The memory spaces for each AliasingWrapper
    # One entry for each AliasingWrapper
    ainfos_spaces::Vector{Vector{Int}}
    # The spans for each AliasingWrapper in each memory space
    # One entry for each AliasingWrapper
    spans::Vector{SmallDict{Int,Vector{LocalMemorySpan}}}
    # The set of AliasingWrappers that only exist in a single memory space
    # One entry for each AliasingWrapper
    ainfos_only_space::Vector{Int}
    # The bounding span for each AliasingWrapper in each memory space
    # One entry for each AliasingWrapper
    bounding_spans::Vector{SmallDict{Int,LocalMemorySpan}}
    # The interval tree of the bounding spans for each AliasingWrapper
    # One entry for each MemorySpace
    bounding_spans_tree::Vector{IntervalTree{LocatorMemorySpan{Int},UInt64}}

    AliasingLookup() = new(MemorySpace[],
                           AliasingWrapper[],
                           Vector{Int}[],
                           SmallDict{Int,Vector{LocalMemorySpan}}[],
                           Int[],
                           SmallDict{Int,LocalMemorySpan}[],
                           IntervalTree{LocatorMemorySpan{Int},UInt64}[])
end
function Base.push!(lookup::AliasingLookup, ainfo::AliasingWrapper)
    # Update the set of memory spaces and spans,
    # and find the bounding spans for this AliasingWrapper
    spaces_set = Set{MemorySpace}(lookup.spaces)
    self_spaces_set = Set{Int}()
    spans = SmallDict{Int,Vector{LocalMemorySpan}}()
    for span in memory_spans(ainfo)
        space = span.ptr.space
        if !in(space, spaces_set)
            push!(spaces_set, space)
            push!(lookup.spaces, space)
            push!(lookup.bounding_spans_tree, IntervalTree{LocatorMemorySpan{Int}}())
        end
        space_idx = findfirst(==(space), lookup.spaces)
        push!(self_spaces_set, space_idx)
        spans_in_space = get!(Vector{LocalMemorySpan}, spans, space_idx)
        push!(spans_in_space, LocalMemorySpan(span))
    end
    push!(lookup.ainfos_spaces, collect(self_spaces_set))
    push!(lookup.spans, spans)

    # Update the set of AliasingWrappers
    push!(lookup.ainfos, ainfo)
    ainfo_idx = length(lookup.ainfos)

    # Check if the AliasingWrapper only exists in a single memory space
    if length(self_spaces_set) == 1
        space_idx = only(self_spaces_set)
        push!(lookup.ainfos_only_space, space_idx)
    else
        push!(lookup.ainfos_only_space, 0)
    end

    # Add the bounding spans for this AliasingWrapper
    bounding_spans = SmallDict{Int,LocalMemorySpan}()
    for space_idx in keys(spans)
        space_spans = spans[space_idx]
        bound_start = minimum(span_start, space_spans)
        bound_end = maximum(span_end, space_spans)
        bounding_span = LocalMemorySpan(bound_start, bound_end - bound_start)
        bounding_spans[space_idx] = bounding_span
        insert!(lookup.bounding_spans_tree[space_idx], LocatorMemorySpan(bounding_span, ainfo_idx))
    end
    push!(lookup.bounding_spans, bounding_spans)

    return ainfo_idx
end
struct AliasingLookupFinder
    lookup::AliasingLookup
    ainfo::AliasingWrapper
    # The query's own bounding span in each space it occupies, keyed by the
    # same `space_idx` used everywhere else in `lookup`. Stored directly
    # (rather than as an index to look up in `lookup.bounding_spans`) so that
    # `intersect_ad_hoc` can supply one for a query `ainfo` that is not, and
    # will not be, registered in `lookup` at all -- see its docstring.
    self_bounding_spans::SmallDict{Int,LocalMemorySpan}
    spaces_idx::Vector{Int}
    to_consider::Vector{Int}
end
Base.eltype(::AliasingLookupFinder) = AliasingWrapper
Base.IteratorSize(::AliasingLookupFinder) = Base.SizeUnknown()
# FIXME: We should use a Dict{UInt,Int} to find the ainfo_idx instead of linear search
function Base.intersect(lookup::AliasingLookup, ainfo::AliasingWrapper; ainfo_idx=nothing)
    if ainfo_idx === nothing
        ainfo_idx = something(findfirst(==(ainfo), lookup.ainfos))
    end
    spaces_idx = lookup.ainfos_spaces[ainfo_idx]
    self_bounding_spans = lookup.bounding_spans[ainfo_idx]
    to_consider_spans = LocatorMemorySpan{Int}[]
    for space_idx in spaces_idx
        bounding_spans_tree = lookup.bounding_spans_tree[space_idx]
        self_bounding_span = LocatorMemorySpan(self_bounding_spans[space_idx], 0)
        find_overlapping!(bounding_spans_tree, self_bounding_span, to_consider_spans; exact=false)
    end
    to_consider = Int[locator.owner for locator in to_consider_spans]
    @assert all(to_consider .> 0)
    return AliasingLookupFinder(lookup, ainfo, self_bounding_spans, spaces_idx, to_consider)
end

"""
    intersect_ad_hoc(lookup::AliasingLookup, ainfo::AliasingWrapper) -> AliasingLookupFinder

Like `intersect(lookup, ainfo)`, but for a throwaway query `ainfo` that must
never be registered in `lookup`: computes `ainfo`'s own bounding spans directly
from `memory_spans(ainfo)`, the same computation `push!` does, instead of
looking them up by index -- and consequently never mutates `lookup` at all.

A space that no tracked ainfo currently occupies is skipped: nothing in
`lookup` could overlap there regardless, and (unlike `push!`) this must not
grow `lookup.spaces`/`lookup.bounding_spans_tree` to accommodate a query that
isn't being kept.

Used by the free path (`gather_overlap_syncdeps!`, aliasing.jl) to search for
overlaps of a Datadeps-allocated buffer that has no `ArgumentWrapper` of its
own -- see that function's docstring for why registering it, even
temporarily, is no longer safe once the state that owns `lookup` can outlive
one region.
"""
function intersect_ad_hoc(lookup::AliasingLookup, ainfo::AliasingWrapper)
    spans_by_space = SmallDict{Int,Vector{LocalMemorySpan}}()
    for span in memory_spans(ainfo)
        space_idx = findfirst(==(span.ptr.space), lookup.spaces)
        space_idx === nothing && continue
        spans_in_space = get!(Vector{LocalMemorySpan}, spans_by_space, space_idx)
        push!(spans_in_space, LocalMemorySpan(span))
    end

    self_bounding_spans = SmallDict{Int,LocalMemorySpan}()
    for space_idx in keys(spans_by_space)
        space_spans = spans_by_space[space_idx]
        bound_start = minimum(span_start, space_spans)
        bound_end = maximum(span_end, space_spans)
        self_bounding_spans[space_idx] = LocalMemorySpan(bound_start, bound_end - bound_start)
    end

    spaces_idx = collect(keys(self_bounding_spans))
    to_consider_spans = LocatorMemorySpan{Int}[]
    for space_idx in spaces_idx
        bounding_spans_tree = lookup.bounding_spans_tree[space_idx]
        self_bounding_span = LocatorMemorySpan(self_bounding_spans[space_idx], 0)
        find_overlapping!(bounding_spans_tree, self_bounding_span, to_consider_spans; exact=false)
    end
    to_consider = Int[locator.owner for locator in to_consider_spans]
    @assert all(to_consider .> 0)
    return AliasingLookupFinder(lookup, ainfo, self_bounding_spans, spaces_idx, to_consider)
end
Base.iterate(finder::AliasingLookupFinder) = iterate(finder, 1)
function Base.iterate(finder::AliasingLookupFinder, cursor_ainfo_idx)
    ainfo_spaces = nothing
    cursor_space_idx = 1

    # New ainfos enter here
    @label ainfo_restart

    # Check if we've exhausted all ainfos
    if cursor_ainfo_idx > length(finder.to_consider)
        return nothing
    end
    ainfo_idx = finder.to_consider[cursor_ainfo_idx]

    # Find the appropriate memory spaces for this ainfo
    if ainfo_spaces === nothing
        ainfo_spaces = finder.lookup.ainfos_spaces[ainfo_idx]
    end

    # New memory spaces (for the same ainfo) enter here
    @label space_restart

    # Check if we've exhausted all memory spaces for this ainfo, and need to move to the next ainfo
    if cursor_space_idx > length(ainfo_spaces)
        cursor_ainfo_idx += 1
        ainfo_spaces = nothing
        cursor_space_idx = 1
        @goto ainfo_restart
    end

    # Find the currently considered memory space for this ainfo
    space_idx = ainfo_spaces[cursor_space_idx]

    # Check if this memory space is part of our target ainfo's spaces
    if !(space_idx in finder.spaces_idx)
        cursor_space_idx += 1
        @goto space_restart
    end

    # Check if this ainfo's bounding span is part of our target ainfo's bounding span in this memory space
    other_ainfo_bounding_span = finder.lookup.bounding_spans[ainfo_idx][space_idx]
    self_bounding_span = finder.self_bounding_spans[space_idx]
    if !spans_overlap(other_ainfo_bounding_span, self_bounding_span)
        cursor_space_idx += 1
        @goto space_restart
    end

    # We have a overlapping bounds in the same memory space, so check if the ainfos are aliasing
    # This is the slow path!
    other_ainfo = finder.lookup.ainfos[ainfo_idx]
    aliasing = will_alias(finder.ainfo, other_ainfo)
    if !aliasing
        cursor_ainfo_idx += 1
        ainfo_spaces = nothing
        cursor_space_idx = 1
        @goto ainfo_restart
    end

    # We overlap, so return the ainfo and the next ainfo index
    return other_ainfo, cursor_ainfo_idx+1
end

struct NoAliasing <: AbstractAliasing end
Base.hash(::NoAliasing, h::UInt) = hash(:NoAliasing, h)
memory_spans(::NoAliasing) = MemorySpan{CPURAMMemorySpace}[]
equivalent_structure(::NoAliasing, ::NoAliasing) = true
struct UnknownAliasing <: AbstractAliasing end
Base.hash(::UnknownAliasing, h::UInt) = hash(:UnknownAliasing, h)
memory_spans(::UnknownAliasing) = [MemorySpan{CPURAMMemorySpace}(C_NULL, typemax(UInt))]
# Two UnknownAliasings have no known structure to compare; conservatively
# treat them as equivalent so cache lookups don't permanently miss when
# aliasing analysis falls back to UnknownAliasing.
equivalent_structure(::UnknownAliasing, ::UnknownAliasing) = true

error_unknown_aliasing(T) =
    throw(ConcurrencyViolationError("Cannot resolve aliasing for object of type $T, execution may become sequential"))
error_unknown_aliasing(T, x) =
    throw(ConcurrencyViolationError("Cannot resolve aliasing for object of type $T (element of $(typeof(x))), execution may become sequential"))

struct CombinedAliasing <: AbstractAliasing
    sub_ainfos::Vector{AbstractAliasing}
end
function memory_spans(ca::CombinedAliasing)
    # FIXME: Don't hardcode CPURAMMemorySpace
    if length(ca.sub_ainfos) == 0
        return MemorySpan{CPURAMMemorySpace}[]
    end
    all_spans = memory_spans(ca.sub_ainfos[1])
    for sub_a in ca.sub_ainfos[2:end]
        append!(all_spans, memory_spans(sub_a))
    end
    return all_spans
end
Base.:(==)(ca1::CombinedAliasing, ca2::CombinedAliasing) =
    ca1.sub_ainfos == ca2.sub_ainfos
Base.hash(ca1::CombinedAliasing, h::UInt) =
    hash(ca1.sub_ainfos, hash(:CombinedAliasing, h))
function equivalent_structure(ca1::CombinedAliasing, ca2::CombinedAliasing)
    length(ca1.sub_ainfos) == length(ca2.sub_ainfos) || return false
    @inbounds for i in eachindex(ca1.sub_ainfos)
        equivalent_structure(ca1.sub_ainfos[i], ca2.sub_ainfos[i]) || return false
    end
    return true
end

struct ObjectAliasing{S<:MemorySpace} <: AbstractAliasing
    ptr::RemotePtr{Cvoid,S}
    sz::UInt
end
Base.hash(a::ObjectAliasing, h::UInt) = hash(a.sz, hash(a.ptr, hash(:ObjectAliasing, h)))
ObjectAliasing(ptr::RemotePtr{Cvoid,S}, sz::Integer) where {S<:MemorySpace} =
    ObjectAliasing{S}(ptr, UInt(sz))
function ObjectAliasing(x::T) where T
    @nospecialize x
    ptr = RemotePtr{Cvoid}(pointer_from_objref(x))
    sz = sizeof(T)
    return ObjectAliasing(ptr, sz)
end
function memory_spans(oa::ObjectAliasing{S}) where S
    span = MemorySpan{S}(oa.ptr, oa.sz)
    return [span]
end
equivalent_structure(x::ObjectAliasing{S}, y::ObjectAliasing{S}) where S =
    x.sz == y.sz

# Acceleration entry point used by Datadeps. Unwrap whole-object containers
# (e.g. views of `DSparseArray`) before computing aliasing. SPMD backends
# (MPI) overload this for `Chunk`/`ChunkView` to broadcast owner-computed
# aliasing; those methods call `aliasing_unwrapped` on the owning rank.
aliasing(accel::Acceleration, x, T) = aliasing_unwrapped(x, T)
function aliasing(x, dep_mod)
    if dep_mod isa Symbol
        return aliasing(getfield(x, dep_mod))
    end
    return aliasing(dep_mod(x))
end
function aliasing(x::T) where T
    if isbits(x)
        return NoAliasing()
    elseif isstructtype(T)
        as = AbstractAliasing[]
        # If the object itself is mutable, it can alias
        if ismutabletype(T)
            push!(as, ObjectAliasing(x))
        end
        # Check all object fields (recursive)
        for field in fieldnames(T)
            sub_as = aliasing(getfield(x, field))
            if sub_as isa NoAliasing
                continue
            elseif sub_as isa CombinedAliasing
                append!(as, sub_as.sub_ainfos)
            else
                push!(as, sub_as)
            end
        end
        return CombinedAliasing(as)
    else
        error_unknown_aliasing(T)
        return UnknownAliasing()
    end
end
aliasing(::String) = NoAliasing() # FIXME: Not necessarily true
aliasing(::Symbol) = NoAliasing()
aliasing(::Type) = NoAliasing()

"""
    aliases_as_whole(x) -> Bool

Whether `x` -- either an object, or an already-computed aliasing -- must be
treated as a single, indivisible unit, i.e. it is never safe to alias (or to
consider current) only *part* of it.

For an object: containers whose backing storage may be reallocated or resized on
write (such as `DSparseArray`) return `true`. This causes [`aliasing_root`](@ref)
to resolve any view/wrapper of them to the whole container, so all access funnels
through the container's own `aliasing`. By contract, such a container's `aliasing`
must be a bare [`ObjectAliasing`](@ref).

For an aliasing: a bare `ObjectAliasing` (the aliasing of a whole-object
container) reports `true`. Datadeps uses this to copy such arguments as a whole
(a `FullCopy`) rather than computing per-span remainders, since they can never be
*partially* current in a memory space.
"""
aliases_as_whole(@nospecialize x) = false
aliases_as_whole(ainfo::AliasingWrapper) = aliases_as_whole(ainfo.inner)
aliases_as_whole(::ObjectAliasing) = true

"""
    aliasing_root(x)

Resolve `x` down to the whole-object container it wraps: peel array wrappers
(views, transposes, adjoints, reshapes, permutations, ...) off of `x` until
reaching a container that must alias as a whole (see [`aliases_as_whole`](@ref)),
and return that container. If no such container is wrapped, return `x` unchanged.

This relies solely on the standard `Base.parent` interface, so it transparently
handles *any* array wrapper without per-wrapper `aliasing` methods: a new wrapper
type needs no special-casing here, and a new whole-object container only needs to
define [`aliases_as_whole`](@ref) (plus its own `aliasing` method, which must
return a bare `ObjectAliasing`). A trapping `Base.pointer` on such containers
guards against a wrapper slipping through and being misinterpreted as strided
memory.

!!! warning
    The resolved object's *identity* defines its aliasing, so this is only
    meaningful in the memory space where `x` physically resides. Never return its
    result across a worker boundary and *then* compute `aliasing` -- the transfer
    copies the object and changes its aliasing. Use [`aliasing_unwrapped`](@ref),
    which fuses the two operations so they always run together.
"""
aliasing_root(@nospecialize x) = x
function aliasing_root(x::AbstractArray)
    aliases_as_whole(x) && return x
    p = parent(x)
    # `Base.parent` returns the argument itself for non-wrapper arrays, which
    # terminates the recursion.
    p === x && return x
    root = aliasing_root(p)
    return aliases_as_whole(root) ? root : x
end

"""
    aliasing_unwrapped(x[, dep_mod])

Compute the `aliasing` of `x`, first resolving (via [`aliasing_root`](@ref)) any
whole-object container that `x` wraps. This is the entry point Datadeps uses to
compute the aliasing of a (possibly wrapped) argument.

Unwrapping and `aliasing` are intentionally fused into a single call so they
always execute in the same place. It MUST be evaluated where `x` physically lives
-- e.g. *inside* a `Chunk`'s `remotecall_fetch` block -- because the unwrapped
object's identity determines its aliasing; returning the unwrapped object across
a worker boundary first would copy it and silently change the result.
"""
aliasing_unwrapped(x) = aliasing(aliasing_root(x))
aliasing_unwrapped(x, dep_mod) = aliasing(aliasing_root(x), dep_mod)

function aliasing(x::Chunk, T)
    return memoized_chunk_aliasing(x, T) do
        # Under uniform execution (MPI), `root_worker_id` is always `myid()` and is
        # not a valid owner key -- defer to the acceleration so non-owning ranks
        # take the owner-broadcast path instead of a local unwrap.
        accel = current_acceleration()
        if uniform_execution(accel)
            return aliasing(accel, x, T)
        end
        if root_worker_id(x.processor) == myid()
            return aliasing_unwrapped(unwrap(x), T)
        end
        @assert x.handle isa Union{DRef,ArenaRef}
        return remotecall_fetch(root_worker_id(x.processor), x, T) do x, T
            aliasing_unwrapped(unwrap(x), T)
        end
    end
end
aliasing(x::Chunk) = aliasing(x, identity)
aliasing(x::DTask, T) = aliasing(fetch(x; move_value=false, unwrap=false), T)
aliasing(x::DTask) = aliasing(fetch(x; move_value=false, unwrap=false))

function aliasing(x::Base.RefValue{T}) where T
    addr = UInt(Base.pointer_from_objref(x) + fieldoffset(typeof(x), 1))
    ptr = RemotePtr{Cvoid}(addr, CPURAMMemorySpace(myid()))
    ainfo = ObjectAliasing(ptr, sizeof(x))
    if isassigned(x) && type_may_alias(T) && type_may_alias(typeof(x[]))
        return CombinedAliasing([ainfo, aliasing(x[])])
    else
        return CombinedAliasing([ainfo])
    end
end

struct ContiguousAliasing{S} <: AbstractAliasing
    span::MemorySpan{S}
end
Base.hash(ainfo::ContiguousAliasing, h::UInt) = hash(ainfo.span, hash(:ContiguousAliasing, h))
memory_spans(a::ContiguousAliasing{S}) where S = MemorySpan{S}[a.span]
will_alias(x::ContiguousAliasing{S}, y::ContiguousAliasing{S}) where S =
    will_alias(x.span, y.span)
equivalent_structure(x::ContiguousAliasing{S}, y::ContiguousAliasing{S}) where S =
    x.span.len == y.span.len
struct IteratedAliasing{T} <: AbstractAliasing
    x::T
end
function aliasing(x::Array{T}) where T
    if isbitstype(T)
        S = CPURAMMemorySpace
        return ContiguousAliasing(MemorySpan{S}(pointer(x), sizeof(T)*length(x)))
    else
        # FIXME: Also ContiguousAliasing of container
        #return IteratedAliasing(x)
        error_unknown_aliasing(T, x)
        return UnknownAliasing()
    end
end
aliasing(x::Transpose) = aliasing(parent(x))
aliasing(x::Adjoint) = aliasing(parent(x))

# Element types are semantic parts of strided/triangular/diagonal descriptors.
# A source-loaded DataType's object hash is rank-local; resolve its qualified
# identity once during specialization, leaving a literal UInt on the hot path.
@generated function aliasing_element_tag(::Type{T}) where T
    return :($(hash(sprint(show, T; context=:module=>nothing))))
end

struct StridedAliasing{T,N,S} <: AbstractAliasing
    base_ptr::RemotePtr{Cvoid,S}
    ptr::RemotePtr{Cvoid,S}
    base_inds::NTuple{N,UnitRange{Int}}
    lengths::NTuple{N,Int}
    strides::NTuple{N,Int}
end
function Base.hash(a::StridedAliasing{T}, h::UInt) where T
    h = hash(aliasing_element_tag(T), hash(:StridedAliasing, h))
    h = hash(a.base_ptr, h)
    h = hash(a.ptr, h)
    h = hash(a.base_inds, h)
    h = hash(a.lengths, h)
    return hash(a.strides, h)
end
function memory_spans(a::StridedAliasing{T,N,S}) where {T,N,S}
    spans = MemorySpan{S}[]
    _memory_spans(a, spans, a.ptr, N)
    return spans
end
function _memory_spans(a::StridedAliasing{T,N,S}, spans, ptr, dim) where {T,N,S}
    lengths = a.lengths
    strides = a.strides

    if dim > 1
        for i in 1:lengths[dim]
            _memory_spans(a, spans, ptr, dim-1)
            ptr += sizeof(T)*strides[dim]
        end
    else
        push!(spans, MemorySpan{S}(ptr, sizeof(T)*lengths[1]))
        return
    end

    return spans
end
"""
    data_address(x::DenseArray) -> UInt64

The address of `x`'s first element, for aliasing and copy-span offsets. Defaults to
`pointer(x)`; GPU extensions override it where `pointer` has side effects
(CUDA.jl's and AMDGPU.jl's take stream ownership for the *active* stream, and
CUDA.jl's throws when that device cannot reach `x` without peer access), or
where it differs from the address their `aliasing` reports (Metal).
"""
data_address(x) = UInt64(pointer(x))

function aliasing(x::SubArray{T,N}) where {T,N}
    if isbitstype(T)
        p = parent(x)
        space = memory_space(p)
        S = typeof(space)
        base = data_address(p)
        parent_ptr = RemotePtr{Cvoid}(base, space)
        NA = ndims(p)
        raw_inds = parentindices(x)
        inds = ntuple(i->raw_inds[i] isa Integer ? (raw_inds[i]:raw_inds[i]) : UnitRange(raw_inds[i]), NA)
        # The view's first element, located from the parent's address
        first_offset = isempty(x) ? 0 : sum(ntuple(i->(first(inds[i]) - 1) * stride(p, i), NA))
        ptr = RemotePtr{Cvoid}(base + UInt64(first_offset * sizeof(T)), space)
        sz = ntuple(i->length(inds[i]), NA)
        return StridedAliasing{T,NA,S}(parent_ptr,
                                       ptr,
                                       inds,
                                       sz,
                                       strides(p))
    else
        # FIXME: Also ContiguousAliasing of container
        #return IteratedAliasing(x)
        error_unknown_aliasing(T, x)
        return UnknownAliasing()
    end
end
function equivalent_structure(x::StridedAliasing{T,N,S}, y::StridedAliasing{T,N,S}) where {T,N,S}
    x.base_inds == y.base_inds || return false
    x.lengths   == y.lengths   || return false
    x.strides   == y.strides   || return false
    # Compare the offset of the view into its parent, not the absolute pointers,
    # so views into different (but identically-shaped) parents match.
    return (x.ptr.addr - x.base_ptr.addr) == (y.ptr.addr - y.base_ptr.addr)
end
function will_alias(x::StridedAliasing{T1,N1,S1}, y::StridedAliasing{T2,N2,S2}) where {T1,T2,N1,N2,S1,S2}
    # Check if the base pointers are the same
    # FIXME: Conservatively incorrect via `unsafe_wrap` and friends
    if x.base_ptr != y.base_ptr
        return false
    end

    if T1 === T2 && N1 == N2 && may_alias(x.base_ptr.space, y.base_ptr.space)
        # Check if the base indices overlap
        for dim in 1:N1
            if ((x.base_inds[dim].stop) < (y.base_inds[dim].start) || (y.base_inds[dim].stop) < (x.base_inds[dim].start))
                return false
            end
        end
        return true
    else
        return invoke(will_alias, Tuple{Any, Any}, x, y)
    end
end
# TODO: We need to validate that the StridedAliasing is actually a subview of the ContiguousAliasing
will_alias(x::StridedAliasing{T,N,S}, y::ContiguousAliasing{S}) where {T,N,S} =
    x.base_ptr == y.span.ptr
will_alias(x::ContiguousAliasing{S}, y::StridedAliasing{T,N,S}) where {T,N,S} =
    will_alias(y, x)
# FIXME: Upgrade StridedAlisings to same number of dims

struct TriangularAliasing{T,S} <: AbstractAliasing
    ptr::RemotePtr{Cvoid,S}
    stride::Int
    isupper::Bool
    diagonal::Bool
end
function Base.hash(a::TriangularAliasing{T}, h::UInt) where T
    h = hash(aliasing_element_tag(T), hash(:TriangularAliasing, h))
    return hash(a.diagonal, hash(a.isupper, hash(a.stride, hash(a.ptr, h))))
end
function memory_spans(a::TriangularAliasing{T,S}) where {T,S}
    spans = MemorySpan{S}[]
    ptr = a.ptr
    for i in 1:a.stride
        if a.isupper
            span = MemorySpan(ptr, sizeof(T)*(i-(1-a.diagonal)))
        else
            diag_ptr = ptr + sizeof(T)*(i-1+(1-a.diagonal))
            span = MemorySpan(diag_ptr, sizeof(T)*(a.stride-i+1-(1-a.diagonal)))
        end
        if span.len > 0
            push!(spans, span)
        end
        ptr += sizeof(T) * a.stride
    end
    return spans
end
equivalent_structure(x::TriangularAliasing{T,S}, y::TriangularAliasing{T,S}) where {T,S} =
    x.stride == y.stride && x.isupper == y.isupper && x.diagonal == y.diagonal
function aliasing(x::UpperTriangular{T}) where T
    p = parent(x)
    space = memory_space(p)
    TriangularAliasing{T,typeof(space)}(RemotePtr{Cvoid}(UInt(pointer(p)), space), size(p, 1), true, true)
end
function aliasing(x::LowerTriangular{T}) where T
    p = parent(x)
    space = memory_space(p)
    TriangularAliasing{T,typeof(space)}(RemotePtr{Cvoid}(UInt(pointer(p)), space), size(p, 1), false, true)
end
function aliasing(x::UnitUpperTriangular{T}) where T
    p = parent(x)
    space = memory_space(p)
    TriangularAliasing{T,typeof(space)}(RemotePtr{Cvoid}(UInt(pointer(p)), space), size(p, 1), true, false)
end
function aliasing(x::UnitLowerTriangular{T}) where T
    p = parent(x)
    space = memory_space(p)
    TriangularAliasing{T,typeof(space)}(RemotePtr{Cvoid}(UInt(pointer(p)), space), size(p, 1), false, false)
end

struct DiagonalAliasing{T,S} <: AbstractAliasing
    ptr::RemotePtr{Cvoid,S}
    stride::Int
end
Base.hash(a::DiagonalAliasing{T}, h::UInt) where T =
    hash(a.stride, hash(a.ptr, hash(aliasing_element_tag(T), hash(:DiagonalAliasing, h))))
function memory_spans(a::DiagonalAliasing{T,S}) where {T,S}
    spans = MemorySpan{S}[]
    ptr = a.ptr
    for i in 1:a.stride
        push!(spans, MemorySpan(ptr, sizeof(T)))
        ptr += sizeof(T) * (a.stride+1)
    end
    return spans
end
function aliasing(x::AbstractMatrix{T}, ::Type{Diagonal}) where T
    ptr = reinterpret(Ptr{Cvoid}, pointer(parent(x)))
    S = memory_space(x)
    rptr = RemotePtr{Cvoid}(ptr, S)
    return DiagonalAliasing{T,typeof(S)}(rptr, size(parent(x), 1))
end
equivalent_structure(x::DiagonalAliasing{T,S}, y::DiagonalAliasing{T,S}) where {T,S} =
    x.stride == y.stride
# FIXME: Bidiagonal
# FIXME: Tridiagonal

function will_alias(x, y)
    # N.B. The parentheses are load-bearing: `&&` binds tighter than `||`, so
    # `x isa NoAliasing || y isa NoAliasing && return false` parses as
    # `x isa NoAliasing || (y isa NoAliasing && return false)` and falls
    # through without returning whenever `x` is the special ainfo. Today that
    # still yields the right answer for `NoAliasing` (its `memory_spans` is
    # empty, so the span loop below is vacuous) and `UnknownAliasing` is
    # unreachable (every site that would return it throws
    # `error_unknown_aliasing` first) -- but the `UnknownAliasing` fallthrough
    # would answer `false` for operands in different memory spaces, since
    # `may_alias` rejects those, and "cannot determine aliasing" must be
    # conservative (`true`), never an under-approximation that drops a
    # dependency.
    (x isa NoAliasing || y isa NoAliasing) && return false
    (x isa UnknownAliasing || y isa UnknownAliasing) && return true
    # FIXME: Support mixed-space span sets (for nested data structures)
    x_spans = memory_spans(x)::Vector{<:MemorySpan}
    y_spans = memory_spans(y)::Vector{<:MemorySpan}
    return will_alias(x_spans, y_spans)
end
function will_alias(x_spans::Vector{MemorySpan{Sx}}, y_spans::Vector{MemorySpan{Sy}}) where {Sx,Sy}
    # Quick check if spaces can alias
    if !isempty(x_spans) && !isempty(y_spans)
        x_space = x_spans[1].ptr.space
        y_space = y_spans[1].ptr.space
        if !may_alias(x_space, y_space)
            return false
        end
    end

    # Check all spans against each other
    for x_span in x_spans, y_span in y_spans
        if will_alias(x_span, y_span)
            return true
        end
    end
    return false
end
function will_alias(x_span::MemorySpan, y_span::MemorySpan)
    may_alias(x_span.ptr.space, y_span.ptr.space) || return false
    # FIXME: Allow pointer conversion instead of just failing
    @assert x_span.ptr.space == y_span.ptr.space "Memory spans are in different spaces: $(x_span.ptr.space) vs. $(y_span.ptr.space)"
    x_end = x_span.ptr + x_span.len - 1
    y_end = y_span.ptr + y_span.len - 1
    return x_span.ptr <= y_end && y_span.ptr <= x_end
end

### Unsafe Free

unsafe_free!(x::Chunk) = remotecall_fetch(root_worker_id(x), x) do x
    unsafe_free!(unwrap(x))
    return
end
unsafe_free!(x::DTask) = unsafe_free!(fetch(x; move_value=false, unwrap=false))
# CPU `Array`s can only be freed if we allocated their backing memory via
# `Libc.malloc` (see `alloc_libc_array`); freeing arbitrary Julia-allocated
# `Array`s is not possible (and would be unsafe). `_libc_finalize!` only frees
# allocations present in our objectid registry, so this is a no-op for plain
# `Array`s.
unsafe_free!(x::Array) = _libc_finalize!(x)
unsafe_free!(x) = nothing # Do nothing by default
