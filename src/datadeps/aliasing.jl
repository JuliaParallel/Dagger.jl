import Graphs: SimpleDiGraph, add_edge!, add_vertex!, inneighbors, outneighbors, nv,
               weakly_connected_components, topological_sort_by_dfs, vertices

export In, Out, InOut, Deps, spawn_datadeps

#=
==============================================================================
                    DATADEPS ALIASING AND DATA MOVEMENT SYSTEM
==============================================================================

This file implements the data dependencies system for Dagger tasks, which allows
tasks to access their arguments in a controlled manner. The system maintains
data coherency across distributed workers by tracking aliasing relationships
and orchestrating data movement operations.

OVERVIEW:
---------
The datadeps system enables parallel execution of tasks that modify shared data
by analyzing memory aliasing relationships and scheduling appropriate data 
transfers. The core challenge is maintaining coherency when aliased data (e.g., 
an array and its views) needs to be accessed by tasks running on different workers.

KEY CONCEPTS:
-------------

1. ALIASING ANALYSIS:
   - Every mutable argument is analyzed for its memory access pattern
   - Memory spans are computed to determine which bytes in memory are accessed
   - Arguments that access overlapping memory spans are considered "aliasing"
   - Examples: An array A and view(A, 2:3, 2:3) alias each other

2. DATA LOCALITY TRACKING:
   - The system tracks where the "source of truth" for each piece of data lives
   - As tasks execute and modify data, the source of truth may move between workers
   - Each argument can have its own independent source of truth location

3. ALIASED OBJECT MANAGEMENT:
   - When copying arguments between workers, the system tracks "aliased objects"
   - This ensures that if both an array and its view need to be copied to a worker,
     only one copy of the underlying array is made, with the view pointing to it
   - The aliased_object!() and move_rewrap() functions manage this sharing

ALIASING INFO:
--------------

The system uses different types of aliasing info to represent different types of
aliasing relationships:

- ContiguousAliasing: Single contiguous memory region (e.g., full array)
- StridedAliasing: Multiple non-contiguous regions (e.g., SubArray)
- DiagonalAliasing: Diagonal elements only (e.g., Diagonal(A))
- TriangularAliasing: Triangular regions (e.g., UpperTriangular(A))

Any two aliasing objects can be compared using the will_alias function to
determine if they overlap. Additionally, any aliasing object can be converted to
a vector of memory spans, which represents the contiguous regions of memory that
the aliasing object covers.

DATA MOVEMENT FUNCTIONS:
------------------------

move!(dep_mod, to_space, from_space, to, from):
- The core in-place data movement function
- dep_mod specifies which part of the data to copy (identity, UpperTriangular, etc.)
- Supports partial copies via RemainderAliasing dependency modifiers

move_rewrap(...):
- Handles copying of wrapped objects (SubArrays, ChunkViews)
- Ensures aliased objects are reused on destination worker

read/write_remainder!(...):
- Read/write a span of memory from an object to/from a buffer
- Used by move! to copy the remainder of an aliased object

THE DISTRIBUTED ALIASING PROBLEM:
---------------------------------

In a multithreaded environment, aliasing "just works" because all tasks operate
on the user-provided memory. However, in a distributed environment, arguments
must be copied between workers, which breaks aliasing relationships if care is
not taken.

Consider this scenario:
```julia
A = rand(4, 4)
vA = view(A, 2:3, 2:3)

Dagger.spawn_datadeps() do
    Dagger.@spawn inc!(InOut(A), 1)    # Task 1: increment all of A
    Dagger.@spawn inc!(InOut(vA), 2)   # Task 2: increment view of A
end
```

MULTITHREADED BEHAVIOR (WORKS):
- Both tasks run on the same worker
- They operate on the same memory, with proper dependency tracking
- Task dependencies ensure correct ordering (e.g., Task 1 then Task 2)

DISTRIBUTED BEHAVIOR (THE PROBLEM):
- Each argument must be copied to the destination worker
- Without special handling, we would copy A and vA independently to another worker
- This creates two separate arrays, breaking the aliasing relationship between A and vA

THE SOLUTION - PARTIAL DATA MOVEMENT:
-------------------------------------

The datadeps system solves this by:

1. UNIFIED ALLOCATION:
   - When copying aliased objects, ensure only one underlying array exists per worker
   - Use aliased_object!() to detect and reuse existing allocations
   - Views on the destination worker point to the shared underlying array

2. PARTIAL DATA TRANSFER:
   - Instead of copying entire objects, only transfer the "dirty" regions
   - This prevents overwrites of data that has already been updated by another task
   - This also minimizes network traffic and overall copy time
   - Uses the move!(dep_mod, ...) function with RemainderAliasing dependency modifiers

3. REMAINDER TRACKING:
   - When a task needs the full object, copy partial regions as needed
   - When a partial region is updated, track what parts still need updating
   - This preserves all updates while avoiding overwrites

EXAMPLE EXECUTION FLOW:
-----------------------

Given: A = 4x4 array, vA = view(A, 2:3, 2:3)
Tasks: T1 modifies InOut(A), T2 modifies InOut(vA)

1. INITIAL STATE:
   - A and vA both exist on worker0 (main worker)
   - A's data_locality = worker0, vA's data_locality = worker0

2. T1 SCHEDULED ON WORKER1:
   - Copy A from worker0 to worker1
   - T1 executes, modifying all of A on worker1
   - Update: A's data_locality = worker1, A is now "dirty" on worker1

3. T2 SCHEDULED ON WORKER2:
   - T2 needs vA, but vA aliases with A (which was modified by T1)
   - Copy vA-region of A from worker1 to worker2
   - This is a PARTIAL copy - only the 2:3, 2:3 region
   - Create vA on worker2 pointing to the appropriate region of A
   - T2 executes, modifying vA region on worker2
   - Update: vA's data_locality = worker2

4. FINAL SYNCHRONIZATION:
   - Need to copy-back A and vA to worker0
   - A needs to be assembled from: worker1 (non-vA regions of A) + worker2 (vA region of A)
   - REMAINDER COPY: Copy non-vA regions from worker1 to worker0
   - REMAINDER COPY: Copy vA region from worker2 to worker0

REMAINDER COMPUTATION:
----------------------

Remainder computation involves:
1. Computing memory spans for all overlapping aliasing objects
2. Finding the set difference: full_object_spans - updated_spans
3. Creating a RemainderAliasing object representing the difference between spans
4. Performing one or more move! calls with this RemainderAliasing object to copy only needed data
=#

"Specifies a read-only dependency."
struct In{T}
    x::T
end
"Specifies a write-only dependency."
struct Out{T}
    x::T
end
"Specifies a read-write dependency."
struct InOut{T}
    x::T
end
"Specifies one or more dependencies."
struct Deps{T,DT<:Tuple}
    x::T
    deps::DT
end
Deps(x, deps...) = Deps(x, deps)

chunktype(::In{T}) where T = T
chunktype(::Out{T}) where T = T
chunktype(::InOut{T}) where T = T
chunktype(::Deps{T,DT}) where {T,DT} = T

"""
    unwrap_inout(arg) -> (arg, deps)

Strips any `In`/`Out`/`InOut`/`Deps` wrapper from `arg`, returning the bare
value together with its dependencies as a *tuple* of `(dep_mod, readdep,
writedep)` triples. A bare (unwrapped) value is a read dependency with
`identity` as its `dep_mod`.

N.B. The dependencies are a tuple, not a `Vector{Tuple}`: `Deps` stores its
sub-dependencies as a `Tuple` already, and every consumer only iterates the
result, so keeping it a tuple makes the whole thing inferrable and keeps the
common single-dependency case off the heap.
"""
function unwrap_inout(arg)
    if arg isa In
        return arg.x, ((identity, true, false),)
    elseif arg isa Out
        return arg.x, ((identity, false, true),)
    elseif arg isa InOut
        return arg.x, ((identity, true, true),)
    elseif arg isa Deps
        return arg.x, _unwrap_deps(arg.deps)
    else
        return arg, ((identity, true, false),)
    end
end
# Flatten `Deps`' sub-dependencies: each sub-dependency contributes its own
# unwrapped value as the `dep_mod` for every triple it produces.
_unwrap_deps(::Tuple{}) = ()
@inline function _unwrap_deps(deps::Tuple)
    dep_mod, inner_deps = unwrap_inout(first(deps))
    head = map(d->(dep_mod, d[2], d[3]), inner_deps)
    return (head..., _unwrap_deps(Base.tail(deps))...)
end

_identity_hash(arg, h::UInt=UInt(0)) = ismutable(arg) ? objectid(arg) : hash(arg, h)
_identity_hash(arg::Chunk, h::UInt=UInt(0)) = hash(arg.handle, hash(:Chunk, h))
_identity_hash(arg::SubArray, h::UInt=UInt(0)) = hash(arg.indices, hash(arg.offset1, hash(arg.stride1, _identity_hash(arg.parent, h))))
_identity_hash(arg::CartesianIndices, h::UInt=UInt(0)) = hash(arg.indices, hash(typeof(arg), h))

"""
    ChunkAinfoMemo

Per-region memo for the aliasing info of a `Chunk` / `ChunkView`.

A chunk's aliasing info cannot be computed locally: under Distributed it takes a
`remotecall_fetch` to the owner, and under MPI a broadcast from the owner that
every rank has to join. Datadeps asks the same question repeatedly while planning
one region -- once per unique argument to build the dependency DAG, again for
every slot (`aliased_object!`, `aliasing!`), and again for the write-back
epilogue -- so left unmemoized a single region spends hundreds of round-trips
re-deriving a handful of distinct answers. Under MPI each of those is a
*global synchronization point*, which is what makes replicated planning scale
poorly with rank count.

Memoization is per-region because aliasing info describes where a value's memory
currently is: stable while one region plans (datadeps copies into existing
buffers, it never relocates a live argument), but a chunk allocated by a later
region may well reuse a freed address.

Keys (`ainfo_memo_key`) combine the argument's identity, the dependency modifier
and the acceleration, and are identical on every rank (chunk handles hash by rank
+ id). Uniform keys are what makes the memo safe under SPMD replay: every rank
hits and misses on exactly the same calls, so the broadcasts that remain are
still reached collectively by all ranks.
"""
struct ChunkAinfoMemo
    entries::Dict{UInt,AbstractAliasing}
    lock::ReentrantLock
end
ChunkAinfoMemo() = ChunkAinfoMemo(Dict{UInt,AbstractAliasing}(), ReentrantLock())

const CHUNK_AINFO_MEMO = ScopedValue{Union{ChunkAinfoMemo,Nothing}}(nothing)

"The memo key for `arg`'s aliasing info under `dep_mod`; see `ChunkAinfoMemo`."
ainfo_memo_key(arg, dep_mod) = ainfo_memo_key(_identity_hash(arg), dep_mod)

"""
    ainfo_memo_key(idhash::UInt, dep_mod) -> UInt

The memo key for an argument whose identity hash is already known (an indirect
handle, e.g. an MPI wire value, keys on the chunk it stands in for).

The current acceleration is part of the key because the memo answers "what does
*this* acceleration say the aliasing is". Under MPI the acceleration-level answer
is the owner's local answer rank-stamped and broadcast, and it is derived by
re-asking the *default* acceleration for the raw local one -- a nested query with
the same argument. Keying both alike lets the outer, uniform answer be displaced
by the inner, rank-local one: the owner then returns an unstamped span while
every other rank holds the stamped one, and the region fails its uniformity check
(or, with checks off, mistakes two ranks' buffers for the same memory).
"""
ainfo_memo_key(idhash::UInt, dep_mod) =
    hash(accel_kind(current_acceleration()), hash(dep_mod, idhash))

"Run `f` (a chunk-aliasing computation) at most once per region per `(arg, dep_mod)`."
memoized_chunk_aliasing(f, arg, dep_mod) =
    memoized_ainfo(f, ainfo_memo_key(arg, dep_mod))

"""
    memoized_ainfo(f, key::UInt)

`memoized_chunk_aliasing` for callers that hold a key rather than the argument
itself, which is how an indirect handle (e.g. an MPI wire value standing in for a
chunk) reuses the entry already computed for the chunk it came from.
"""
function memoized_ainfo(f, key::UInt)
    memo = CHUNK_AINFO_MEMO[]
    memo === nothing && return f()
    @lock memo.lock begin
        cached = get(memo.entries, key, nothing)
        cached === nothing || return cached
    end
    # Computed outside the lock: it blocks on the owner, and under parallel
    # partition planning holding the lock across that would serialize planners.
    # Two planners racing on one key both compute; the loser's result is dropped.
    ainfo = f()
    @lock memo.lock begin
        return get!(memo.entries, key, ainfo)
    end
end

"""
    memoize_ainfo!(key::UInt, ainfo) -> AbstractAliasing

Record `ainfo` as the region's answer for `key`, for a caller that obtained it
some other way than by asking `memoized_ainfo` -- a batch exchange
(`batch_aliasing`) resolves many arguments at once, and seeding its results here
is what keeps the rest of planning from re-deriving them one collective at a
time. Returns the entry in force, which is the existing one if any (a batch never
contradicts what has already been computed).
"""
function memoize_ainfo!(key::UInt, ainfo::AbstractAliasing)
    memo = CHUNK_AINFO_MEMO[]
    memo === nothing && return ainfo
    @lock memo.lock begin
        return get!(memo.entries, key, ainfo)
    end
end

"Whether the region memo already holds an answer for `key` (see `memoize_ainfo!`)."
function has_memoized_ainfo(key::UInt)
    memo = CHUNK_AINFO_MEMO[]
    memo === nothing && return false
    @lock memo.lock return haskey(memo.entries, key)
end

struct ArgumentWrapper
    arg
    dep_mod
    hash::UInt

    function ArgumentWrapper(arg, dep_mod)
        h = hash(dep_mod)
        h = _identity_hash(arg, h)
        @check_uniform(h, arg)
        return new(arg, dep_mod, h)
    end
end
Base.hash(aw::ArgumentWrapper, h::UInt) = hash(aw.hash, hash(:ArgumentWrapper, h))
Base.:(==)(aw1::ArgumentWrapper, aw2::ArgumentWrapper) =
    aw1.hash == aw2.hash
Base.isequal(aw1::ArgumentWrapper, aw2::ArgumentWrapper) =
    aw1.hash == aw2.hash

struct DataDepsTaskDependency
    arg_w::ArgumentWrapper
    readdep::Bool
    writedep::Bool
end
DataDepsTaskDependency(arg, dep) =
    DataDepsTaskDependency(ArgumentWrapper(arg, dep[1]), dep[2], dep[3])

"""
    TaskArgInfo

Flat, concrete per-argument record produced by `populate_task_info!` into
`DataDepsState`'s per-task scratch vectors. The argument's dependencies live in
`state.scratch_deps[dep_start:dep_stop]`. Replaces the former heterogeneous
tuple of `TypedDataDepsTaskArgument{T,N}`s, which forced every planning
traversal to re-box tuple elements and copy the whole tuple across each
dynamic closure boundary.
"""
struct TaskArgInfo
    arg::Any        # unwrapped argument, or its tracking Chunk when aliasing
    pos::ArgPosition
    may_alias::Bool
    inplace_move::Bool
    dep_start::Int
    dep_stop::Int
end
arg_deps_range(info::TaskArgInfo) = info.dep_start:info.dep_stop

# Self-contained per-argument record for logging payloads: the scratch
# `TaskArgInfo`s reference `state.scratch_deps` by index and are recycled per
# task, so log consumers get a snapshot with the deps materialized inline.
struct LoggedTaskArg
    arg::Any
    pos::ArgPosition
    may_alias::Bool
    inplace_move::Bool
    deps::Vector{DataDepsTaskDependency}
end
logged_task_args(deps_vec::Vector{DataDepsTaskDependency}, infos::Vector{TaskArgInfo}) =
    [LoggedTaskArg(i.arg, i.pos, i.may_alias, i.inplace_move,
                   deps_vec[arg_deps_range(i)]) for i in infos]

"A logical copy whose disjoint pieces may execute concurrently."
struct CopyBatchOwner
    tasks::Vector{DTask}
    function CopyBatchOwner(tasks::Vector{DTask})
        @assert length(tasks) > 1
        new(tasks)
    end
end
const WriterProducer = Union{DTask,CopyBatchOwner}

@inline function append_producer_syncdeps!(syncdeps, task::DTask)
    push!(syncdeps, ThunkSyncdep(task))
    return
end
function append_producer_syncdeps!(syncdeps, batch::CopyBatchOwner)
    for task in batch.tasks
        push!(syncdeps, ThunkSyncdep(task))
    end
    return
end

struct HistoryEntry
    ainfo::AliasingWrapper
    space::MemorySpace
    write_num::Int
    # Producer of this write/copy. Remainder syncdeps wait on this task
    # directly instead of re-resolving through live `ainfos_owner`, which may
    # later name a different task for the same ainfo or miss the producer when
    # only an overlapping ainfo is consulted.
    task::WriterProducer
end

mutable struct AliasedObjectCacheStore
    accel::Acceleration
    keys::Vector{AbstractAliasing}
    derived::Dict{AbstractAliasing,AbstractAliasing}
    stored::Dict{MemorySpace,Set{AbstractAliasing}}
    values::Dict{MemorySpace,Dict{AbstractAliasing,Chunk}}
    # The aliasing of each buffer in `values`, *in the space that holds it*.
    # `set_stored!` computes this anyway (it registers the buffer in `derived`),
    # so retaining it is free -- and it is the only rank-uniform description of
    # a buffer's own extent available after planning, since recomputing it means
    # calling `aliasing`, a collective under SPMD. See `gather_free_syncdeps!`.
    # Only Datadeps-allocated copies get an entry; the user's originals (added
    # by `set_key_stored!`) do not, as they are never freed.
    value_ainfos::Dict{MemorySpace,Dict{AbstractAliasing,AbstractAliasing}}
    # The `(space, key)` pairs identifying the user's original data, as opposed
    # to Datadeps-allocated copies. A `key` ainfo is recorded here at the space
    # where it is first registered (its source space, see `set_key_stored!`),
    # which is exactly where its value is the user's own object -- and at any
    # other space whose slot turned out to be the user's object as well (see
    # `slot_holds_value`). Every other space holding that key is a copy we
    # allocated and may free.
    originals::Set{Tuple{MemorySpace,AbstractAliasing}}
    # Copies whose own (destination-side) ainfo has not been computed yet, as
    # `key => copy`. See `resolve_pending!`.
    pending::Vector{Pair{AbstractAliasing,Chunk}}
end
AliasedObjectCacheStore(accel::Acceleration) =
    AliasedObjectCacheStore(accel,
                            Vector{AbstractAliasing}(),
                            Dict{AbstractAliasing,AbstractAliasing}(),
                            Dict{MemorySpace,Set{AbstractAliasing}}(),
                            Dict{MemorySpace,Dict{AbstractAliasing,Chunk}}(),
                            Dict{MemorySpace,Dict{AbstractAliasing,AbstractAliasing}}(),
                            Set{Tuple{MemorySpace,AbstractAliasing}}(),
                            Vector{Pair{AbstractAliasing,Chunk}}())

"""
    resolve_pending!(cache) -> Bool

Give every copy recorded by `set_stored!` its `derived` entry, returning whether
there was anything to do.

`set_stored!` defers this because obtaining a copy's own ainfo is expensive
exactly where it is least likely to be needed. The ainfo describes pointer spans
in the destination space, so under MPI only the destination rank can compute it
and it has to be broadcast to every other rank -- a second rendezvous per slot,
on top of the transfer, which measured as about a quarter of `distribute_task!`
for a 2-rank stencil sweep. What it buys is the ability to recognize a copy when
that copy is itself the *source* of a later move, so that both hops share one
cache key. Regions that never take a second hop -- the common case -- never need
it at all.

Deferring is safe under SPMD because the trigger is uniform: `derived` and the
ainfo being looked up are rank-uniform, so every rank misses, and resolves, at
the same point and in the same order.
"""
function resolve_pending!(cache::AliasedObjectCacheStore)
    isempty(cache.pending) && return false
    # Task-local scratch: snapshotting into a fresh `Vector` every call (here,
    # and for `values`/`dep_mods` below) added up under an iterative workload
    # that resolves a pending batch every sweep. Safe to reuse because
    # `cache.pending` is cleared before any call that could re-enter this
    # function (see the module docstring on deferred resolution being
    # SPMD-safe), so there is nothing left to alias by the time that could
    # happen.
    entries = @reusable_vector :resolve_pending_entries Pair{AbstractAliasing,Chunk} nothing 32
    append!(entries, cache.pending)
    empty!(cache.pending)
    @opcounter :aliasing_resolve_pending
    @opcounter :aliasing_resolve_pending_entries length(entries)
    # Resolved as a batch: the whole point of deferring was to not pay a
    # rendezvous per copy, which asking one at a time here would reintroduce.
    values = @reusable_vector :resolve_pending_values Chunk nothing 32
    dep_mods = @reusable_vector :resolve_pending_dep_mods Any nothing 32
    for (_, value) in entries
        push!(values, value)
        push!(dep_mods, identity)
    end
    for (i, value_ainfo) in enumerate(batch_ainfos(cache.accel, values, dep_mods))
        key, value = entries[i]
        # Copies under a `CopyKey` are never looked up by aliasing.
        key isa CopyKey || (cache.derived[value_ainfo] = key)
        # Keep `value_ainfo` around: this is the one point where the buffer's own
        # aliasing is computed on every rank, and the free loop needs it later.
        ainfos_dict = get!(Dict{AbstractAliasing,AbstractAliasing}, cache.value_ainfos, memory_space(value))
        ainfos_dict[key] = value_ainfo
    end
    return true
end

"`cache.derived[ainfo]`, resolving deferred copies first, or `nothing` if absent."
function derived_key(cache::AliasedObjectCacheStore, ainfo::AbstractAliasing)
    key = get(cache.derived, ainfo, nothing)
    key === nothing || return key
    resolve_pending!(cache) || return nothing
    return get(cache.derived, ainfo, nothing)
end

"""
    is_original(cache, space, ainfo) -> Bool

Whether `cache.values[space][ainfo]` holds the user's original data (which must
never be freed) rather than a Datadeps-allocated copy. True at the `key` ainfo's
source space (recorded by `set_key_stored!`), and at any other space whose slot
is the user's own object (recorded by `set_stored!`; see `slot_holds_value`).
"""
is_original(cache::AliasedObjectCacheStore, space::MemorySpace, ainfo::AbstractAliasing) =
    (space, ainfo) in cache.originals

function is_stored(cache::AliasedObjectCacheStore, space::MemorySpace, ainfo::AbstractAliasing)
    if !haskey(cache.stored, space)
        return false
    end
    key = derived_key(cache, ainfo)
    key === nothing && return false
    return key in cache.stored[space]
end
function is_key_present(cache::AliasedObjectCacheStore, space::MemorySpace, ainfo::AbstractAliasing)
    return derived_key(cache, ainfo) !== nothing
end
function get_stored(cache::AliasedObjectCacheStore, space::MemorySpace, ainfo::AbstractAliasing)
    key = derived_key(cache, ainfo)
    @assert key !== nothing "Cache does not have derived ainfo $ainfo"
    return cache.values[space][key]
end
# `original` marks `value` as the user's own object rather than a copy (see
# `slot_holds_value`): it is then never freed, and needs no destination-side
# ainfo of its own, since its memory is the key's.
function set_stored!(cache::AliasedObjectCacheStore, dest_space::MemorySpace, value::Chunk, ainfo::AbstractAliasing, original::Bool=false)
    @assert !is_stored(cache, dest_space, ainfo) "Cache already has derived ainfo $ainfo"
    @check_uniform(value)
    @check_uniform(original)
    key = cache.derived[ainfo]
    if original
        push!(cache.originals, (dest_space, key))
    else
        push!(cache.pending, key => value)
    end
    push!(get!(Set{AbstractAliasing}, cache.stored, dest_space), key)
    values_dict = get!(Dict{AbstractAliasing,Chunk}, cache.values, dest_space)
    values_dict[key] = value
    return
end

"""
    stored_value_ainfo(cache, space, key) -> Union{AbstractAliasing,Nothing}

The aliasing of the buffer `cache.values[space][key]` *in `space`*, as recorded
by `set_stored!` when the buffer was allocated (possibly deferred; see
`resolve_pending!`). `nothing` for the user's original data, which never gets
one (and is never freed).

This is deliberately a lookup rather than a fresh `aliasing` call: under uniform
(SPMD) execution `aliasing` is a collective, so the buffer's extent cannot be
recomputed once planning is over. A miss instead resolves any batch of copies
still pending, exactly like `derived_key` -- the free loop may be the first
thing to ask about a copy that no other lookup happened to flush already.
"""
function stored_value_ainfo(cache::AliasedObjectCacheStore, space::MemorySpace, key::AbstractAliasing)
    ainfos = get(cache.value_ainfos, space, nothing)
    value = ainfos === nothing ? nothing : get(ainfos, key, nothing)
    value === nothing || return value
    resolve_pending!(cache) || return nothing
    ainfos = get(cache.value_ainfos, space, nothing)
    ainfos === nothing && return nothing
    return get(ainfos, key, nothing)
end
function set_key_stored!(cache::AliasedObjectCacheStore, space::MemorySpace, ainfo::AbstractAliasing, value::Chunk)
    @check_uniform(value)
    push!(cache.keys, ainfo)
    cache.derived[ainfo] = ainfo
    # A key is first registered at the space where the original object lives, so
    # `value` here is the user's own data; record it so it's never freed.
    push!(cache.originals, (space, ainfo))
    push!(get!(Set{AbstractAliasing}, cache.stored, space), ainfo)
    values_dict = get!(Dict{AbstractAliasing,Chunk}, cache.values, space)
    values_dict[ainfo] = value
    return
end

"""
    CopyKey(id)

Cache key of a copy made for a value whose aliasing has no identity (see
`aliasing_has_identity`). Never looked up by aliasing, only walked by teardown,
whose free of it waits for every task that used its slot (see `UnkeyedSlots`).
"""
struct CopyKey <: AbstractAliasing
    id::Int
end
Base.hash(key::CopyKey, h::UInt) = hash(key.id, hash(:CopyKey, h))
memory_spans(::CopyKey) = MemorySpan{CPURAMMemorySpace}[]

"""
    aliasing_has_identity(ainfo) -> Bool

Whether `ainfo` distinguishes the object it describes from every other object.
`false` for aliasings that compare equal for all values (`NoAliasing`, an empty
`CombinedAliasing`); the object cache cannot key such values by their aliasing.
"""
aliasing_has_identity(::AbstractAliasing) = true
aliasing_has_identity(::NoAliasing) = false
aliasing_has_identity(ca::CombinedAliasing) = any(aliasing_has_identity, ca.sub_ainfos)
aliasing_has_identity(w::AliasingWrapper) = aliasing_has_identity(w.inner)

# Records `value` as a Datadeps-allocated copy under a fresh key. It is not an
# original (so it is freed) and not in `derived` (nothing can look it up).
function set_copy_stored!(cache::AliasedObjectCacheStore, space::MemorySpace, value::Chunk)
    @check_uniform(value)
    key = CopyKey(length(cache.keys) + 1)
    push!(cache.keys, key)
    push!(get!(Set{AbstractAliasing}, cache.stored, space), key)
    values_dict = get!(Dict{AbstractAliasing,Chunk}, cache.values, space)
    values_dict[key] = value
    push!(cache.pending, key => value)
    return
end

struct AliasedObjectCache
    accel::Acceleration
    space::MemorySpace
    chunk::Chunk
end
function is_stored(cache::AliasedObjectCache, ainfo::AbstractAliasing)
    wid = root_worker_id(cache.chunk)
    if wid != myid()
        return remotecall_fetch(is_stored, wid, cache, ainfo)
    end
    cache_raw = unwrap(cache.chunk)::AliasedObjectCacheStore
    return is_stored(cache_raw, cache.space, ainfo)
end
function is_key_present(cache::AliasedObjectCache, space::MemorySpace, ainfo::AbstractAliasing)
    wid = root_worker_id(cache.chunk)
    if wid != myid()
        return remotecall_fetch(is_key_present, wid, cache, space, ainfo)
    end
    cache_raw = unwrap(cache.chunk)::AliasedObjectCacheStore
    return is_key_present(cache_raw, space, ainfo)
end
function get_stored(cache::AliasedObjectCache, ainfo::AbstractAliasing)
    wid = root_worker_id(cache.chunk)
    if wid != myid()
        return remotecall_fetch(get_stored, wid, cache, ainfo)
    end
    cache_raw = unwrap(cache.chunk)::AliasedObjectCacheStore
    return get_stored(cache_raw, cache.space, ainfo)
end

function set_stored!(accel::DistributedAcceleration, cache::AliasedObjectCache, value::Chunk, ainfo::AbstractAliasing, original::Bool=false)
    wid = root_worker_id(cache.chunk)
    if wid != myid()
        return remotecall_fetch(set_stored!, wid, accel, cache, value, ainfo, original)
    end
    cache_raw = unwrap(cache.chunk)::AliasedObjectCacheStore
    set_stored!(cache_raw, cache.space, value, ainfo, original)
    return
end

function set_copy_stored!(cache::AliasedObjectCache, value::Chunk)
    wid = root_worker_id(cache.chunk)
    if wid != myid()
        return remotecall_fetch(set_copy_stored!, wid, cache, value)
    end
    set_copy_stored!(unwrap(cache.chunk)::AliasedObjectCacheStore, cache.space, value)
    return
end

function set_key_stored!(accel::DistributedAcceleration, cache::AliasedObjectCache, space::MemorySpace, ainfo::AbstractAliasing, value::Chunk)
    wid = root_worker_id(cache.chunk)
    if wid != myid()
        return remotecall_fetch(set_key_stored!, wid, accel, cache, space, ainfo, value)
    end
    cache_raw = unwrap(cache.chunk)::AliasedObjectCacheStore
    set_key_stored!(cache_raw, space, ainfo, value)
end

# Concrete arrays and registered wrappers retain their existing cache path.
# Unknown declared types are checked on their owner, where their value is known.
function slot_metadata_needs_check(::Type{T}) where T
    type_may_alias(T) || return false
    isconcretetype(T) || return true
    return isstructtype(T) && !ismutabletype(T) && !isbitstype(T) &&
           !(T <: AbstractArray) && move_rewrap_child_types(T) === nothing
end
slot_metadata_needs_check(::Type{C}) where {T,C<:Chunk{T}} = slot_metadata_needs_check(T)

# Aliasing already identifies the mutable payload. Only immutable metadata must
# match; payload contents may have changed since the source was registered.
leaf_metadata_equal(x, y) = false
leaf_metadata_equal(x::String, y::String) = isequal(x, y)
leaf_metadata_equal(x::Type, y::Type) = x === y
leaf_metadata_equal(x::Symbol, y::Symbol) = x === y
function leaf_metadata_equal(x::T, y::T) where T
    type_may_alias(T) || return isequal(x, y)
    ismutabletype(T) && return true
    isbitstype(T) && return x === y
    isstructtype(T) || return x === y
    for i in 1:fieldcount(T)
        isdefined(x, i) == isdefined(y, i) || return false
        isdefined(x, i) || continue
        leaf_metadata_equal(getfield(x, i), getfield(y, i)) || return false
    end
    return true
end
function leaf_metadata_matches_chunk(x, original::Chunk)
    value = x isa Chunk ? unwrap(x) : x
    return !slot_metadata_needs_check(typeof(value)) || leaf_metadata_equal(value, unwrap(original))
end
function reject_aliased_leaf_metadata(::Type{T}) where T
    throw(ArgumentError("Aliased leaf values of type $T have different metadata. " *
                        "Define Dagger.move_rewrap_parts and Dagger.move_rewrap_build " *
                        "(plus the MPI metadata hooks when using MPI) to rebuild " *
                        "each wrapper around the shared storage."))
end
function check_aliased_leaf_metadata!(accel::Acceleration, cache::AliasedObjectCache,
                                      x, ainfo::AbstractAliasing, x_space::MemorySpace)
    source_cache = AliasedObjectCache(accel, x_space, cache.chunk)
    original = get_stored(source_cache, ainfo)
    owner = root_worker_id(original)
    matches = owner == myid() ? leaf_metadata_matches_chunk(x, original) :
              remotecall_fetch(leaf_metadata_matches_chunk, owner, x, original)
    matches || reject_aliased_leaf_metadata(typeof(x))
    return
end

function aliased_object!(f, cache::AliasedObjectCache, x; ainfo=aliasing(cache.accel, x, identity))
    # An aliasing without identity (`NoAliasing`, an empty `CombinedAliasing`,
    # ...) is equal for every value that has it, so it cannot be the cache key:
    # the second distinct argument would be handed the first one's slot. There is
    # no aliasing to preserve, so each value gets its own copy, which is recorded
    # under a fresh key so that region teardown still frees it.
    (describes_memory(ainfo)::Bool && aliasing_has_identity(ainfo)) || return aliased_object_unkeyed!(f, cache, x)
    x_space = memory_space(x)
    if !is_key_present(cache, x_space, ainfo)
        # Preserve the object's memory-space/processor pairing when inserting
        # the source key. Using bare `tochunk(x)` defaults to OSProc, which can
        # incorrectly wrap GPU-backed objects as CPU chunks.
        x_chunk = x isa Chunk ? x : tochunk(x, first(processors(x_space)))
        set_key_stored!(cache.accel, cache, x_space, ainfo, x_chunk)
    end
    if is_stored(cache, ainfo)
        # In-place slots return the requested object in `generate_slot!`.
        # Cross-space leaf reuse must not substitute another wrapper's header.
        if slot_metadata_needs_check(typeof(x)) && x_space != cache.space
            check_aliased_leaf_metadata!(cache.accel, cache, x, ainfo, x_space)
        end
        return get_stored(cache, ainfo)
    else
        y = f(x)
        @assert y isa Chunk "Didn't get a Chunk from functor"
        # N.B. Deliberately not also checking that `y`'s ainfo differs from `x`'s
        # when the spaces differ: distinct memory spaces hold distinct memory, so
        # the space assertion above already implies it, and asking for `y`'s ainfo
        # here would cost a collective per slot (see `resolve_pending!`).
        @assert memory_space(y) == cache.space "Space mismatch! $(memory_space(y)) != $(cache.space)"
        # Usually `y` is a copy, which the region-end free loop releases. But it
        # can be the user's own object: `f` may hand back `x` itself (the
        # in-place slot of `generate_slot!`, when another argument with the same
        # aliasing was registered first in another space), or `move` may be the
        # identity between two spaces of one process. Datadeps frees only what
        # it allocated, so record such a slot as an original instead.
        set_stored!(cache.accel, cache, y, ainfo, slot_holds_value(cache.accel, x, y))
        return y
    end
end

"""
    ArenaRef{T,N}

The handle of a Datadeps slot carved out of a `SlotArena`: an `Array{T,N}` of
size `dims` at address `addr` on worker `owner`, inside arena `arena`. Unlike a
`DRef`, the planner makes one without asking `owner`, since it already knows the
arena's base address: so it knows the slot's aliasing before the slot exists.
"""
struct ArenaRef{T,N}
    owner::Int
    arena::UInt
    addr::UInt
    dims::NTuple{N,Int}
end

"""
    SlotArena

One block of memory a context epoch reserved on a worker for its slots, which the
planner hands out by bumping `used`. It is freed whole, once, when the region
epoch is fully drained (see `EpochSlotArenas`).
"""
mutable struct SlotArena
    const space::CPURAMMemorySpace
    const id::UInt
    const base::UInt
    const capacity::Int
    used::Int
end

"An epoch's arenas, owned by its DataDepsContext rather than a dynamic scope."
mutable struct EpochSlotArenas
    const lock::ReentrantLock
    const arenas::Vector{Tuple{Int,UInt}}
    reserved_bytes::Int
    freed::Bool
end
EpochSlotArenas() = EpochSlotArenas(ReentrantLock(), Tuple{Int,UInt}[], 0, false)

"Planner-local bump allocation over an epoch's bounded, worker-owned arenas."
struct SlotPool
    epoch::EpochSlotArenas
    arenas::Dict{CPURAMMemorySpace,Vector{SlotArena}}
end
SlotPool(epoch::EpochSlotArenas) = SlotPool(epoch, Dict{CPURAMMemorySpace,Vector{SlotArena}}())

# N.B. Declared `mutable` (despite no field ever being rebound) purely for
# identity: an immutable struct this large is re-boxed on every dynamic call
# that passes it, and planning threads it through hundreds of such calls per
# task. A mutable struct has a stable heap identity and is passed by pointer
# instead, so those boxes disappear. It is never used as a `Dict` key, so the
# resulting identity-based `hash`/`==` are not observed.
"""
    slot_holds_value(accel, x, y::Chunk) -> Bool

Whether the slot `y` made for `x` holds `x`'s own payload rather than a copy of
it. `move` between two memory spaces normally copies, and `libc_backed` copies
any `Array` it did not allocate -- but it returns an already Libc-backed `Array`
unchanged, so a `move` that is the identity between two spaces of one process
(the default `move` for a user-defined processor, say) would hand back the
user's own object. And a slot that is `x` itself (`y === x`) is the user's
object by construction. Datadeps frees only what it allocated, so such a slot
must not be recorded for freeing.

`y === x` is decided identically on every rank, as both are the same uniform
`Chunk`. Beyond that, only values in one process can be the same object, so this
compares payloads only when both are local. Under uniform (MPI) execution that
comparison is skipped (`false`): whether a slot is freed must agree across ranks,
and only the rank that owns both payloads could compare them, so the others would
answer differently. This is a uniformity requirement, not a claim that MPI is
safe: a GPU `move` can return its input (a device array already on the target
device), so an identity move under MPI is not ruled out, only left undetected.
"""
function slot_holds_value(accel, x, y::Chunk)
    y === x && return true
    uniform_execution(accel) && return false
    root_worker_id(y) == myid() || return false
    if x isa Chunk
        root_worker_id(x) == myid() || return false
        return unwrap(y) === unwrap(x)
    end
    return unwrap(y) === x
end

function aliased_object_unkeyed!(f, cache::AliasedObjectCache, x)
    x_space = memory_space(x)
    x_space == cache.space && x isa Chunk && return x
    y = f(x)
    @assert y isa Chunk "Didn't get a Chunk from functor"
    # Only a copy made for another space is ours to free. `y === x` is the
    # already-in-place case. An identity move can also wrap the user's same
    # payload in a different Chunk, so check ownership before recording it.
    if y !== x && x_space != cache.space
        @assert memory_space(y) == cache.space "Space mismatch! $(memory_space(y)) != $(cache.space)"
        slot_holds_value(cache.accel, x, y) || set_copy_stored!(cache, y)
    end
    return y
end

"""
    UnkeyedSlots

The slots holding copies recorded under a `CopyKey` (see
`aliased_object_unkeyed!`), and every task that used each of them.

The region-end free loop finds the tasks a buffer's free must wait for through
dependency tracking, and dependency tracking orders nothing on an aliasing without
identity (`get_write_deps!` returns at once for `NoAliasing`). On its own, the
free of such a copy would therefore wait for nothing and race the tasks reading
it. But a `CopyKey` copy is private to the slot whose creation made it (the slot
itself for a leaf argument, or one of a wrapper slot's children), so the tasks
that may touch it are exactly the tasks that used that slot. `generate_slot!`
attributes each copy to its slot, `add_reader!` (which every task touching a
slot passes through, writers and copies included) records the slot's users, and
the free loops add those users to the copy's free syncdeps
(`push_copy_users_syncdeps!`).

Everything here is filled in planning order, which is rank-uniform, so under
uniform (MPI) execution every rank derives the same syncdeps.
"""
struct UnkeyedSlots
    # Slot, as stored in `DataDepsState.remote_args` => index into `users`
    slot_index::IdDict{Any,Int}
    # `CopyKey` id => index into `users` of the slot holding that copy
    copy_slot::Dict{Int,Int}
    # Per slot, in creation order, the tasks that used it
    users::Vector{Vector{DTask}}
end
UnkeyedSlots() = UnkeyedSlots(IdDict{Any,Int}(), Dict{Int,Int}(), Vector{DTask}[])

# N.B. Declared `mutable` purely for identity (only `unkeyed_slots` is ever
# rebound, once, lazily): an immutable struct this large is re-boxed on every
# dynamic call that passes it, and planning threads it through hundreds of such
# calls per task. A mutable struct has a stable heap identity and is passed by
# pointer instead, so those boxes disappear. It is never used as a `Dict` key, so
# the resulting identity-based `hash`/`==` are not observed.
mutable struct DataDepsState
    # The mapping of original raw argument to its Chunk
    # N.B. Values are Chunks, or raw remote handles (e.g. ChunkView under MPI)
    raw_arg_to_chunk::IdDict{Any,Any}

    # The mapping of a bare sparse container passed as a task argument to the
    # `DSparseArray` Datadeps adopted it into (see `adopt_sparse_arg!`).
    # Memoized so repeated uses within a region share one tracked container.
    # N.B. `Any`-valued because `DSparseArray` is defined in array/sparse.jl,
    # which loads later; `adopt_sparse_arg!` declares the narrower return type.
    sparse_arg_wrap::IdDict{Any,Any}

    # The origin memory space of each argument
    # Used to track the original location of an argument, for final copy-from
    arg_origin::IdDict{Any,MemorySpace}

    # The mapping of memory space to argument to remote argument copies
    # Used to replace an argument with its remote copy
    # N.B. Values are Chunks, or raw remote handles (e.g. ChunkView under MPI),
    # matching `raw_arg_to_chunk` above -- hence `IdDict{Any,Any}`. Every
    # construction site (`generate_slot!`, `get_or_generate_slot!`,
    # hierarchical's ownership sync) builds `IdDict{Any,Any}`; declaring a
    # narrower value type here only forced a convert+copy on each of them.
    remote_args::Dict{MemorySpace,IdDict{Any,Any}}

    # The mapping of remote argument to original argument
    remote_arg_to_original::IdDict{Any,Any}

    # The mapping of original argument wrapper to remote argument wrapper
    remote_arg_w::Dict{ArgumentWrapper,Dict{MemorySpace,ArgumentWrapper}}

    # The mapping of ainfo to argument and dep_mod
    # Used to lookup which argument and dep_mod a given ainfo is generated from
    # N.B. This is a mapping for remote argument copies
    ainfo_arg::Dict{AliasingWrapper,Set{ArgumentWrapper}}

    # The history of writes (direct or indirect) to each argument and dep_mod, in terms of ainfos directly written to, and the memory space they were written to
    # Updated when a new write happens on an overlapping ainfo
    # Used by remainder copies to track which portions of an argument and dep_mod were written to elsewhere, through another argument
    arg_history::Dict{ArgumentWrapper,Vector{HistoryEntry}}

    # The mapping of memory space and argument to the memory space of the last direct write
    # Used by remainder copies to lookup the "backstop" if any portion of the target ainfo is not updated by the remainder
    arg_owner::Dict{ArgumentWrapper,MemorySpace}

    # The set of memory spaces holding a fully-current replica of each argument
    # and dep_mod: a task write resets it to the written space, while a copy
    # extends it (the copy's source remains current)
    # Used to elide copies, notably the final copy-from of read-only arguments
    arg_current::Dict{ArgumentWrapper,Set{MemorySpace}}

    # The overlap of each argument with every other argument, based on the ainfo overlaps
    # Incrementally updated as new ainfos are created
    # Used for fast history updates
    arg_overlaps::Dict{ArgumentWrapper,Set{ArgumentWrapper}}

    # The mapping of, for a given memory space, the backing Chunks that an ainfo references
    # Used by slot generation to replace the backing Chunks during move
    ainfo_backing_chunk::Chunk{AliasedObjectCacheStore}
    # The store `ainfo_backing_chunk` holds. That chunk is created here, by the
    # planner, so it is always local; holding the store directly lets slot
    # generation check it without a MemPool lookup per slot.
    ainfo_backing::AliasedObjectCacheStore

    # Slots holding `CopyKey` copies, and the tasks using them; see
    # `UnkeyedSlots`. `nothing` until a region makes such a copy, so that
    # regions without any pay nothing for it.
    unkeyed_slots::Union{UnkeyedSlots,Nothing}

    # Cache of argument's supports_inplace_move query result
    supports_inplace_cache::IdDict{Any,Bool}

    # Cache of argument and dep_mod to ainfo
    # N.B. This is a mapping for remote argument copies
    ainfo_cache::Dict{ArgumentWrapper,AliasingWrapper}

    # The oracle for aliasing lookups
    # Used to populate ainfos_overlaps efficiently
    ainfos_lookup::AliasingLookup

    # The overlapping ainfos for each ainfo
    # Incrementally updated as new ainfos are created
    # Used for fast will_alias lookups
    ainfos_overlaps::Dict{AliasingWrapper,Set{AliasingWrapper}}

    # Track writers ("owners") and readers
    # Updated as new writer and reader tasks are launched
    # Used by task dependency tracking to calculate syncdeps and ensure correct launch ordering
    ainfos_owner::Dict{AliasingWrapper,Union{Pair{DTask,Int},Pair{CopyBatchOwner,Int},Nothing}}
    ainfos_readers::Dict{AliasingWrapper,Vector{Pair{DTask,Int}}}

    # Per-task scratch buffers filled by `populate_task_info!` and consumed by
    # `distribute_task!` (which plans one task at a time per state; parallel
    # hierarchical partitions each own a private state). Reused across tasks.
    scratch_args::Vector{TaskArgInfo}
    scratch_deps::Vector{DataDepsTaskDependency}
    scratch_remote::Vector{Any}

    # Slot buffers allocated ahead of need (see `SlotPool`)
    slot_pool::Union{SlotPool,Nothing}
    # Reuse the hashed wrapper and populated aliasing for identical dependency
    # descriptors. One variant lives directly in the entry, with a vector only
    # for arguments used with multiple variants.
    dep_memo::IdDict{Any,Union{DataDepsTaskDependency,Vector{DataDepsTaskDependency}}}

    function DataDepsState()
        arg_to_chunk = IdDict{Any,Any}()
        sparse_arg_wrap = IdDict{Any,Any}()
        arg_origin = IdDict{Any,MemorySpace}()
        remote_args = Dict{MemorySpace,IdDict{Any,Any}}()
        remote_arg_to_original = IdDict{Any,Any}()
        remote_arg_w = Dict{ArgumentWrapper,Dict{MemorySpace,ArgumentWrapper}}()
        ainfo_arg = Dict{AliasingWrapper,Set{ArgumentWrapper}}()
        arg_history = Dict{ArgumentWrapper,Vector{HistoryEntry}}()
        arg_owner = Dict{ArgumentWrapper,MemorySpace}()
        arg_current = Dict{ArgumentWrapper,Set{MemorySpace}}()
        arg_overlaps = Dict{ArgumentWrapper,Set{ArgumentWrapper}}()
        accel = current_acceleration()
        ainfo_backing = AliasedObjectCacheStore(accel)
        ainfo_backing_chunk = _with_default_acceleration() do
            tochunk(ainfo_backing)
        end

        supports_inplace_cache = IdDict{Any,Bool}()
        ainfo_cache = Dict{ArgumentWrapper,AliasingWrapper}()

        ainfos_lookup = AliasingLookup()
        ainfos_overlaps = Dict{AliasingWrapper,Set{AliasingWrapper}}()

        ainfos_owner = Dict{AliasingWrapper,Union{Pair{DTask,Int},Pair{CopyBatchOwner,Int},Nothing}}()
        ainfos_readers = Dict{AliasingWrapper,Vector{Pair{DTask,Int}}}()

        return new(arg_to_chunk, sparse_arg_wrap, arg_origin, remote_args, remote_arg_to_original, remote_arg_w, ainfo_arg, arg_history, arg_owner, arg_current, arg_overlaps, ainfo_backing_chunk, ainfo_backing, nothing,
                   supports_inplace_cache, ainfo_cache, ainfos_lookup, ainfos_overlaps, ainfos_owner, ainfos_readers,
                   TaskArgInfo[], DataDepsTaskDependency[], Any[], nothing,
                   IdDict{Any,Union{DataDepsTaskDependency,Vector{DataDepsTaskDependency}}}())
    end
end

function supports_inplace_move(state::DataDepsState, arg)
    return get!(state.supports_inplace_cache, arg) do
        return supports_inplace_move(arg)
    end
end

# Determine which arguments could be written to, and thus need tracking
"Whether `arg` is written to by `task`."
function is_writedep(arg, deps, task::DTask)
    return any(dep->dep[3], deps)
end

# Wrap a non-Chunk argument for datadeps tracking. Most values become local
# Chunks; remote handles that are already rank-replicated metadata under SPMD
# (e.g. ChunkView under MPI) override this to stay raw.
datadeps_arg_wrap(arg) = tochunk(localize_datadeps_arg(current_acceleration(), arg))

"""
    adopt_sparse_arg!(state, arg, raw_deps) -> DSparseArray

Adopt a bare sparse container passed directly to a Datadeps task (rather than as
a tile of a sparse `DArray`) into a [`DSparseArray`](@ref), which is what
Datadeps can actually track: a stable mutable identity for whole-object
aliasing, plus a `move!` that reallocates instead of span-copying.

Read-only access is wrapped automatically. Write access is rejected: the wrapper
owns a private copy of the storage (see `maybe_wrap_tile`), so a write would land
somewhere the caller cannot observe, and writing the caller's container in place
is not possible anyway -- sparse storage is reallocated when the sparsity pattern
changes, and `SparseMatrixCSC`/`Finch.Tensor` are immutable structs whose
identity would change with it.

The wrapper is memoized per region so every task sees the same container (and so
Datadeps moves it once per memory space, not once per task).
"""
function adopt_sparse_arg!(state::DataDepsState, arg, raw_deps)::DSparseArray
    for dep in raw_deps
        if dep[3] # writedep
            throw(ArgumentError("""
            Datadeps cannot take write access to a `$(typeof(arg))` argument.

            Sparse storage is reallocated when its sparsity pattern changes, so it
            has to be written through Dagger's `DSparseArray` wrapper, which keeps a
            stable identity across that reallocation. Read-only (`In`) sparse
            arguments are wrapped for you; for write access, wrap it yourself and
            read the result back out afterwards:

                S = Dagger.DSparseArray(A)
                Dagger.spawn_datadeps() do
                    Dagger.@spawn f!(InOut(S))
                end
                A = S.mat

            A sparse `DArray` (e.g. `distribute(A, Blocks(m, n))`) already has
            wrapped tiles and can be written to directly."""))
        end
    end
    return get!(() -> maybe_wrap_tile(arg)::DSparseArray, state.sparse_arg_wrap, arg)
end

"""
    get_or_make_arg_chunk!(state, arg, task) -> chunk

Returns the `Chunk` (or raw remote handle) tracking `arg`, generating and
recording it on first sight.

N.B. Split out of `populate_task_info!`'s per-argument closure deliberately: as
an inline `if`/`else` the result was assigned in three branches and then
captured by the closures below it, which forced Julia to box it. A single
assignment from a call keeps it unboxed.
"""
function get_or_make_arg_chunk!(state::DataDepsState, arg, task::DTask)
    existing = get(state.raw_arg_to_chunk, arg, nothing)
    existing === nothing || return existing
    if arg isa Chunk
        localized = localize_datadeps_arg(current_acceleration(), arg)
        state.raw_arg_to_chunk[arg] = localized
        return localized
    end
    arg_chunk = with(DATADEPS_THUNK_ID=>task.uid) do
        datadeps_arg_wrap(arg)
    end
    state.raw_arg_to_chunk[arg] = arg_chunk
    return arg_chunk
end

# Aliasing state setup
#
# Fills `state.scratch_args`/`state.scratch_deps` with one flat, concrete
# `TaskArgInfo` per task argument (position 1 is `f_arg`, the already-moved
# function argument), and returns `state.scratch_args`. The buffers are valid
# until the next `populate_task_info!` call on this state.
function populate_task_info!(state::DataDepsState, f_arg, fargs, spec::DTaskSpec, task::DTask)
    infos = state.scratch_args
    deps_vec = state.scratch_deps
    empty!(infos)
    empty!(deps_vec)
    for idx in 1:length(fargs)
        _arg = idx == 1 ? f_arg : fargs[idx]
        # N.B. Function barrier: `_arg` is abstract here (heterogeneous tuple /
        # Vector{Argument} element), so processing it inline boxes every field
        # read and destructure; one dynamic dispatch specializes the body on
        # the concrete argument type instead.
        _populate_one_arg!(state, infos, deps_vec, _arg, task)
    end
    return infos
end
function _populate_one_arg!(state::DataDepsState, infos::Vector{TaskArgInfo},
                            deps_vec::Vector{DataDepsTaskDependency}, _arg, task::DTask)
    # Unwrap the argument
    _arg_with_deps = value(_arg)
    pos = _arg.pos

    # Unwrap In/InOut/Out wrappers and record dependencies
    arg_pre_unwrap, raw_deps = unwrap_inout(_arg_with_deps)

    # Unwrap the Chunk underlying any DTask arguments
    arg = arg_pre_unwrap isa DTask ? fetch(arg_pre_unwrap; raw=true) : arg_pre_unwrap

    # Bare sparse storage has no identity Datadeps can track; adopt a wrapper.
    #
    # N.B. The wrapper re-enters through the barrier below as a *fresh*
    # argument, rather than being assigned back over `arg`. Assigning it back
    # would give `arg` a second, unrelated type, and inference must then widen
    # it for the entire remaining body -- so on the `TypedArgument` path, where
    # every use below otherwise infers concretely, the value would be boxed and
    # each of `type_may_alias`, `supports_inplace_move`, `ArgumentWrapper`, and
    # `get_or_make_arg_chunk!` would dispatch dynamically. This is the same
    # single-assignment discipline `get_or_make_arg_chunk!` exists for.
    if wraps_as_sparse_tile(arg)
        return _populate_arg_deps!(state, infos, deps_vec,
                                   adopt_sparse_arg!(state, arg, raw_deps),
                                   pos, raw_deps, task)
    end
    return _populate_arg_deps!(state, infos, deps_vec, arg, pos, raw_deps, task)
end
# Record the aliasing and dependency info for one already-resolved argument.
const DEP_MEMO_MAX = 8 # Bound per-argument storage even for fresh modifiers, such as views.

matches_dependency(cached::DataDepsTaskDependency, dep) =
    cached.arg_w.dep_mod === dep[1] && cached.readdep == dep[2] && cached.writedep == dep[3]

# Split out of `_populate_one_arg!` so that this body specializes on the
# concrete argument type; see the note there.
function _populate_arg_deps!(state::DataDepsState, infos::Vector{TaskArgInfo},
                             deps_vec::Vector{DataDepsTaskDependency}, arg,
                             pos::ArgPosition, raw_deps, task::DTask)
    # Skip non-aliasing arguments or arguments that don't support in-place move
    may_alias = type_may_alias(typeof(arg))
    inplace_move = may_alias && supports_inplace_move(state, arg)
    if inplace_move && type_alias_depends_on_value(typeof(arg))
        may_alias = inplace_move = value_may_alias(arg)
    end
    dep_start = length(deps_vec) + 1
    if !may_alias || !inplace_move
        arg_w = ArgumentWrapper(arg, identity)
        push!(deps_vec, DataDepsTaskDependency(arg_w, false, false))
        push!(infos, TaskArgInfo(arg, pos, may_alias, inplace_move, dep_start, length(deps_vec)))
        return
    end

    # Generate a Chunk for the argument if necessary
    arg_chunk = get_or_make_arg_chunk!(state, arg, task)

    # The origin and ArgumentWrapper hash checks are MPI rendezvous. Local
    # object identity can differ across ranks even for the same chunk handle.
    # Bypass the dependency memo while checking so every use runs both checks.
    checking_uniformity = CHECK_UNIFORMITY[]
    memo = checking_uniformity ? nothing : get(state.dep_memo, arg_chunk, nothing)
    if memo === nothing
        origin_space = memory_space(arg_chunk)
        checking_uniformity && check_uniform(origin_space)
        state.arg_origin[arg_chunk] = origin_space
    end
    # N.B. Recorded on every use, not only the first: slot generation also writes
    # this entry, and when another argument has identical aliasing, `aliased_object!`
    # hands it this argument's chunk as its slot, which points this entry at that
    # other argument. The next use of this argument is what puts it back.
    state.remote_arg_to_original[arg_chunk] = arg_chunk

    # Record and populate argument info for all aliasing dependencies
    for dep in raw_deps
        dep_full = nothing
        if memo isa DataDepsTaskDependency
            matches_dependency(memo, dep) && (dep_full = memo)
        elseif memo !== nothing
            for cached in memo
                if matches_dependency(cached, dep)
                    dep_full = cached
                    break
                end
            end
        end
        # A hit skips `populate_argument_info!`. That is only valid because a repeat
        # call does nothing: the owner, history and overlap entries already exist,
        # `aliasing!` returns its cached result, and nothing in a region removes them.
        # Anything per-use added there would be skipped from the second use on.
        if dep_full === nothing
            dep_full = DataDepsTaskDependency(arg_chunk, dep)
            ainfo = populate_argument_info!(state, dep_full.arg_w, memory_space(arg_chunk))
            if dep_full.writedep && !(describes_memory(ainfo)::Bool)
                throw_unwritable(arg_chunk, dep_full.arg_w.dep_mod)
            end
            if !checking_uniformity
                if memo === nothing
                    memo = state.dep_memo[arg_chunk] = dep_full
                elseif memo isa DataDepsTaskDependency
                    memo = state.dep_memo[arg_chunk] = DataDepsTaskDependency[memo, dep_full]
                elseif length(memo) < DEP_MEMO_MAX
                    push!(memo, dep_full)
                end
            end
        end
        push!(deps_vec, dep_full)
    end
    push!(infos, TaskArgInfo(arg_chunk, pos, may_alias, inplace_move, dep_start, length(deps_vec)))
    return
end
# An argument whose aliasing describes no memory is read-only and passed by
# value (see `move_rewrap` and `compute_remainder_for_arg!`): Datadeps never
# copies a write to it anywhere, so a write would be silently lost. The aliasing
# is rank-uniform under MPI, so every rank throws together.
@noinline function throw_unwritable(arg, dep_mod)
    T = arg isa Chunk ? chunktype(arg) : typeof(arg)
    target = dep_mod === identity ? "a `$T` argument" : "a `$T` argument (through `$dep_mod`)"
    throw(ArgumentError("""
    Datadeps cannot take write access (`Out`/`InOut`) to $target whose aliasing describes no memory.

    Such an argument (e.g. one whose `aliasing` returns `NoAliasing()`) is read-only
    and passed by value: tasks in other memory spaces get a copy, and nothing is
    ever copied back, so a write would be lost. Pass it as `In`, or give its type an
    `aliasing` method that describes the memory it holds."""))
end
function populate_argument_info!(state::DataDepsState, arg_w::ArgumentWrapper, origin_space::MemorySpace)
    # Initialize ownership and history
    if !haskey(state.arg_owner, arg_w)
        # N.B. This is valid (even if the backing data is up-to-date elsewhere),
        # because we only use this to track the "backstop" if any portion of the
        # target ainfo is not updated by the remainder (at which point, this
        # is thus the correct owner).
        state.arg_owner[arg_w] = origin_space

        # Initialize the overlap set
        state.arg_overlaps[arg_w] = Set{ArgumentWrapper}()
    end
    if !haskey(state.arg_history, arg_w)
        state.arg_history[arg_w] = Vector{HistoryEntry}()
    end

    # Calculate the ainfo (which will populate ainfo structures and merge history)
    aliasing!(state, origin_space, arg_w)
end
# N.B. arg_w must be the original argument wrapper, not a remote copy
function aliasing!(state::DataDepsState, target_space::MemorySpace, arg_w::ArgumentWrapper)
    if haskey(state.remote_arg_w, arg_w) && haskey(state.remote_arg_w[arg_w], target_space)
        remote_arg_w = @inbounds state.remote_arg_w[arg_w][target_space]
        remote_arg = remote_arg_w.arg
    else
        # Grab the remote copy of the argument, and calculate the ainfo
        remote_arg = get_or_generate_slot!(state, target_space, arg_w.arg)
        remote_arg_w = ArgumentWrapper(remote_arg, arg_w.dep_mod)
        get!(Dict{MemorySpace,ArgumentWrapper}, state.remote_arg_w, arg_w)[target_space] = remote_arg_w
    end

    # Check if we already have the result cached
    if haskey(state.ainfo_cache, remote_arg_w)
        return state.ainfo_cache[remote_arg_w]
    end

    # Calculate the ainfo via the current acceleration so SPMD backends (MPI)
    # can broadcast owner-computed aliasing and keep ranks uniform. The generic
    # `aliasing(::Acceleration, ...)` fallback uses `aliasing_unwrapped`, which
    # resolves wrappers of whole-object containers (e.g. a view of a
    # `DSparseArray`) to the container itself. For `Chunk`s, unwrap+aliasing
    # happen where the data lives (remotely / on the owning rank).
    ainfo = AliasingWrapper(aliasing(current_acceleration(), remote_arg, arg_w.dep_mod))

    # Cache the result
    state.ainfo_cache[remote_arg_w] = ainfo

    # Update the mapping of ainfo to argument and dep_mod
    if !haskey(state.ainfo_arg, ainfo)
        state.ainfo_arg[ainfo] = Set{ArgumentWrapper}([remote_arg_w])
    end
    push!(state.ainfo_arg[ainfo], remote_arg_w)

    # Populate info for the new ainfo
    populate_ainfo!(state, arg_w, ainfo, target_space)

    return ainfo
end
function populate_ainfo!(state::DataDepsState, original_arg_w::ArgumentWrapper, target_ainfo::AliasingWrapper, target_space::MemorySpace)
    if !haskey(state.ainfos_owner, target_ainfo)
        # Add ourselves to the lookup oracle
        ainfo_idx = push!(state.ainfos_lookup, target_ainfo)

        # Find overlapping ainfos
        overlaps = Set{AliasingWrapper}()
        push!(overlaps, target_ainfo)
        for other_ainfo in intersect(state.ainfos_lookup, target_ainfo; ainfo_idx)
            target_ainfo == other_ainfo && continue
            # Mark us and them as overlapping
            push!(overlaps, other_ainfo)
            push!(state.ainfos_overlaps[other_ainfo], target_ainfo)

            # Add overlapping history to our own
            for other_remote_arg_w in state.ainfo_arg[other_ainfo]
                other_arg = state.remote_arg_to_original[other_remote_arg_w.arg]
                other_arg_w = ArgumentWrapper(other_arg, other_remote_arg_w.dep_mod)
                push!(state.arg_overlaps[original_arg_w], other_arg_w)
                push!(state.arg_overlaps[other_arg_w], original_arg_w)
                merge_history!(state, original_arg_w, other_arg_w)
            end
        end
        state.ainfos_overlaps[target_ainfo] = overlaps

        # Initialize owner and readers
        state.ainfos_owner[target_ainfo] = nothing
        state.ainfos_readers[target_ainfo] = Pair{DTask,Int}[]
    else
        # The ainfo is already known, but `original_arg_w` may not be: a
        # *different* argument with exactly this aliasing registered it
        # (`transpose(A)` and `A`, or `reshape(A, n)` and `A`). The overlap
        # search above never sees that argument, since it skips equal ainfos,
        # so without this the two would not be linked: a write through one
        # would leave no history on the other, which would then be "refreshed"
        # from its stale origin, overwriting the write. Link this argument to
        # every argument of every ainfo overlapping this one, itself included.
        for other_ainfo in state.ainfos_overlaps[target_ainfo]
            for other_remote_arg_w in state.ainfo_arg[other_ainfo]
                other_arg = state.remote_arg_to_original[other_remote_arg_w.arg]
                other_arg_w = ArgumentWrapper(other_arg, other_remote_arg_w.dep_mod)
                other_arg_w == original_arg_w && continue
                if !(other_arg_w in state.arg_overlaps[original_arg_w])
                    push!(state.arg_overlaps[original_arg_w], other_arg_w)
                    push!(state.arg_overlaps[other_arg_w], original_arg_w)
                    merge_history!(state, original_arg_w, other_arg_w)
                end
            end
        end
    end
end
function merge_history!(state::DataDepsState, arg_w::ArgumentWrapper, other_arg_w::ArgumentWrapper)
    history = state.arg_history[arg_w]
    @opcounter :merge_history
    @opcounter :merge_history_complexity length(history)
    for other_entry in state.arg_history[other_arg_w]
        range = searchsorted(history, other_entry; by=x->x.write_num)
        if !isempty(range)
            # Find and skip duplicates
            match = false
            for source_idx in range
                source_entry = history[source_idx]
                if source_entry.ainfo == other_entry.ainfo &&
                    source_entry.space == other_entry.space &&
                    source_entry.write_num == other_entry.write_num &&
                    source_entry.task == other_entry.task
                    match = true
                    break
                end
            end
            match && continue
        end
        # Keep `history` sorted by `write_num`: `compute_remainder_for_arg!`
        # walks it backwards, newest write first. When no entry has this
        # `write_num`, `range` is empty, and `first(range)` is still the sorted
        # insertion point. Appending here instead would put an older write
        # through an overlapping argument after this argument's own newer
        # write. The remainder walk would then take that region from the older
        # writer, and wait on it instead of the newer writer. The copy could
        # then read before the newer write finishes, or read stale data from
        # another memory space.
        insert!(history, first(range), other_entry)
    end
end
function truncate_history!(state::DataDepsState, arg_w::ArgumentWrapper)
    # FIXME: Do this continuously if possible
    if haskey(state.arg_history, arg_w) && length(state.arg_history[arg_w]) > 100000
        origin_space = state.arg_origin[arg_w.arg]
        @opcounter :truncate_history
        _, last_idx = compute_remainder_for_arg!(state, origin_space, arg_w, 0; compute_syncdeps=false)
        if last_idx > 0
            @opcounter :truncate_history_removed last_idx
            deleteat!(state.arg_history[arg_w], 1:last_idx)
        end
    end
end

"""
    supports_inplace_move(x) -> Bool

Returns `false` if `x` doesn't support being copied into from another object
like `x`, via `move!`. This is used in `spawn_datadeps` to prevent attempting
to copy between values which don't support mutation or otherwise don't have an
implemented `move!` and want to skip in-place copies. When this returns
`false`, datadeps will instead perform out-of-place copies for each non-local
use of `x`, and the data in `x` will not be updated when the `spawn_datadeps`
region returns.

This is deliberately a *type-level* query: it excludes values that
`type_may_alias` reports as aliasing but which cannot actually be mutated in
place (a `Function` closure that captures arrays is the canonical example —
it aliases its captures, but there is no `move!` that writes into a closure).
Deciding from the type alone (rather than inspecting the value) is what makes
this usable under SPMD/MPI execution, where a `Chunk`'s payload is not
materialized on every rank but its `chunktype` is known everywhere.

Note this is distinct from whether a backend can perform a *zero-copy*
in-place transfer of the payload (e.g. MPIExt's `supports_inplace_mpi`, which
additionally requires a bits-eltype `DenseArray`); that is a transport-layer
optimization applied only once an in-place move has been scheduled.
"""
supports_inplace_move(x) = supports_inplace_move(typeof(x))
supports_inplace_move(t::DTask) = supports_inplace_move(chunktype(t))
supports_inplace_move(c::Chunk) = supports_inplace_move(chunktype(c))
supports_inplace_move(::Type) = true
supports_inplace_move(::Type{<:Function}) = false

# Ask whether spans exist without constructing their vectors. Preserve the
# memory_spans extension contract for custom aliasing representations.
aliasing_has_memory(a::AbstractAliasing) = !isempty(memory_spans(a))
aliasing_has_memory(::NoAliasing) = false
aliasing_has_memory(::UnknownAliasing) = true
aliasing_has_memory(::ObjectAliasing) = true
aliasing_has_memory(::ContiguousAliasing) = true
aliasing_has_memory(::CopyKey) = false
aliasing_has_memory(a::AliasingWrapper) = aliasing_has_memory(a.inner)
function aliasing_has_memory(a::CombinedAliasing)
    for child in a.sub_ainfos
        aliasing_has_memory(child) && return true
    end
    return false
end
function aliasing_has_memory(a::StridedAliasing{T,N}) where {T,N}
    N == 0 && return !isempty(memory_spans(a))
    for i in 2:N
        a.lengths[i] > 0 || return false
    end
    return true
end
aliasing_has_memory(a::TriangularAliasing{T}) where T =
    sizeof(T) > 0 && a.stride > (a.diagonal ? 0 : 1)
aliasing_has_memory(a::DiagonalAliasing) = a.stride > 0

"""
    value_may_alias(arg) -> Bool

Whether `arg`, whose type `type_alias_depends_on_value`, actually holds mutable
memory, i.e. whether its aliasing has any memory spans.

Datadeps tracks only values that do. Besides being pointless, tracking a value
with no spans would be wrong: its aliasing carries no address, so every such
value has the *same* aliasing (e.g. an empty `CombinedAliasing`), and the
aliased-object cache, which is keyed by aliasing, would hand one argument's
slot to another (`S(1)` and `S(2)` of `struct S; x::Any; end` would share a
slot, and one task would see the other's value). Such a value is instead passed
through untracked, exactly like an `isbits` value.

Under MPI, `aliasing` of a `Chunk` is computed by its owner and broadcast (and
memoized for the region), so every rank reaches the same answer.
"""
function value_may_alias(arg)
    ainfo = aliasing(current_acceleration(), arg, identity)
    may_alias = aliasing_has_memory(ainfo)
    @check_uniform(may_alias)
    return may_alias
end

# Read/write dependency management
function get_write_deps!(state::DataDepsState, dest_space::MemorySpace, ainfo::AbstractAliasing, write_num, syncdeps)
    # We need to sync with both writers and readers
    _get_write_deps!(state, dest_space, ainfo, write_num, syncdeps)
    _get_read_deps!(state, dest_space, ainfo, write_num, syncdeps)
end
function get_read_deps!(state::DataDepsState, dest_space::MemorySpace, ainfo::AbstractAliasing, write_num, syncdeps)
    # We only need to sync with writers, not readers
    _get_write_deps!(state, dest_space, ainfo, write_num, syncdeps)
end

function _get_write_deps!(state::DataDepsState, dest_space::MemorySpace, ainfo::AbstractAliasing, write_num, syncdeps)
    ainfo.inner isa NoAliasing && return
    for other_ainfo in state.ainfos_overlaps[ainfo]
        other_task_write_num = state.ainfos_owner[other_ainfo]
        @dagdebug nothing :spawn_datadeps_sync "Considering sync with writer via $ainfo -> $other_ainfo"
        other_task_write_num === nothing && continue
        other_task, other_write_num = other_task_write_num
        write_num == other_write_num && continue
        @dagdebug nothing :spawn_datadeps_sync "Sync with writer via $ainfo -> $other_ainfo"
        append_producer_syncdeps!(syncdeps, other_task)
    end
end
function _get_read_deps!(state::DataDepsState, dest_space::MemorySpace, ainfo::AbstractAliasing, write_num, syncdeps)
    ainfo.inner isa NoAliasing && return
    for other_ainfo in state.ainfos_overlaps[ainfo]
        @dagdebug nothing :spawn_datadeps_sync "Considering sync with reader via $ainfo -> $other_ainfo"
        other_tasks = state.ainfos_readers[other_ainfo]
        for (other_task, other_write_num) in other_tasks
            write_num == other_write_num && continue
            @dagdebug nothing :spawn_datadeps_sync "Sync with reader via $ainfo -> $other_ainfo"
            push!(syncdeps, ThunkSyncdep(other_task))
        end
    end
end
"""
    gather_overlap_syncdeps!(state, ainfo, write_num, syncdeps)

Add to `syncdeps` the owner and readers of every tracked ainfo in
`state.ainfos_lookup` overlapping `ainfo`. Used by `gather_free_syncdeps!` for
buffers that are not themselves a directly-tracked task dependency, so their
overlaps are not already precomputed in `state.ainfos_overlaps`.

We reuse the lookup's interval-tree overlap search (which prunes most
`will_alias` comparisons via bounding spans) rather than scanning every tracked
ainfo, via `intersect_ad_hoc` -- a variant of `intersect` for a query `ainfo`
that is not registered in the lookup and never will be.

# N.B. Why not just `push!` and `intersect`, like a normal query

An earlier version of this function `push!`ed `ainfo` into `state.ainfos_lookup`
to satisfy `intersect`'s requirement that its query be a registered entry,
reasoning that this was safe because the free loop was the final step of
`distribute_tasks!`, after which the lookup was never consulted again -- the
whole `state` was dropped at the end of the region.

`DataDepsContext` (`context.jl`) now exists to eventually give `state` a
longer lifetime than one region; as of this phase `distribute_tasks!` still
rebuilds `state` fresh every region (see the N.B. there), so that assumption
happens to still hold today. But it is exactly the assumption a later phase
removes on purpose, and it was already shakier than it looked even within one
region: the free loop calls this function once per freed buffer, all against
the *same* `state`, so every earlier buffer's throwaway push was still sitting
in the lookup -- and being walked as a candidate, then rejected -- for every
later buffer's query in that same loop. Once `state` does outlive a region,
"walked and rejected" becomes "unbounded growth of the interval tree, and
query results that have to filter out entries naming no tracked argument", for
the next region's planning and (Phase 6) `AliasingLookupFinder` interop queries
alike. Fixing it now, alongside the container that will eventually make it a
real bug rather than a wasted comparison, means it ships as a pure improvement
today instead of a fire drill later. `intersect_ad_hoc` computes the query's
bounding spans on the fly instead of registering them, so there is nothing to
walk past and nothing to undo.
"""
function gather_overlap_syncdeps!(state::DataDepsState, ainfo::AliasingWrapper, write_num::Int, syncdeps)
    ainfo.inner isa NoAliasing && return
    for other_ainfo in intersect_ad_hoc(state.ainfos_lookup, ainfo)
        owner = get(state.ainfos_owner, other_ainfo, nothing)
        if owner !== nothing
            owner_task, owner_write_num = owner
            owner_write_num != write_num && append_producer_syncdeps!(syncdeps, owner_task)
        end
        for (reader_task, reader_write_num) in get(state.ainfos_readers, other_ainfo, ())
            reader_write_num != write_num && push!(syncdeps, ThunkSyncdep(reader_task))
        end
    end
end

@inline append_producer_tasks!(out::IdDict{DTask,Nothing}, task::DTask) = (out[task] = nothing)
function append_producer_tasks!(out::IdDict{DTask,Nothing}, batch::CopyBatchOwner)
    for task in batch.tasks
        out[task] = nothing
    end
    return
end

"""
    gather_overlap_tasks!(state::DataDepsState, ainfo::AliasingWrapper, out::IdDict{DTask,Nothing})

Every task that has written or read memory overlapping `ainfo`, collected as
the `DTask` objects themselves rather than as `ThunkSyncdep`s.

Same traversal as [`gather_overlap_syncdeps!`](@ref) -- and deliberately
alongside it, so a change to how overlap is determined can't update one and
miss the other -- but for a different consumer: `synchronize(args...)`
(synchronize.jl) needs to *identify* in-flight tasks by identity in order to
wait on exactly those, whereas `gather_overlap_syncdeps!` is building a
dependency set to hand to the scheduler. `ThunkSyncdep`'s equality runs over a
`ThunkID` (uid plus a possibly-undefined `thunk_ref`), which is the wrong key
for "is this the same task object": an `IdDict` on the `DTask` is exact.

Unlike `gather_overlap_syncdeps!` there is no `write_num` exclusion. That
parameter exists to keep a task from depending on itself (its own writes carry
the write_num being planned); here there is no task being planned, and every
recorded writer and reader is a genuine candidate to wait on.

Collecting *readers* as well as the writer is load-bearing, not conservatism:
after `synchronize(A)` returns, plain code may write `A`, and a still-running
reader of any replica of `A` would race that write.
"""
function gather_overlap_tasks!(state::DataDepsState, ainfo::AliasingWrapper, out::IdDict{DTask,Nothing})
    ainfo.inner isa NoAliasing && return
    for other_ainfo in intersect_ad_hoc(state.ainfos_lookup, ainfo)
        owner = get(state.ainfos_owner, other_ainfo, nothing)
        owner === nothing || append_producer_tasks!(out, owner.first)
        for (reader_task, _) in get(state.ainfos_readers, other_ainfo, ())
            out[reader_task] = nothing
        end
    end
    return
end

# Debug-only invariant: freeing a buffer must never produce an empty syncdep
# set while the state still records a writer or readers overlapping it. Gated
# behind this `Ref` (following the same pattern as `CHECK_UNIFORMITY`,
# acceleration.jl:75) so it costs nothing -- not even a function call, since
# `assert_free_syncdeps!` itself is only ever invoked from within
# `gather_free_syncdeps!`, which is already off the hot path -- in normal
# operation. Flip it on in tests that want this checked.
#
# Deliberately re-derives the answer independently of `gather_free_syncdeps!`
# / `gather_overlap_syncdeps!` (a linear scan over every tracked ainfo plus
# `will_alias`, instead of the interval-tree search they use) so that a bug in
# the fast path can't also hide from the assertion meant to catch it.
const DATADEPS_ASSERT_FREE_SYNCDEPS = Ref(false)
function assert_free_syncdeps!(state::DataDepsState, ainfo::AliasingWrapper, write_num::Int, syncdeps)
    DATADEPS_ASSERT_FREE_SYNCDEPS[] || return
    ainfo.inner isa NoAliasing && return
    for (other_ainfo, owner) in state.ainfos_owner
        owner === nothing && continue
        owner_task, owner_write_num = owner
        owner_write_num == write_num && continue
        will_alias(ainfo, other_ainfo) || continue
        if owner_task isa CopyBatchOwner
            for task in owner_task.tasks
                @assert ThunkSyncdep(task) in syncdeps "gather_free_syncdeps! omitted a live copy $task ($other_ainfo) for buffer overlapping $ainfo"
            end
        else
            @assert ThunkSyncdep(owner_task) in syncdeps "gather_free_syncdeps! omitted a live writer $owner_task ($other_ainfo) for buffer overlapping $ainfo"
        end
    end
    for (other_ainfo, readers) in state.ainfos_readers
        for (reader_task, reader_write_num) in readers
            reader_write_num == write_num && continue
            will_alias(ainfo, other_ainfo) || continue
            @assert ThunkSyncdep(reader_task) in syncdeps "gather_free_syncdeps! omitted a live reader $reader_task ($other_ainfo) for buffer overlapping $ainfo"
        end
    end
end

"""
    gather_free_syncdeps!(state, space, buf_ainfo, remote_arg, write_num, chunk_to_ainfos, syncdeps)

Collect into `syncdeps` every task that must complete before the backing buffer
`remote_arg` (a Datadeps-allocated copy in `space`) can be freed. `buf_ainfo` is
the buffer's own aliasing *in `space`*, from `stored_value_ainfo`.

If `remote_arg` is itself a tracked slot (the common case -- whole-object
arguments), its ainfos are in `chunk_to_ainfos` and we reuse their precomputed
overlap sets. Otherwise the buffer only underlies wrapper arguments (e.g. it is
the parent array shared by several `view`s, whose tracked slots are the views
rather than this buffer), and the tasks to wait on are exactly those touching
memory *inside* the buffer -- i.e. the tracked ainfos in `space` that overlap
`buf_ainfo`.

N.B. The buffer's aliasing has to be supplied rather than computed here. The
object cache's `key` ainfo describes the original object in its *source* space,
and every span carries its space, so a key ainfo can never overlap a
destination-space ainfo -- keying this lookup on it yields an empty syncdep set
and an `unsafe_free!` that races the tasks still reading the buffer. Nor can we
recompute it: `aliasing` is a collective under uniform (SPMD) execution (the
owner computes and broadcasts), and only the owning rank holds the data, so
reaching it from here would broadcast into a collective no other rank enters --
consuming a tag on one rank (desyncing every subsequent `to_tag`) and then
deadlocking. `set_stored!` already computed this ainfo, on every rank, when it
allocated the buffer; we simply use what it recorded.
"""
function gather_free_syncdeps!(state::DataDepsState, space::MemorySpace, buf_ainfo, remote_arg, write_num::Int, chunk_to_ainfos, syncdeps)
    ainfos = get(chunk_to_ainfos, remote_arg, nothing)
    if ainfos !== nothing
        for ainfo in ainfos
            get_write_deps!(state, space, ainfo, write_num, syncdeps)
            assert_free_syncdeps!(state, ainfo, write_num, syncdeps)
        end
        return
    end

    # Every freeable buffer was allocated by `set_stored!`, which records its
    # aliasing; only the user's originals (never freed) lack one. Returning
    # quietly here would emit an `unsafe_free!` with an empty syncdep set -- the
    # exact use-after-free this function exists to prevent -- so treat a missing
    # entry as the bookkeeping bug it is.
    buf_ainfo === nothing &&
        error("No recorded aliasing for Datadeps buffer in $space; cannot determine free syncdeps")

    # Buffer underlies wrapper arguments: sync with the owner and readers of
    # every tracked ainfo overlapping it.
    wrapped = buf_ainfo isa AliasingWrapper ? buf_ainfo : AliasingWrapper(buf_ainfo)
    gather_overlap_syncdeps!(state, wrapped, write_num, syncdeps)
    assert_free_syncdeps!(state, wrapped, write_num, syncdeps)
    return
end
# Whether the origin space of `arg_w` still holds its latest bytes: every write in
# its history (direct, or through an overlapping argument) happened there. This is
# what an argument without an `arg_current` entry may assume. An overlapping write
# made before `arg_w` was first seen is in its history (merged when its aliasing
# was populated) but never created an entry, so "no entry" alone does not mean
# "current at the origin". `compute_remainder_for_arg!` skips copies on the strength
# of `arg_current`, so a space wrongly listed there means a task reads stale data.
# A copy elsewhere also counts as a non-origin entry: that only costs a copy later.
function origin_holds_latest(state::DataDepsState, arg_w::ArgumentWrapper)
    origin = state.arg_origin[arg_w.arg]
    for entry in state.arg_history[arg_w]
        entry.space == origin || return false
    end
    return true
end
function add_writer!(state::DataDepsState, arg_w::ArgumentWrapper, dest_space::MemorySpace, ainfo::AbstractAliasing, task::WriterProducer, write_num; copied::Bool=false)
    state.ainfos_owner[ainfo] = task=>write_num
    empty!(state.ainfos_readers[ainfo])

    # A copy into an argument that has no currency record yet starts from the
    # origin only if the origin still holds its latest bytes. Decide before the
    # history is cleared below.
    origin_current = copied && !haskey(state.arg_current, arg_w) &&
                     origin_holds_latest(state, arg_w)

    # Clear the history for this target, since this is a new write event
    empty!(state.arg_history[arg_w])

    # Add our own history
    push!(state.arg_history[arg_w], HistoryEntry(ainfo, dest_space, write_num, task))

    # Find overlapping arguments and update their history
    for other_arg_w in state.arg_overlaps[arg_w]
        other_arg_w == arg_w && continue
        push!(state.arg_history[other_arg_w], HistoryEntry(ainfo, dest_space, write_num, task))
    end

    # Track which spaces hold a fully-current replica of this region
    if !copied
        # Task write: only the written space is current, and other spaces'
        # replicas of overlapping regions become stale
        # N.B. The `Set` is reused in place rather than replaced; nothing ever
        # holds a reference to it past the call that reads it (see
        # `distribute_tasks!`'s copy-from elision and `arg_current` reads in
        # `hierarchical.jl`), so mutating is equivalent to rebinding.
        current = get!(Set{MemorySpace}, state.arg_current, arg_w)
        empty!(current)
        push!(current, dest_space)
        for other_arg_w in state.arg_overlaps[arg_w]
            other_arg_w == arg_w && continue
            other_current = get(state.arg_current, other_arg_w, nothing)
            if other_current !== nothing
                intersect!(other_current, (dest_space,))
            else
                # Lazily-tracked args are current only at their origin, and only
                # if no write elsewhere is in their history (this write, already
                # recorded above, is in `dest_space`)
                other_origin = state.arg_origin[other_arg_w.arg]
                other_set = Set{MemorySpace}()
                if other_origin == dest_space && origin_holds_latest(state, other_arg_w)
                    push!(other_set, dest_space)
                end
                state.arg_current[other_arg_w] = other_set
            end
        end
    else
        # Copy: the destination joins the current set; the source (and any
        # other current replica) stays current, and since a copy only moves
        # already-canonical bytes, overlapping arguments are unaffected
        current = get(state.arg_current, arg_w, nothing)
        if current === nothing
            current = Set{MemorySpace}()
            origin_current && push!(current, state.arg_origin[arg_w.arg])
            state.arg_current[arg_w] = current
        end
        push!(current, dest_space)
    end

    # Record the last place we were fully written to
    state.arg_owner[arg_w] = dest_space

    # Not necessary to assert a read, but conceptually it's true
    if task isa CopyBatchOwner
        for copy_task in task.tasks
            add_reader!(state, arg_w, dest_space, ainfo, copy_task, write_num)
        end
    else
        add_reader!(state, arg_w, dest_space, ainfo, task, write_num)
    end
end
function add_reader!(state::DataDepsState, arg_w::ArgumentWrapper, dest_space::MemorySpace, ainfo::AbstractAliasing, task, write_num)
    push!(state.ainfos_readers[ainfo], task=>write_num)
    # Every task touching a slot comes through here, writers and copies
    # included (`add_writer!` records them as readers too).
    unkeyed = state.unkeyed_slots
    unkeyed === nothing || add_unkeyed_user!(unkeyed, state, arg_w, dest_space, task)
    return
end

# Attribute the `CopyKey` copy `key`, made while generating `slot`, to that slot.
function add_unkeyed_copy!(state::DataDepsState, slot, key::CopyKey)
    unkeyed = state.unkeyed_slots
    if unkeyed === nothing
        unkeyed = state.unkeyed_slots = UnkeyedSlots()
    end
    idx = get(unkeyed.slot_index, slot, 0)
    if idx == 0
        push!(unkeyed.users, DTask[])
        idx = unkeyed.slot_index[slot] = length(unkeyed.users)
    end
    unkeyed.copy_slot[key.id] = idx
    return
end
function add_unkeyed_user!(unkeyed::UnkeyedSlots, state::DataDepsState, arg_w::ArgumentWrapper, space::MemorySpace, task::DTask)
    space_args = get(state.remote_args, space, nothing)
    space_args === nothing && return
    slot = get(space_args, arg_w.arg, nothing)
    slot === nothing && return
    idx = get(unkeyed.slot_index, slot, 0)
    idx == 0 && return
    users = unkeyed.users[idx]
    # A task reaches here once per dependency on the slot; record it once.
    (isempty(users) || last(users) !== task) && push!(users, task)
    return
end

"""
    copy_users(state, key::CopyKey)

Return every task that used the slot holding `key`, so its region-end free
can wait for them and inspect their results (see `UnkeyedSlots`).
"""
function copy_users(state::DataDepsState, key::CopyKey)
    unkeyed = state.unkeyed_slots
    idx = unkeyed === nothing ? 0 : get(unkeyed.copy_slot, key.id, 0)
    # Every `CopyKey` copy is made inside `generate_slot!`, which attributes it
    # to its slot. Carrying on without one would free the copy with nothing to
    # wait for -- the use-after-free this exists to prevent.
    idx == 0 && error("No slot recorded for Datadeps copy $key; cannot determine free syncdeps")
    return unkeyed.users[idx]
end
function push_copy_users_syncdeps!(state::DataDepsState, key::CopyKey, syncdeps)
    for user in copy_users(state, key)
        push!(syncdeps, ThunkSyncdep(user))
    end
    return
end

const UNKEYED_RETENTION_BUDGET = 256

# These handles can own values or pending work through storage that field
# reflection cannot follow. Inspecting or waiting for them is not cleanup work.
opaque_retention_owner(x) =
    x isa Union{DTask,Thunk,ThunkFuture,DFuture,DRef,FileRef,Future,RemoteChannel,Task,Channel}
@static if isdefined(MemPool, :DEvent)
    opaque_retention_owner(::MemPool.DEvent) = true
end

function free_unkeyed_copy!(copy::Chunk, results...)
    payload = unwrap(copy)
    budget = UNKEYED_RETENTION_BUDGET
    for result in results
        budget = unkeyed_retention_budget(result, payload, 0, budget)
        budget < 0 && return
    end
    unsafe_free!(payload)
    return
end

# `NoAliasing` deliberately hides the copy's memory from dependency tracking,
# so use object identity / Base's storage identities to inspect returned values.
# Bound both depth and total visits: a shared DAG can expand exponentially even
# at a shallow depth. Exhaustion conservatively leaves storage to its GC owner.
retains_unkeyed_storage(result, payload, depth::Int=0) =
    unkeyed_retention_budget(result, payload, depth, UNKEYED_RETENTION_BUDGET) < 0

# Negative means retain; otherwise return the budget left for the next child.
# Passing one integer through the walk avoids a visited set or mutable counter.
function unkeyed_retention_budget(result, payload, depth::Int, budget::Int)::Int
    if typeof(result) === typeof(payload)
        # Equality of non-bits immutable aggregates can recursively revisit a
        # shared DAG before the walk even starts. A matching immutable type is
        # sufficient uncertainty to retain; mutable values use pointer identity.
        T = typeof(payload)
        (!ismutabletype(T) && !isbitstype(T)) && return -1
        result === payload && return -1
    end
    (budget <= 0 || depth >= 128) && return -1
    budget -= 1
    opaque_retention_owner(result) && return -1
    if result isa Chunk
        is_local(current_acceleration(), processor(result)) || return -1
        return unkeyed_retention_budget(unwrap(result), payload, depth + 1, budget)
    elseif result isa AbstractArray
        if payload isa AbstractArray && Base.mightalias(result, payload)
            return -1
        end
        p = parent(result)
        if p !== result
            budget = unkeyed_retention_budget(p, payload, depth + 1, budget)
            budget < 0 && return budget
        end
        isbitstype(eltype(result)) && return budget
        if result isa Array
            for i in eachindex(result)
                child = isassigned(result, i) ? result[i] : nothing
                budget = unkeyed_retention_budget(child, payload, depth + 1, budget)
                budget < 0 && return budget
            end
        elseif p === result
            # An arbitrary non-bits array may prohibit scalar indexing.
            return -1
        end
    elseif !(isbits(result) || result isa Union{String,Symbol,Type,Module})
        T = typeof(result)
        if ismutabletype(T)
            mod = parentmodule(T)
            # A foreign mutable value can own Julia storage through native or
            # pool tables even when its visible fields contain only IDs.
            (mod === Core || mod === Base) || return -1
        end
        isstructtype(T) || return budget
        for i in 1:fieldcount(T)
            child = isdefined(result, i) ? getfield(result, i) : nothing
            budget = unkeyed_retention_budget(child, payload, depth + 1, budget)
            budget < 0 && return budget
        end
    end
    return budget
end

function enqueue_cached_free!(state::DataDepsState, key::CopyKey, copy::Chunk, scope, syncdeps)
    users = copy_users(state, key)
    Dagger.@spawn scope=scope syncdeps=syncdeps meta=true tag=datadeps_task_tag() free_unkeyed_copy!(copy, users...)
    return
end
function enqueue_cached_free!(state::DataDepsState, key::AbstractAliasing, copy::Chunk, scope, syncdeps)
    Dagger.@spawn scope=scope syncdeps=syncdeps tag=datadeps_task_tag() Dagger.unsafe_free!(copy)
    return
end

# Make a copy of each piece of data on each worker
# memory_space => {arg => copy_of_arg}
isremotehandle(x) = false
isremotehandle(x::DTask) = true
isremotehandle(x::Chunk) = true
"""
    slot_rewrap_is_identity(::Type{T}) -> Bool

Whether `move_rewrap` of a `T` that already sits in the destination space would
rebuild a structurally identical value, making the rewrap pure overhead.

`move_rewrap` does more than move bytes: it also *resolves handles*, turning a
`ChunkView` into a `Chunk` over a real `SubArray` and flattening a nested
`Chunk`, so that what reaches the task is a plain destination-space value. A type
containing such a handle therefore always has to go through it. Anything else --
a leaf, or a wrapper (`SubArray`, `HaloArray`, triangular, ...) whose payload is
plain data -- is reproduced unchanged when no space transition is involved.

Only concrete types can be judged: an abstract `chunktype` may be hiding a handle
in a field this cannot see.
"""
function slot_rewrap_is_identity(::Type{T}) where T
    isconcretetype(T) || return false
    isremotehandle_type(T) && return false
    child_types = move_rewrap_child_types(T)
    child_types === nothing && return true
    return all(slot_rewrap_is_identity, child_types)
end

# Handle types, whose resolution is the reason `move_rewrap` cannot be skipped.
isremotehandle_type(::Type{<:Chunk}) = true
isremotehandle_type(::Type{<:DTask}) = true
isremotehandle_type(::Type) = false

"""
    slot_is_already_in_place(data, orig_space, dest_space) -> Bool

Whether `data` can serve as its own Datadeps slot in `dest_space`, so that no
copy of it need be allocated.

Requires a `Chunk` that already lives in `dest_space` and whose rewrap would be
the identity (see `slot_rewrap_is_identity`).

The test is deliberately type-based rather than value-based, which is what lets
it fire for data the planning process cannot touch: under uniform execution (MPI)
every rank plans every task, and under Distributed the chunk may be homed on
another worker. In both cases the alternative is a `move_rewrap` that reproduces,
message by message, data already sitting where it is needed -- for a wrapper like
`HaloArray` that is a broadcast of the header plus one transfer per child, per
argument, per region. `chunktype` is uniform across ranks, so the decision is
too, and the resulting slot is the caller's own `Chunk`, whose handle is uniform
as well.
"""
function slot_is_already_in_place(data, orig_space, dest_space)
    data isa Chunk || return false
    orig_space == dest_space || return false
    return slot_rewrap_is_identity(chunktype(data))
end

function generate_slot!(state::DataDepsState, dest_space, data)
    # N.B. We do not perform any sync/copy with the current owner of the data,
    # because all we want here is to make a copy of some version of the data,
    # even if the data is not up to date.
    orig_space = memory_space(data)
    @check_uniform(orig_space)
    to_proc = first(processors(dest_space))
    @check_uniform(to_proc)
    from_proc = first(processors(orig_space))
    @check_uniform(from_proc)
    @check_uniform(typeof(data))
    dest_space_args = get!(IdDict{Any,Any}, state.remote_args, dest_space)
    aliased_object_cache = AliasedObjectCache(current_acceleration(), dest_space, state.ainfo_backing_chunk)
    # N.B. Same gate as `@maybelog`, written out so the event `id` (a `rand`
    # call, plus the boxing it feeds) is only generated when logging is enabled.
    ctx = Sch.eager_context()
    logging = !(ctx.log_sink isa TimespanLogging.NoOpLog)
    id = logging ? rand(Int) : 0
    logging && @logstart ctx LogMove LogMoveId(0, ArgPosition(), to_proc, id) data
    tid = something(DATADEPS_CURRENT_TASK[], (;uid=0)).uid
    timing = hier_timing_enabled()
    t0 = timing ? time_ns() : UInt64(0)
    cache_keys = state.ainfo_backing.keys
    n_keys = length(cache_keys)
    reused = reusable_slot(data, orig_space, dest_space)
    data_chunk = if reused !== nothing
        timing && hier_log!(LogHierSlot, 0x01, LogHierSlotId(:reused), time_ns() - t0)
        aliased_object!(Returns(reused), aliased_object_cache, data)::Chunk
    elseif slot_is_already_in_place(data, orig_space, dest_space)
        # Nothing to move: the slot for data already in `dest_space` is the data
        # itself. Going through `move_rewrap` here would allocate a second Chunk
        # (and DRef) over the very same memory, which costs a MemPool round-trip
        # per argument per region and buys nothing. Still route a leaf through
        # `aliased_object!` so the cache records this object as the (never-freed)
        # original for its aliasing key, exactly as the general path does.
        #
        # N.B. The slot is `data` itself, never the cache's value: another
        # argument with the same aliasing key may have registered a different
        # object for it (a `Transpose`'s key is its parent's). And only a leaf
        # may be registered, because `move_rewrap` caches only leaves and
        # rebuilds wrappers around them; a wrapper registered here would be
        # handed out as some later argument's parent copy.
        if move_rewrap_child_types(chunktype(data)) === nothing
            aliased_object!(Returns(data), aliased_object_cache, data)::Chunk
        end
        data
    else
        direct = direct_uninit_slot(current_acceleration(), data, from_proc, to_proc, orig_space, dest_space)
        moved = if direct !== nothing
            # What `move_rewrap` would do on the source worker, done from here:
            # the object cache lives with the planner, and the slot is only
            # allocated, so the source worker has nothing to contribute.
            T_dest, header = direct
            slot = aliased_object!(aliased_object_cache, data) do _
                alloc_slot_with_aliasing!(arena_slot_cacheable(data, orig_space, dest_space) ? nothing : state.slot_pool,
                                         to_proc, dest_space, T_dest, header)
            end
            slot::Chunk
        else
            with(DATADEPS_THUNK_ID=>tid) do
                remotecall_endpoint_toplevel(move_rewrap, current_acceleration(), aliased_object_cache, from_proc, to_proc, orig_space, dest_space, data)
            end
        end
        if timing
            move_ns = time_ns() - t0
            hier_log!(LogHierSlot, 0x01, LogHierSlotId(:moved), move_ns)
            orig_space == dest_space && hier_log!(LogHierSlot, 0x01, LogHierSlotId(:samespace), move_ns)
        end
        moved
    end
    timing && hier_log!(LogHierSlot, 0x01, LogHierSlotId(:total), time_ns() - t0)
    logging && @logfinish ctx LogMove LogMoveId(0, ArgPosition(), to_proc, id) data_chunk
    # Any `CopyKey` copies made just now belong to this slot alone (see
    # `UnkeyedSlots`). Keys are appended in creation order on every rank.
    for i in (n_keys + 1):length(cache_keys)
        key = cache_keys[i]
        key isa CopyKey && add_unkeyed_copy!(state, data_chunk, key)
    end
    @assert memory_space(data_chunk) == dest_space "space mismatch! $dest_space (dest) != $(memory_space(data_chunk)) (actual) ($(typeof(data)) (data) vs. $(typeof(data_chunk)) (chunk)), spaces ($orig_space -> $dest_space)"
    dest_space_args[data] = data_chunk
    state.remote_arg_to_original[data_chunk] = data

    @check_uniform(memory_space(dest_space_args[data]))
    @check_uniform(processor(dest_space_args[data]))
    @check_uniform(dest_space_args[data].handle)

    return dest_space_args[data]
end
function get_or_generate_slot!(state, dest_space, data)
    @assert !(data isa ArgumentWrapper)
    if !haskey(state.remote_args, dest_space)
        state.remote_args[dest_space] = IdDict{Any,Any}()
    end
    if !haskey(state.remote_args[dest_space], data)
        return generate_slot!(state, dest_space, data)
    end
    return state.remote_args[dest_space][data]
end

function is_local(accel::DistributedAcceleration, target)
    return root_worker_id(target) == myid()
end

function remotecall_endpoint_toplevel(f, accel::DistributedAcceleration, cache::AliasedObjectCache, from_proc, to_proc, from_space, to_space, data::Chunk)
    wid = root_worker_id(from_proc)
    if wid == myid()
        return f(accel, cache, from_proc, to_proc, from_space, to_space, unwrap(data))::Chunk
    end
    return remotecall_fetch(wid, f, accel, cache, from_proc, to_proc, from_space, to_space, data) do f, accel, cache, from_proc, to_proc, from_space, to_space, data
        return f(accel, cache, from_proc, to_proc, from_space, to_space, unwrap(data))::Chunk
    end
end
# Allocate the slot directly on the destination worker. Only the element type
# and the `alloc_header` (dimensions, for an array) cross the wire; `data`
# deliberately does not, which is the whole point (a `remotecall_fetch` closing
# over it would serialize the payload).
function remotecall_endpoint_alloc(accel::DistributedAcceleration, to_proc, to_space, ::Type{T}, header) where T
    wid = root_worker_id(to_proc)
    if wid == myid()
        return tochunk(alloc_uninit(to_space, T, header), to_proc, to_space)
    end
    return remotecall_fetch(wid, to_proc, to_space, T, header) do to_proc, to_space, T, header
        return tochunk(alloc_uninit(to_space, T, header), to_proc, to_space)
    end
end

"""
    direct_uninit_slot(accel, data, from_proc, to_proc, from_space, to_space)
        -> Union{Tuple{Type,Any},Nothing}

The type and `alloc_header` of the slot `move_rewrap` would conjure
uninitialized for `data` in `to_space`, when the planning process can tell both
from `data`'s handle alone; `nothing` when only the source worker can.

Creating a slot through `move_rewrap` runs on the source worker, which then
calls back to the planner for each object cache lookup (the cache lives with
the planner) and on to the destination to allocate: ~6 round trips in series
per slot. When the slot is only allocated, none of that needs the source
worker, so `generate_slot!` does the lookups locally and allocates with one
round trip (`alloc_slot_with_aliasing!`). That was ~90% of a flat-mode launch
loop: a 4096^2 matmul with 512^2 tiles on 4 Distributed workers spent 2.8 s of
a 3.4 s loop creating 461 slots under RoundRobin.

Only Distributed qualifies: under MPI the cache is replicated and every rank
takes part in each step.
"""
direct_uninit_slot(::Acceleration, data, from_proc, to_proc, from_space, to_space) = nothing
function direct_uninit_slot(::DistributedAcceleration, data::Chunk, from_proc, to_proc, from_space, to_space)
    T = chunktype(data)
    isconcretetype(T) && T <: DenseArray || return nothing
    # A wrapper is rebuilt from its children on the destination
    move_rewrap_child_types(T) === nothing || return nothing
    T_dest = move_type(from_proc, to_proc, T)
    slot_may_be_uninit(from_space, to_space, T_dest) || return nothing
    # `tochunk` records `domain(x)`, whose ranges span `size(x)`: what
    # `alloc_header` would compute from the array itself.
    dom = domain(data)
    dom isa ArrayDomain || return nothing
    header = map(length, dom.indexes)
    header isa alloc_header_type(T_dest) || return nothing
    # A memoryless argument is passed by value, with no later copy task to
    # fill an uninitialized slot. Match move_rewrap's allocation contract.
    describes_memory(aliasing(data, identity))::Bool || return nothing
    return T_dest, header
end

"""
    alloc_slot_with_aliasing!(pool::SlotPool, to_proc, to_space, ::Type{T}, header) -> Chunk

`remotecall_endpoint_alloc`, but bringing the new slot's aliasing back with it
and memoizing it, so that planning does not pay another round trip to ask.
With `pool` enabled, a dense CPU slot instead comes out of an arena on its
destination, with no round trip at all once the arena is reserved.
"""
alloc_slot_with_aliasing!(to_proc, to_space, ::Type{T}, header) where T =
    alloc_slot_with_aliasing!(nothing, to_proc, to_space, T, header)
function alloc_slot_with_aliasing!(pool::Union{SlotPool,Nothing}, to_proc, to_space, ::Type{T}, header) where T
    if pool !== nothing && _arena_slot_type(T, to_space)
        slot = _arena_slot!(pool, to_proc, to_space, T, header)
        slot === nothing || return slot
    end
    wid = root_worker_id(to_proc)
    slot, ainfo = if wid == myid()
        _alloc_slot_with_aliasing(to_proc, to_space, T, header)
    else
        remotecall_fetch(_alloc_slot_with_aliasing, wid, to_proc, to_space, T, header)
    end
    memoize_ainfo!(ainfo_memo_key(slot, identity), ainfo)
    return slot
end
function _alloc_slot_with_aliasing(to_proc, to_space, ::Type{T}, header) where T
    x = alloc_uninit(to_space, T, header)
    return tochunk(x, to_proc, to_space), aliasing_unwrapped(x, identity)
end

function remotecall_endpoint_transfer(f, accel::DistributedAcceleration, from_proc, to_proc, from_space, to_space, data)
    wid = root_worker_id(to_proc)
    if wid == myid()
        return f(accel, from_proc, to_proc, from_space, to_space, data)
    end
    return remotecall_fetch(wid, f, accel, from_proc, to_proc, from_space, to_space, data) do f, accel, from_proc, to_proc, from_space, to_space, data
        return f(accel, from_proc, to_proc, from_space, to_space, data)
    end
end

function remotecall_endpoint_transfer(f, accel::DistributedAcceleration, from_proc, to_proc, from_space, to_space, data::GPUArraysCore.AbstractGPUArray)
    if root_worker_id(to_proc) == myid()
        return f(accel, from_proc, to_proc, from_space, to_space, data)
    end
    # Keep the device allocation on its owner. Serializing a raw GPU array
    # loses that ownership (and some backends cannot serialize it at all).
    # A Chunk lets move dispatch to the backend's cross-worker transport.
    chunk = tochunk(data, from_proc, from_space)
    return remotecall_endpoint_transfer(f, accel, from_proc, to_proc, from_space, to_space, chunk)
end

#==============================================================================
  move_rewrap header + children protocol

  Wrappers that share underlying storage (SubArray, triangular, ChunkView,
  HaloArray, ...) register:
    move_rewrap_parts(x) -> (children::Tuple, header) | nothing (leaf)
    move_rewrap_build(T, children, header) -> reconstructed value
    move_rewrap_child_types(T) -> Tuple of child types | nothing (leaf)
    move_rewrap_header_mode(T) -> :none | :broadcast | :replicated
    move_rewrap_result_type(T, child_chunktypes, header) -> result DataType

  Distributed and MPI accelerations share one generic move_rewrap that
  transfers/shares children, carries or broadcasts the header, then rebuilds.
==============================================================================#

# Leaf defaults
move_rewrap_parts(x) = nothing
move_rewrap_child_types(::Type) = nothing
move_rewrap_header_mode(::Type) = :none

# Tuple aggregates share their children's storage without becoming a child's
# cached leaf slot when both describe exactly the same memory.
move_rewrap_parts(x::Tuple) = (x, nothing)
move_rewrap_build(::Type{<:Tuple}, children, ::Nothing) = children
move_rewrap_child_types(::Type{T}) where {T<:Tuple} = fieldtypes(T)
move_rewrap_result_type(::Type{<:Tuple}, child_types, ::Nothing) = Tuple{child_types...}
move_rewrap_parts(x::NamedTuple) = (values(x), nothing)
move_rewrap_build(::Type{<:NamedTuple{names}}, children, ::Nothing) where names =
    NamedTuple{names}(children)
move_rewrap_child_types(::Type{T}) where {T<:NamedTuple} = fieldtypes(T)
move_rewrap_result_type(::Type{<:NamedTuple{names}}, child_types, ::Nothing) where names =
    NamedTuple{names,Tuple{child_types...}}

# SubArray: parent payload + indices header
move_rewrap_parts(x::SubArray) = ((parent(x),), parentindices(x))
move_rewrap_build(::Type{<:SubArray}, (p,), inds) = view(p, inds...)
move_rewrap_child_types(::Type{T}) where {T<:SubArray} = (T.parameters[3],)
move_rewrap_header_mode(::Type{<:SubArray}) = :broadcast
move_rewrap_result_type(::Type{<:SubArray}, (PT,), inds) =
    Base.promote_op(view, PT, typeof.(inds)...)

# Triangular wrappers: parent payload, empty header
for wrapper in (UpperTriangular, LowerTriangular, UnitUpperTriangular, UnitLowerTriangular)
    @eval begin
        move_rewrap_parts(x::$wrapper) = ((parent(x),), nothing)
        move_rewrap_build(::Type{<:$wrapper}, (p,), ::Nothing) = $wrapper(p)
        move_rewrap_child_types(::Type{T}) where {T<:$wrapper} = (T.parameters[2],)
        move_rewrap_result_type(::Type{<:$wrapper}, (PT,), ::Nothing) =
            $wrapper{eltype(PT),PT}
    end
end

# Transpose/Adjoint: parent payload, empty header. These must not be leaves:
# their `aliasing` *is* their parent's, so as leaves a wrapper and its parent
# shared one aliased-object cache key, and whichever reached a space first
# became the other's slot (a `Transpose` handed to a task asking for the
# `Matrix`, or vice versa). As wrappers, only the parent is cached, and each
# argument gets its own wrapper rebuilt around the shared copy.
for wrapper in (Transpose, Adjoint)
    @eval begin
        move_rewrap_parts(x::$wrapper) = ((parent(x),), nothing)
        move_rewrap_build(::Type{<:$wrapper}, (p,), ::Nothing) = $wrapper(p)
        move_rewrap_child_types(::Type{T}) where {T<:$wrapper} = (T.parameters[2],)
        # N.B. Not `$wrapper{eltype(PT),PT}`: the wrapper's eltype is the
        # transposed/adjointed element type, which differs for nested arrays.
        move_rewrap_result_type(::Type{<:$wrapper}, (PT,), ::Nothing) =
            Base.promote_op($wrapper, PT)
    end
end

# PermutedDimsArray and ReshapedArray have no `aliasing` method of their own;
# the generic struct fallback describes them by their parent's memory. As
# leaves they were therefore *moved whole*, giving each one a private copy of
# its parent's memory in the destination space, which the dependency tracking
# (which assumes one copy of any memory per space) cannot keep coherent: a
# write through the parent was invisible to the wrapper, and vice versa. As
# wrappers they share the parent's copy.
#
# PermutedDimsArray: the permutation is a type parameter, so no header is needed
move_rewrap_parts(x::PermutedDimsArray) = ((parent(x),), nothing)
move_rewrap_build(::Type{<:PermutedDimsArray{T,N,perm}}, (p,), ::Nothing) where {T,N,perm} =
    PermutedDimsArray(p, perm)
move_rewrap_child_types(::Type{T}) where {T<:PermutedDimsArray} = (T.parameters[5],)
move_rewrap_result_type(::Type{<:PermutedDimsArray{T,N,perm,iperm}}, (PT,), ::Nothing) where {T,N,perm,iperm} =
    PermutedDimsArray{eltype(PT),N,perm,iperm,PT}
# ReshapedArray: the shape is a value, so it is carried as the header
move_rewrap_parts(x::Base.ReshapedArray) = ((parent(x),), size(x))
move_rewrap_build(::Type{<:Base.ReshapedArray}, (p,), dims) = reshape(p, dims)
move_rewrap_child_types(::Type{T}) where {T<:Base.ReshapedArray} = (T.parameters[3],)
move_rewrap_header_mode(::Type{<:Base.ReshapedArray}) = :broadcast
move_rewrap_result_type(::Type{<:Base.ReshapedArray}, (PT,), dims) =
    Base.promote_op(reshape, PT, typeof(dims))

# Nested Chunk: unwrap on the owner and recurse
move_rewrap(accel, cache::AliasedObjectCache, from_proc::Processor, to_proc::Processor, from_space::MemorySpace, to_space::MemorySpace, data::Chunk) =
    remotecall_endpoint_toplevel(move_rewrap, accel, cache, from_proc, to_proc, from_space, to_space, data)

function move_rewrap(accel, cache::AliasedObjectCache, from_proc::Processor, to_proc::Processor, from_space::MemorySpace, to_space::MemorySpace, data)
    parts = move_rewrap_parts(data)
    if parts === nothing
        # Leaf: materialize the slot in the destination space, sharing via the
        # aliased-object cache. For a dense isbits payload crossing a space
        # boundary the bytes need not travel at all -- Datadeps' copy-to phase
        # establishes the contents, and for a wrapper (a view, say) it copies
        # only the wrapper's own spans rather than the whole backing array.
        # See `slot_may_be_uninit` for why this is safe.
        ainfo = aliasing(cache.accel, data, identity)
        T_dest = move_type(from_proc, to_proc, typeof(data))
        if slot_may_be_uninit(from_space, to_space, T_dest) && describes_memory(ainfo)::Bool
            return aliased_object!(cache, data; ainfo) do data
                return remotecall_endpoint_alloc(accel, to_proc, to_space, T_dest, alloc_header(data))
            end
        end
        return aliased_object!(cache, data; ainfo) do data
            return remotecall_endpoint_transfer(accel, from_proc, to_proc, from_space, to_space, data) do accel, from_proc, to_proc, from_space, to_space, data
                return tochunk(libc_backed(move(from_proc, to_proc, data)), to_proc, to_space)
            end
        end
    end
    # Wrapper: recurse on children, then rebuild with header on the destination
    children, header = parts
    T = typeof(data)
    child_chunks = map(c -> move_rewrap(accel, cache, from_proc, to_proc, from_space, to_space, c), children)
    for cc in child_chunks
        @check_uniform(cc.handle)
    end
    return remotecall_endpoint_transfer(accel, from_proc, to_proc, from_space, to_space, child_chunks) do accel, from_proc, to_proc, from_space, to_space, child_chunks
        # Recursion already materialized these children in the destination
        # space. Reusing the original source processor here mislabels their
        # handles and can route a destination-owned GPU Chunk to the sender.
        children_local = map(unwrap, child_chunks)
        v_new = move_rewrap_build(T, children_local, header)
        return tochunk(v_new, to_proc, to_space)
    end
end
