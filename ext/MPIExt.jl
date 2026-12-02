module MPIExt

import Dagger
import Dagger: Thunk, Chunk, Processor, MemorySpace
import Dagger: @dagdebug, @opcounter

# Types and generic functions from Dagger that this extension either
# extends with new methods (for MPI-specific types) or calls directly.
import Dagger:
    AbstractAliasing, accelerate!, accel_matches_proc, accel_kind, aliased_object!,
    AliasedObjectCache, AliasedObjectCacheStore, aliasing, aliasing_unwrapped,
    bind_moved_argument,
    chunktype, ChunkView, check_uniform, check_uniformity!, CHECK_UNIFORMITY,
    cleanup_tasks_accel!, constrain, CPURAMMemorySpace,
    current_acceleration, CyclicProcGrid, datasize, default_enabled,
    default_memory_space, default_processor, default_procgrid,
    finalize_acceleration!, execute!, fetch_handle, fire_order_key, get_parent,
    get_processors, gpu_kernel_backend, gpu_memory_kind,
    initialize_acceleration!, inplace_mpi_alloc, inplace_mpi_build,
    inplace_mpi_parts, InvalidScope, ipc_copyto!, ipc_eligible,
    ipc_export, ipc_materialize, IPC_MIN_BYTES, ipc_release!, ipc_type_eligible, is_local,
    istask, LockedObject, memory_space, memory_spaces, MemorySpan,
    memory_spans, move, move!, move_rewrap, move_rewrap_build, DATADEPS_THUNK_ID,
    mpi_device_direct, mpi_device_sync, mpi_library_gpu_aware, mpi_remap_space,
    myid,
    move_rewrap_child_types, move_rewrap_header_mode, move_rewrap_parts,
    move_rewrap_result_type, move_type, multi_span_gather!,
    multi_span_scatter!, next_id, NoAliasing, Options, OSProc,
    partition_affinity_id, post_stage_array_chunks!, processors, ProcessScope, proc_in_scope,
    remotecall_endpoint_toplevel, RemotePtr, root_worker_id, same_node,
    schedule_argument_move, sch_handle, select_processors_uniform!, set_key_stored!,
    set_stored!, short_name, span_len, stage_acquire!, stage_release!,
    stage_to_host!, system_uuid, task_processor_preference, ThreadProc, to_tag,
    tochunk, tochunk_pset, uniform_execution, UnknownAliasing, unwrap,
    unwrap_weak_checked, value_memory_space, WeakChunk, with_context!,
    _with_default_acceleration

import MemPool
import MemPool: DRef, poolget, poolset

# `Base.ScopedValues` only exists on Julia 1.11+; on 1.10 (LTS) fall back to the
# `ScopedValues` package (a Dagger dependency), matching `src/Dagger.jl`.
if !isdefined(Base, :ScopedValues)
    import ScopedValues: ScopedValue, @with, with
else
    import Base.ScopedValues: ScopedValue, @with, with
end

import TaskLocalValues: TaskLocalValue
import DataStructures: PriorityQueue

import Random
import Serialization

using MPI

# DataType object hashes are rank-local when core or user code loads from source.
# This is diagnostic-only: preserve fully qualified modules and type parameters,
# without changing Julia's hashing or any normal execution identity.
function check_uniform(T::Type, original=T)
    CHECK_UNIFORMITY[] && uniform_execution() || return true
    return check_uniform(hash(sprint(show, T; context=:module=>nothing)), original)
end

function check_uniform(value::Integer, original=value)
    CHECK_UNIFORMITY[] && uniform_execution() || return true
    # A rank-local graph is not a world-wide collective
    mpi_world_acceleration() || return true
    comm = MPI.COMM_WORLD
    rank = MPI.Comm_rank(comm)
    matched = compare_all(value, comm)
    if !matched
        if rank == 0
            Core.print("[$rank] Found non-uniform value!\n")
        end
        Core.print("[$rank] value=$value, original=$original\n")
        throw(ArgumentError("Non-uniform value"))
    end
    # N.B. No `MPI.Barrier` here. `compare_all` above already *is* an arrival
    # barrier -- it cannot return until every other rank has entered it and
    # sent -- so a barrier afterwards synchronizes nothing extra, while a
    # blocking one is actively harmful under Dagger's multithreaded runtime:
    #
    #  * `MPI.Barrier` is a blocking `ccall`, so it parks the calling OS thread
    #    inside MPI until every rank arrives. That thread runs no other Julia
    #    task meanwhile -- in particular not `bcast_relay_loop`, the progress
    #    engine other ranks depend on to have a broadcast forwarded.
    #  * Julia cannot see into a plain `ccall`, so the parked thread never
    #    reaches a GC safepoint: any other thread that requests a collection
    #    stalls there until the barrier returns, which takes the relay down with
    #    it even when a second thread was free to run it.
    #
    #    Those two close a real cross-rank cycle. Rank r parks here waiting for
    #    rank s; rank s is waiting on a broadcast whose next hop is r's relay,
    #    which cannot run; so s never reaches this barrier and r never leaves
    #    it. `MPI.Barrier` has no deadlock detection either, so it surfaces as a
    #    CI job silently exhausting its timeout. The P2P inside `compare_all` is
    #    covered by `mpi_deadlock_detect` and yields, so it has neither problem.
    return matched
end

# MPI tag reserved for `compare_all` / `check_uniform` P2P only. It must not
# collide with ordinary Dagger message tags on the same `comm` (which come from
# `to_tag` = thunk/ref IDs, and which `remotecall_endpoint_toplevel` broadcast
# metadata uses `0` for), or ranks steal each other's messages and hang until
# `mpi_deadlock_detect` fires.
#
# Use the top of the MPI tag space (`MPI.tag_ub()`): `take_ref_id!` asserts every
# ordinary tag is below the top two reserved tags, so this value cannot
# collide with one. `tag_ub()` is a valid tag (the MPI standard allows tags in
# `0:MPI_TAG_UB`) and is a library constant identical on every rank, which the
# cross-rank uniformity sends/receives require. (Computed lazily rather than as a
# load-time `const`, since MPI is not yet initialized at module load.)
compare_all_mpi_tag() = UInt32(MPI.tag_ub())
# Keep both uniformity checks and collective rounds outside ordinary task tags.
ordinary_mpi_tag_limit() = MPI.tag_ub() - 1
@inline function ordinary_mpi_tag(tag::Integer)
    @assert !MPI.Initialized() || 0 <= tag < ordinary_mpi_tag_limit() "MPI task tag $tag is outside the ordinary tag range"
    return tag
end

function compare_all(value, comm)
    rank = MPI.Comm_rank(comm)
    size = MPI.Comm_size(comm)
    size == 1 && return true
    tag = compare_all_mpi_tag()
    # Integer checks dominate replicated planning. Every peer receives the
    # exact same serialized value, so build its payload once rather than have
    # MPI.isend serialize it anew for each peer. Keep the general transport for
    # values which may use the raw-parts protocol (e.g. arrays).
    serialized = value isa Integer ? MPI.serialize(value) : nothing
    for i in 0:(size-1)
        if i != rank
            if serialized === nothing
                send_yield(value, comm, i, tag)
            else
                @opcounter :send_yield_serialized
                req = MPI.Isend(serialized, comm; dest=i, tag)
                __wait_for_request(req, comm, rank, i, tag, "send_yield", "send")
            end
        end
    end
    match = true
    for i in 0:(size-1)
        if i != rank
            other_value = recv_yield(comm, i, tag)
            if value != other_value
                match = false
            end
        end
    end
    return match
end

"""
    sync_mpi_rng!(comm)

Broadcast a seed from rank 0 and `Random.seed!` it on every rank so default
RNGs are coherent under SPMD MPI acceleration.
"""
function sync_mpi_rng!(comm::MPI.Comm)
    seed = Ref{UInt64}(0)
    if MPI.Comm_rank(comm) == 0
        seed[] = rand(Random.RandomDevice(), UInt64)
    end
    MPI.Bcast!(seed, 0, comm)
    Random.seed!(seed[])
    return seed[]
end

"""
    check_mpi_rng_coherent!(comm)

Probe `rand(UInt64)` on every rank and throw if any rank differs. Always runs
(independent of `CHECK_UNIFORMITY[]`) because coherent RNGs are required for
SPMD correctness after MPI acceleration init.
"""
function check_mpi_rng_coherent!(comm::MPI.Comm)
    probe = rand(UInt64)
    if !compare_all(probe, comm)
        throw(ArgumentError("Non-uniform RNG under MPI acceleration"))
    end
    return true
end

struct MPIAcceleration <: Dagger.Acceleration
    comm::MPI.Comm
end
MPIAcceleration() = MPIAcceleration(MPI.COMM_WORLD)

# Whether the acceleration of the current task spans every rank (is not a rank-local graph)
mpi_world_acceleration() = (a = Dagger.current_acceleration(); !(a isa MPIAcceleration) || a.comm == MPI.COMM_WORLD)

aliasing(accel::MPIAcceleration, x::Chunk, T) =
    Dagger.memoized_chunk_aliasing(() -> _aliasing_bcast(accel, x, T), x, T)

"""
    mpi_ainfo_owner(x) -> Int

The rank whose copy of `x` is the one that can be inspected to derive its
aliasing info, or `-1` when every rank can answer for itself.

`-1` covers data that no single rank owns: a plain value, or a `Chunk` created
under a temporary `DistributedAcceleration` (or on a worker thread that did not
inherit the MPI TLS) and therefore carrying a `DRef` rather than an `MPIRef`.
"""
mpi_ainfo_owner(x::Chunk) = x.handle isa MPIRef ? x.handle.rank : -1
mpi_ainfo_owner(@nospecialize(x)) = -1

# `x`'s aliasing info as its owner sees it, stamped with the owning rank so that
# spans from different ranks -- whose SPMD heaps have very similar address
# layouts -- can never appear to alias each other.
function mpi_owner_ainfo(@nospecialize(x), dep_mod, owner::Int)
    ainfo = _with_default_acceleration() do
        mpi_raw_aliasing(x, dep_mod)
    end
    return owner < 0 ? ainfo : mpi_remap_ainfo(ainfo, owner)
end

# How to read the local aliasing info out of each kind of handle. Runs under the
# default acceleration (see `mpi_owner_ainfo`), on the owning rank only.
mpi_raw_aliasing(@nospecialize(x), dep_mod) = aliasing(x, dep_mod)

"""
    _aliasing_bcast(accel::MPIAcceleration, x, dep_mod)

The owner computes `x`'s aliasing info and broadcasts it; every other rank
receives it. All ranks must call this at the same logical point, since it is a
collective.

Prefer letting Phase 1 resolve a whole region's arguments in one exchange
(`batch_aliasing`) and reading the results back out of the region memo; this
per-argument form is the fallback for arguments the batch did not cover.
"""
function _aliasing_bcast(accel::MPIAcceleration, @nospecialize(x), dep_mod)
    owner = mpi_ainfo_owner(x)
    if owner < 0
        return _with_default_acceleration() do
            mpi_raw_aliasing(x, dep_mod)
        end
    end
    tag = to_tag()
    check_uniform(tag)
    rank = MPI.Comm_rank(accel.comm)
    ainfo = if owner == rank
        @opcounter :aliasing_bcast_send_yield
        bcast_yield(accel.comm, owner, tag, mpi_owner_ainfo(x, dep_mod, owner))
    else
        bcast_yield(accel.comm, owner, tag)
    end
    check_uniform(ainfo)
    return ainfo
end

"""
    batch_aliasing(accel::MPIAcceleration, arg_ws)

Resolve a whole batch of arguments' aliasing info in one exchange per owning
rank, instead of one broadcast per argument.

Replicated planning makes every per-argument `aliasing` call a rendezvous: a rank
that reaches argument `i` waits there until all its peers do, so a region's
planning becomes a chain of `nargs` round-trips whose length grows with both the
region and the rank count. The batch is a *uniform* list -- every rank walks the
same arguments in the same order -- so an index into it names the same argument
everywhere, which is all that is needed to exchange the answers wholesale: each
owning rank broadcasts the ainfos for its own arguments keyed by index.

The results also seed the region's aliasing memo, so the rest of planning (slot
generation, remainder computation, the write-back epilogue) finds them already
answered and communicates no further.
"""
function Dagger.batch_aliasing(accel::MPIAcceleration, arg_ws::Vector{Dagger.ArgumentWrapper})
    n = length(arg_ws)
    n == 0 && return Pair{Dagger.ArgumentWrapper,Dagger.AliasingWrapper}[]
    objs = Any[arg_w.arg for arg_w in arg_ws]
    dep_mods = Any[arg_w.dep_mod for arg_w in arg_ws]
    ainfos = Dagger.batch_ainfos(accel, objs, dep_mods)
    return Pair{Dagger.ArgumentWrapper,Dagger.AliasingWrapper}[
        arg_ws[i] => Dagger.AliasingWrapper(ainfos[i]) for i in 1:n]
end

"""
    batch_ainfos(accel::MPIAcceleration, objs, dep_mods)

One exchange per owning rank for a whole batch of objects, instead of one
broadcast each. See `batch_aliasing` above for why this shape matters.
"""
function Dagger.batch_ainfos(accel::MPIAcceleration, objs::Vector, dep_mods::Vector)
    n = length(objs)
    n == 0 && return AbstractAliasing[]
    comm = accel.comm
    rank = MPI.Comm_rank(comm)
    check_uniform(UInt64(n))
    timing = Dagger.HIER_TIMING[]
    t0 = timing ? time_ns() : UInt64(0)

    owners = Vector{Int}(undef, n)
    ainfos = Vector{Union{Nothing,AbstractAliasing}}(nothing, n)
    mine = Dict{Int,AbstractAliasing}()
    for i in 1:n
        owner = mpi_ainfo_owner(objs[i])
        owners[i] = owner
        if owner < 0
            # Answerable on every rank, so nothing to exchange
            ainfos[i] = mpi_owner_ainfo(objs[i], dep_mods[i], owner)
        elseif owner == rank
            mine[i] = mpi_owner_ainfo(objs[i], dep_mods[i], owner)
        end
    end

    # `owners` is itself uniform, so every rank knows which ranks have something
    # to say and skips the rest: one broadcast per *contributing* rank.
    roots = sort!(unique!(filter(>=(0), copy(owners))))
    for root in roots
        tag = to_tag()
        check_uniform(tag)
        received = if root == rank
            @opcounter :aliasing_bcast_send_yield
            bcast_yield(comm, root, tag, mine)
        else
            bcast_yield(comm, root, tag)
        end::Dict{Int,AbstractAliasing}
        for (i, ainfo) in received
            ainfos[i] = ainfo
        end
    end

    results = Vector{AbstractAliasing}(undef, n)
    for i in 1:n
        ainfo = ainfos[i]
        if ainfo === nothing
            error("batch_ainfos: rank $rank received no aliasing info for object $i (owner $(owners[i]))")
        end
        # Take back whatever the memo now holds, so this batch and every later
        # lookup of the same object agree even if an entry was already there.
        results[i] = Dagger.memoize_ainfo!(Dagger.ainfo_memo_key(objs[i], dep_mods[i]), ainfo)
    end
    timing && Dagger.hier_log!(Dagger.LogHierAinfo, 0x01, Dagger.LogHierAinfoId(), (time_ns() - t0, n))
    return results
end

default_processor(accel::MPIAcceleration) = MPIOSProc(accel.comm, 0)
default_processor(accel::MPIAcceleration, x) = MPIOSProc(accel.comm, 0)
default_processor(accel::MPIAcceleration, x::Chunk) = MPIOSProc(x.handle.comm, x.handle.rank)
default_processor(accel::MPIAcceleration, x::Function) = MPIOSProc(accel.comm, MPI.Comm_rank(accel.comm))
default_processor(accel::MPIAcceleration, T::Type) = MPIOSProc(accel.comm, MPI.Comm_rank(accel.comm))
uniform_execution(accel::MPIAcceleration) = true
accel_kind(::MPIAcceleration) = :mpi

# Children / uniform-processor caches are shared across reusable scheduler
# tasks. Protect both with one lock; never mutate them unlocked.
const MPI_PROC_CACHE_LOCK = Threads.ReentrantLock()
const MPIClusterProcChildren = Dict{MPI.Comm, Set{Processor}}()
# Keyed by (comm, ambient compute scope): the uniform listing depends on which
# processors the current scope admits (see `uniform_mpi_processors`), not just
# on the communicator.
const MPIUniformProcsCache = Dict{Tuple{MPI.Comm, Dagger.AbstractScope}, Vector{Processor}}()
const MPI_LOCAL_SCOPE_CACHE = Dict{MPI.Comm,Dagger.AbstractScope}()
const MPIThreadScopesCache = Dict{Tuple{MPI.Comm,Int},Vector{Dagger.ExactScope}}()

struct MPIExactScopeMembers
    scopes::Tuple
    members::Dict{Dagger.AbstractScope,Nothing}
end
mutable struct MPIExactScopeMembersCache
    @atomic table::Dict{UInt,MPIExactScopeMembers}
end
const MPI_EXACT_SCOPE_MEMBERS = MPIExactScopeMembersCache(Dict{UInt,MPIExactScopeMembers}())
const MPI_EXACT_SCOPE_MEMBERS_LOCK = ReentrantLock()

# The constructor retains an immutable content hash; collisions are checked
# with the original scope identity. Publish the bounded table whole for
# lock-free reads, without changing UnionScope identity or indexing its Tuple.
# Retain the Set's backing Dict: returning a Union{Nothing,Set} boxes its
# immutable wrapper on the hot path, whereas the Dict is already a reference.
mpi_exact_scope_key(scope::Dagger.UnionScope) = scope.membership_hash
function Dagger.record_union_scope_members!(scope::Dagger.UnionScope, members::Set{Dagger.AbstractScope})
    for inner in members
        inner isa Dagger.ExactScope || return nothing
    end
    record_mpi_exact_scope_members!(scope, members)
    return nothing
end
function record_mpi_exact_scope_members!(scope::Dagger.UnionScope, members::Set{Dagger.AbstractScope})
    key = mpi_exact_scope_key(scope)
    return lock(MPI_EXACT_SCOPE_MEMBERS_LOCK) do
        old = @atomic MPI_EXACT_SCOPE_MEMBERS.table
        hit = get(old, key, nothing)
        backing = members.dict
        if hit !== nothing && length(hit.members) == length(members)
            same_members = true
            for inner in members
                if !haskey(hit.members, inner)
                    same_members = false
                    break
                end
            end
            same_members && (backing = hit.members)
        end
        table = hit === nothing && length(old) >= 256 ? Dict{UInt,MPIExactScopeMembers}() : copy(old)
        # Refresh the tuple reference for this constructor. Equivalent tuples
        # share immutable identity, but comparing distinct large tuple objects
        # recursively on every task would restore a rank-count-dependent cost.
        table[key] = MPIExactScopeMembers(scope.scopes, backing)
        @atomic MPI_EXACT_SCOPE_MEMBERS.table = table
        return backing
    end
end
@inline function mpi_exact_scope_members(scope::Dagger.UnionScope)
    key = mpi_exact_scope_key(scope)
    hit = get((@atomic MPI_EXACT_SCOPE_MEMBERS.table), key, nothing)
    hit !== nothing && hit.scopes === scope.scopes && return hit.members
    return mpi_exact_scope_members_slow(scope)
end
@noinline function mpi_exact_scope_members_slow(scope::Dagger.UnionScope)
    for inner in scope.scopes
        inner isa Dagger.ExactScope || return nothing
    end
    members = Set{Dagger.AbstractScope}(scope.scopes)
    return record_mpi_exact_scope_members!(scope, members)
end

# Drop every cached uniform listing for `comm`, across all scopes.
function invalidate_uniform_cache!(comm::MPI.Comm)
    delete!(MPI_LOCAL_SCOPE_CACHE, comm)
    for key in collect(keys(MPIUniformProcsCache))
        key[1] == comm && delete!(MPIUniformProcsCache, key)
    end
    for key in collect(keys(MPIThreadScopesCache))
        key[1] == comm && delete!(MPIThreadScopesCache, key)
    end
    lock(MPI_EXACT_SCOPE_MEMBERS_LOCK) do
        old = @atomic MPI_EXACT_SCOPE_MEMBERS.table
        table = copy(old)
        for (key, entry) in old
            for inner in entry.scopes
                proc = inner.processor
                if proc isa MPIProcessor && proc.comm == comm
                    delete!(table, key)
                    break
                end
            end
        end
        @atomic MPI_EXACT_SCOPE_MEMBERS.table = table
    end
end

struct MPIClusterProc <: Processor
    comm::MPI.Comm
    function MPIClusterProc(comm::MPI.Comm)
        ensure_children!(comm)
        return new(comm)
    end
end

Dagger.Sch.init_proc(state, proc::MPIClusterProc, log_sink) = Dagger.Sch.init_proc(state, MPIOSProc(proc.comm), log_sink)

MPIClusterProc() = MPIClusterProc(MPI.COMM_WORLD)

# Populate `MPIClusterProcChildren[comm]` once. Safe on the scheduler hot path;
# does not clear the uniform-processor cache on every lookup.
function ensure_children!(comm::MPI.Comm)
    # `@lock` (not `lock(...) do`) so the early `return` on a cache hit actually
    # returns from `ensure_children!`; inside a `do` closure it would only
    # return from the closure and we'd needlessly re-fetch the children below.
    @lock MPI_PROC_CACHE_LOCK begin
        haskey(MPIClusterProcChildren, comm) && return MPIClusterProcChildren[comm]
    end
    # Fetch outside the lock: `get_processors(OSProc())` may remotecall / take
    # OSPROC_PROCESSOR_CACHE and must not run under MPI_PROC_CACHE_LOCK.
    children = get_processors(OSProc())
    @lock MPI_PROC_CACHE_LOCK begin
        if !haskey(MPIClusterProcChildren, comm)
            MPIClusterProcChildren[comm] = children
            # Invalidate only this communicator's uniform listing
            invalidate_uniform_cache!(comm)
        end
        return MPIClusterProcChildren[comm]
    end
end

# Force-refresh children for `comm` (e.g. after processor callbacks change).
function populate_children!(comm::MPI.Comm)
    children = get_processors(OSProc())
    lock(MPI_PROC_CACHE_LOCK) do
        MPIClusterProcChildren[comm] = children
        invalidate_uniform_cache!(comm)
    end
    return children
end

function uniform_mpi_processors(accel::MPIAcceleration)
    # Ensure children first so the `get!` callback never mutates this Dict
    # mid-insertion (via MPIClusterProc / ensure_children!).
    ensure_children!(accel.comm)
    # `get_compute_scope()` reflects the ambient `with_options(scope=...)` at
    # the call site (e.g. inside `stage(::AllocateArray)`), so it must be read
    # outside the cache lookup closure, not memoized away with the comm alone.
    scope = Dagger.get_compute_scope()
    lock(MPI_PROC_CACHE_LOCK) do
        get!(MPIUniformProcsCache, (accel.comm, scope)) do
            children = MPIClusterProcChildren[accel.comm]
            procs = Processor[]
            for i in 0:(MPI.Comm_size(accel.comm)-1)
                for innerProc in children
                    push!(procs, MPIProcessor(innerProc, accel.comm, i))
                end
            end
            # Default placement only targets processors the ambient scope
            # admits. With no explicit scope this is `DefaultScope()`, which
            # (via its `DefaultEnabledTaint`) keeps today's CPU-only behavior;
            # GPU processors remain opt-in, but now via *either* an explicit
            # `assignment` array or a GPU-restricting `with_options(scope=...)`
            # (e.g. `all_gpu_scope`) — previously only the former worked, so
            # allocations made without an explicit assignment (bare `rand`,
            # `similar` on an operation's result, ...) silently fell back to
            # CPU even inside a GPU-only scope.
            filter!(p -> Dagger.proc_in_scope(p, scope), procs)
            select_processors_uniform!(procs, accel)
            procs
        end
    end
end

struct MPIOSProc <: Processor
    comm::MPI.Comm
    rank::Int
end

function MPIOSProc(comm::MPI.Comm)
    rank = MPI.Comm_rank(comm)
    return MPIOSProc(comm, rank)
end

function MPIOSProc()
    return MPIOSProc(MPI.COMM_WORLD)
end

ProcessScope(p::MPIOSProc) = ProcessScope(myid())

function check_uniform(proc::MPIOSProc, original=proc)
    return check_uniform(UInt(1), original) &&
           check_uniform(proc.rank, original)
end

function memory_spaces(proc::MPIOSProc)
    children = get_processors(proc)
    spaces = Set{MemorySpace}()
    for proc in children
        for space in memory_spaces(proc)
            push!(spaces, space)
        end
    end
    return spaces
end

struct MPIProcessScope <: Dagger.AbstractScope
    comm::MPI.Comm
    rank::Int
end

Base.isless(::MPIProcessScope, ::MPIProcessScope) = false
Base.isless(::MPIProcessScope, ::Dagger.ProcessScope) = true
Base.isless(::MPIProcessScope, ::Dagger.NodeScope) = true
Base.isless(::MPIProcessScope, ::Dagger.UnionScope) = true
Base.isless(::MPIProcessScope, ::Dagger.TaintScope) = true
Base.isless(::MPIProcessScope, ::Dagger.AnyScope) = true
Base.isless(::Dagger.ProcessScope, ::MPIProcessScope) = false
Base.isless(::Dagger.NodeScope, ::MPIProcessScope) = false
constrain(x::MPIProcessScope, y::MPIProcessScope) =
    x == y ? y : InvalidScope(x, y)
# Under MPI, every processor reports root_worker_id == myid(), so a local
# ProcessScope intersects any MPIProcessScope as the more specific rank scope
constrain(x::Dagger.ProcessScope, y::MPIProcessScope) =
    x.wid == myid() ? y : InvalidScope(x, y)
constrain(x::Dagger.NodeScope, y::MPIProcessScope) =
    x == Dagger.NodeScope() ? y : Dagger.InvalidScope(x, y)

Base.isless(::Dagger.ExactScope, ::MPIProcessScope) = true
constrain(x::MPIProcessScope, y::Dagger.ExactScope) =
    (y.processor isa MPIProcessor &&
     y.processor.comm == x.comm &&
     y.processor.rank == x.rank) ? y : Dagger.InvalidScope(x, y)

function enclosing_scope(proc::MPIOSProc)
    return MPIProcessScope(proc.comm, proc.rank)
end

function Dagger.to_scope(::Val{:mpi_rank}, sc::NamedTuple)
    if sc.mpi_rank == Colon()
        return Dagger.to_scope(Val{:mpi_ranks}(), merge(sc, (;mpi_ranks=Colon())))
    else
        @assert sc.mpi_rank isa Integer "Expected a single MPI rank for :mpi_rank, got $(sc.mpi_rank)\nConsider using :mpi_ranks instead."
        return Dagger.to_scope(Val{:mpi_ranks}(), merge(sc, (;mpi_ranks=[sc.mpi_rank])))
    end
end
Dagger.scope_key_precedence(::Val{:mpi_rank}) = 2
function Dagger.to_scope(::Val{:mpi_ranks}, sc::NamedTuple)
    comm = get(sc, :mpi_comm, MPI.COMM_WORLD)
    # `:mpi_ranks` is `Colon()` to select every rank, otherwise an iterable of
    # rank indices. (`mpi_rank=r` funnels through here as `mpi_ranks=[r]`.)
    if sc.mpi_ranks == Colon()
        ranks = 0:(MPI.Comm_size(comm)-1)
    else
        ranks = sc.mpi_ranks
    end
    scopes = Dagger.ExactScope[]
    for rank in ranks
        procs = Dagger.get_processors(MPIOSProc(comm, rank))
        rank_scope = MPIProcessScope(comm, rank)
        for proc in procs
            proc_scope = Dagger.ExactScope(proc)
            constrain(proc_scope, rank_scope) isa Dagger.InvalidScope && continue
            push!(scopes, proc_scope)
        end
    end
    return Dagger.UnionScope(scopes)
end
Dagger.scope_key_precedence(::Val{:mpi_ranks}) = 2

"""
    Dagger.gpu_scope(DeviceProc::Type{<:Processor}, dev_id::Function, dev_ids, sc::NamedTuple, ::Val{:mpi}) -> AbstractScope

MPI-specific method of `Dagger.gpu_scope` (dispatched via `Val{:mpi}`, either
because `sc` has `mpi_rank`/`mpi_ranks`, or because `accel_kind(current_acceleration())
== :mpi`). Restricts to `sc.mpi_rank`/`sc.mpi_ranks` when present (GPU key +
`mpi_rank`/`mpi_ranks` combined in one `scope()` call), otherwise every rank
of `sc.mpi_comm`/`MPI.COMM_WORLD` (GPU key alone, under MPI acceleration).
"""
function Dagger.gpu_scope(DeviceProc::Type{<:Processor}, dev_id::Function, dev_ids, sc::NamedTuple, ::Val{:mpi})
    comm = get(sc, :mpi_comm, MPI.COMM_WORLD)
    ranks = if haskey(sc, :mpi_rank)
        [sc.mpi_rank]
    elseif haskey(sc, :mpi_ranks)
        sc.mpi_ranks == Colon() ? (0:(MPI.Comm_size(comm)-1)) : sc.mpi_ranks
    else
        0:(MPI.Comm_size(comm)-1)
    end
    scopes = Dagger.ExactScope[]
    for rank in ranks
        for proc in Dagger.get_processors(MPIOSProc(comm, rank))
            proc isa MPIProcessor || continue
            proc.innerProc isa DeviceProc || continue
            if dev_ids == Colon() || dev_id(proc.innerProc) in dev_ids
                push!(scopes, Dagger.ExactScope(proc))
            end
        end
    end
    return Dagger.UnionScope(scopes)
end

struct MPIProcessor{P<:Processor} <: Processor
    innerProc::P
    comm::MPI.Comm
    rank::Int
end
proc_in_scope(proc::Processor, scope::MPIProcessScope) = false
proc_in_scope(proc::MPIProcessor, scope::MPIProcessScope) =
    proc.comm == scope.comm && proc.rank == scope.rank

function check_uniform(proc::MPIProcessor, original=proc)
    return check_uniform(UInt(2), original) &&
           check_uniform(proc.rank, original) &&
           # Compare the logical identity (kind + ordinal), not the raw struct:
           # device handles/UUIDs of GPU processors are rank-local
           check_uniform(hash(short_name(proc.innerProc)), original)
end

Dagger.iscompatible_func(::MPIProcessor, opts, ::Any) = true
Dagger.iscompatible_arg(::MPIProcessor, opts, ::Any) = true

# Under uniform (SPMD) execution every rank must run each task on the rank it
# was deterministically scheduled to; local work stealing would diverge
Dagger.Sch.stealing_permitted(::MPIProcessor) = false

# Reserve the usual main CPU thread; other processor kinds can classify themselves.
Dagger.is_driver_thread_proc(p::MPIProcessor{Dagger.ThreadProc}) = p.innerProc.tid == 1
Dagger.is_driver_thread_proc(p::MPIProcessor) = Dagger.is_driver_thread_proc(p.innerProc)

default_enabled(proc::MPIProcessor) = default_enabled(proc.innerProc)

Dagger.supports_lapack_panel(proc::MPIProcessor) = Dagger.supports_lapack_panel(proc.innerProc)

# `@stencil`'s inner kernel dispatches on concrete processor types (ThreadProc,
# GPU procs); MPIProcessor is a rank-local wrapper around one of those, so
# forward to whatever it wraps rather than adding an MPI-specific sweep.
Dagger.inner_stencil_proc!(proc::MPIProcessor, f, output, read_vars) =
    Dagger.inner_stencil_proc!(proc.innerProc, f, output, read_vars)

root_worker_id(proc::MPIProcessor) = myid()
root_worker_id(proc::MPIOSProc) = myid()
root_worker_id(proc::MPIClusterProc) = myid()

get_parent(proc::MPIClusterProc) = proc
get_parent(proc::MPIOSProc) = MPIClusterProc(proc.comm)
get_parent(proc::MPIProcessor) = MPIOSProc(proc.comm, proc.rank)

# Rank-deterministic keys: default fire_order_key uses root_worker_id, which
# is always myid() for MPI processors and is not comparable across ranks.
function fire_order_key(proc::MPIClusterProc)
    wid = root_worker_id(proc)
    return (wid, wid)
end
fire_order_key(proc::MPIOSProc) = (proc.rank, 0)
fire_order_key(proc::MPIProcessor) = (get_parent(proc).rank, proc.rank)

function task_processor_preference(accel::MPIAcceleration, task::Thunk, state)
    # N.B. inputs[1] is the function, whose chunk (when wrapped) is deliberately
    # owned by the local rank on every rank — only data arguments carry
    # rank-uniform ownership
    for arg in task.inputs[2:end]
        arg_value = unwrap_weak_checked(Dagger.value(arg))
        arg_chunk = if istask(arg_value)
            Dagger.Sch.load_result(state, arg_value)
        elseif arg_value isa Chunk
            arg_value
        else
            nothing
        end
        if arg_chunk isa Chunk && arg_chunk.handle isa MPIRef
            return arg_chunk.handle.rank
        end
    end
    return nothing
end

short_name(proc::MPIProcessor) = "(MPI: $(proc.rank), $(short_name(proc.innerProc)))"

function get_processors(mosProc::MPIOSProc)
    children = ensure_children!(mosProc.comm)
    mpiProcs = Set{Processor}()
    for proc in children
        push!(mpiProcs, MPIProcessor(proc, mosProc.comm, mosProc.rank))
    end
    return mpiProcs
end

#TODO: non-uniform ranking through MPI groups
#TODO: use a lazy iterator
function get_processors(proc::MPIClusterProc)
    children = ensure_children!(proc.comm)
    result = Set{Processor}()
    for i in 0:(MPI.Comm_size(proc.comm)-1)
        for innerProc in children
            push!(result, MPIProcessor(innerProc, proc.comm, i))
        end
    end
    return result
end

struct MPIMemorySpace{S<:MemorySpace} <: MemorySpace
    innerSpace::S
    comm::MPI.Comm
    rank::Int
end

function Base.:(==)(a::MPIMemorySpace, b::MPIMemorySpace)
    return a.innerSpace == b.innerSpace &&
           a.comm == b.comm &&
           a.rank == b.rank
end
# N.B. Not `space.comm.val`: that is the raw MPI handle, which is a small integer in MPICH
# but a pointer in Open MPI, so it differs from process to process and made every
# uniformity check on a collection of spaces (hash of a Vector{MemorySpace}) report
# divergence between ranks that agree. `==` still distinguishes communicators.
Base.hash(space::MPIMemorySpace, h::UInt=UInt(0)) =
    hash(space.innerSpace, hash(space.rank, hash(:MPIMemorySpace, h)))

function check_uniform(space::MPIMemorySpace, original=space)
    return check_uniform(space.rank, original) &&
           # Compare the logical identity (kind + ordinal), not the raw struct:
           # device handles/UUIDs of GPU memory spaces are rank-local
           check_uniform(hash(short_name(space.innerSpace)), original)
end

short_name(space::MPIMemorySpace) = "(MPI: $(space.rank), $(short_name(space.innerSpace)))"

default_processor(space::MPIMemorySpace) = MPIOSProc(space.comm, space.rank)
default_memory_space(accel::MPIAcceleration) = MPIMemorySpace(CPURAMMemorySpace(myid()), accel.comm, 0)

default_memory_space(accel::MPIAcceleration, x) = MPIMemorySpace(value_memory_space(x), accel.comm, 0)
default_memory_space(accel::MPIAcceleration, x::Chunk) = MPIMemorySpace(CPURAMMemorySpace(myid()), x.handle.comm, x.handle.rank)
default_memory_space(accel::MPIAcceleration, x::Function) = MPIMemorySpace(CPURAMMemorySpace(myid()), accel.comm, MPI.Comm_rank(accel.comm))
default_memory_space(accel::MPIAcceleration, T::Type) = MPIMemorySpace(CPURAMMemorySpace(myid()), accel.comm, MPI.Comm_rank(accel.comm))

function memory_spaces(proc::MPIClusterProc)
    rawMemSpace = Set{MemorySpace}()
    for rnk in 0:(MPI.Comm_size(proc.comm) - 1)
        for innerSpace in memory_spaces(OSProc())
            push!(rawMemSpace, MPIMemorySpace(innerSpace, proc.comm, rnk))
        end
    end
    return rawMemSpace
end

function memory_spaces(proc::MPIProcessor)
    rawMemSpace = Set{MemorySpace}()
    for innerSpace in memory_spaces(proc.innerProc)
        push!(rawMemSpace, MPIMemorySpace(innerSpace, proc.comm, proc.rank))
    end
    return rawMemSpace
end

root_worker_id(mem_space::MPIMemorySpace) = myid()
# Hierarchical Datadeps partitions by this id (analogous to Distributed worker
# id). MPI always reports `root_worker_id == myid()`, so affinity must key on
# the owning rank instead.
partition_affinity_id(space::MPIMemorySpace) = space.rank
partition_affinity_id(proc::MPIProcessor) = proc.rank
partition_affinity_id(proc::MPIOSProc) = proc.rank

function processors(memSpace::MPIMemorySpace)
    # Building the sorted list of a space sorts by `short_name` strings: 1.2 us
    # and 63 allocations per call at 4 threads, 23 us and 1086 at 16 (laptop), on
    # paths that run several times per task (`first(processors(space))` in
    # planning, copies and frees). So it is built once per space and processor
    # generation (the list changes only when processor callbacks do, see
    # `Dagger.processor_generation`); each call gets a copy, because callers may
    # modify what they receive.
    # N.B. The generation is read before the list is built: a list built while
    # the callbacks change is stored under the old generation and never served.
    gen = Dagger.processor_generation()
    # Every table access holds the lock: a new space can then be inserted
    # without cloning all previously cached spaces. Copy only the result, so
    # callers cannot mutate the stored processor list.
    cached = lock(MPI_SPACE_PROCS_LOCK) do
        snap = @atomic MPI_SPACE_PROCS.snap
        if snap.generation == gen
            value = get(snap.table, memSpace, nothing)
            value === nothing || return copy(value::Vector{Processor})
        end
        return nothing
    end
    cached === nothing || return cached
    rawProc = Processor[]
    for innerProc in processors(memSpace.innerSpace)
        push!(rawProc, MPIProcessor(innerProc, memSpace.comm, memSpace.rank))
    end
    # Return a deterministically-ordered vector rather than a `Set`: callers pick
    # the owner processor with `first(processors(space))`, and that choice must be
    # identical on every rank for SPMD uniformity. `Set` iterates in hash order,
    # which is not guaranteed to agree across separately-launched ranks (an
    # `MPIProcessor` embeds an identity-hashed `MPI.Comm`, so its hash — and thus
    # the set's iteration order — can differ per process). Sort by the same
    # rank-uniform identity (`short_name` of the inner processor) used by
    # `check_uniform`.
    sort!(rawProc; by=p->short_name(p.innerProc))
    lock(MPI_SPACE_PROCS_LOCK) do
        snap = @atomic MPI_SPACE_PROCS.snap
        # A newer generation is already stored: this list is out of date
        snap.generation > gen && return
        if snap.generation == gen
            snap.table[memSpace] = rawProc
        else
            table = Dict{MPIMemorySpace,Vector{Processor}}(memSpace => rawProc)
            @atomic MPI_SPACE_PROCS.snap = MPISpaceProcsSnapshot(gen, table)
        end
    end
    return copy(rawProc)
end
# The generation snapshot is replaced when callbacks change. Its table is
# read and extended only under MPI_SPACE_PROCS_LOCK, so a cold pass through S
# spaces stores O(S) entries instead of copying O(S²) entries for publication.
mutable struct MPISpaceProcsSnapshot
    const generation::UInt
    const table::Dict{MPIMemorySpace,Vector{Processor}}
end
mutable struct MPISpaceProcsCache
    @atomic snap::MPISpaceProcsSnapshot
end
const MPI_SPACE_PROCS = MPISpaceProcsCache(MPISpaceProcsSnapshot(UInt(0), Dict{MPIMemorySpace,Vector{Processor}}()))
const MPI_SPACE_PROCS_LOCK = ReentrantLock()

struct MPIRefID
    # 64 bit: the ids of a group graph live above MPI_GROUP_ID_BASE (2^40)
    tid::UInt64
    generic::Bool
    id::UInt64
    function MPIRefID(tid, generic, id)
        @assert tid > 0 || generic "Invalid MPIRefID: tid=$tid, generic=$generic, id=$id"
        return new(tid, generic, id)
    end
end
Base.hash(id::MPIRefID, h::UInt=UInt(0)) =
    hash(id.tid, hash(id.generic, hash(id.id, hash(:MPIRefID, h))))

function check_uniform(ref::MPIRefID, original=ref)
    return check_uniform(ref.tid, original) &&
           check_uniform(ref.generic, original) &&
           check_uniform(ref.id, original)
end

function to_tag()
    if Dagger.in_task()
        # Tag is already assigned
        opts = Dagger.get_tls().task_spec.options
        tag = opts.tag
        if tag !== nothing
            return ordinary_mpi_tag(tag)
        end
        # Tasks spawned outside the datadeps queue may not have a tag option;
        # derive a uniform tag from the thunk ID instead
        return to_tag(take_ref_id!())
    end

    # Generate a tag based on the TID
    @assert !Dagger.Sch.SCHED_MOVE[] "We should not create a tag during Sch move"
    return to_tag(take_ref_id!())
end
# An id of a rank-local graph lives above every valid MPI tag (tags are 31 bit; see `MPI_LOCAL_ID_BASE`), and the ids of a
# group graph (a communicator of k ranks, see "Group graphs") above MPI_GROUP_ID_BASE: neither can be used as a tag as it
# is. A rank-local graph is one rank, and a message on one communicator never mixes with one on another, so only the
# counter part of the id (the low 22 bits) has to be a valid tag: it is one where `MPI.tag_ub()` is at least 2^22 - 1,
# which the first use of a rank-local graph or a group checks.
const MPI_GROUP_ID_BASE = 1 << 40
const MPI_LOCAL_TAG_MASK = (1 << 22) - 1
mpi_tag_of(x::Integer) = x >= MPI_LOCAL_ID_BASE ? Int(x & MPI_LOCAL_TAG_MASK) : ordinary_mpi_tag(x)
to_tag(id::MPIRefID) = mpi_tag_of(id.generic ? id.id : id.tid)

# DATADEPS_THUNK_ID (current task uid for deterministic MPIRefID generation) is owned by
# core Dagger (src/datadeps/queue.jl) and imported below; core datadeps sets it
# and this extension reads it.
# Private internal value for tracking TID-based ID generations
# N.B. Sub-counters are keyed by TID: every rank allocates IDs for a given TID
# in the same deterministic order (sequential SPMD planning, or the fixed
# tochunk sequence within a thunk), so the resulting MPIRefIDs are uniform.
const _MPIREF_TID = LockedObject(Dict{Int,Int}())

# Only handles and in-flight tasks own failure state. The relay's registry is
# weak, so a failed task's exception dies with its last result/task handle.
mutable struct OwnerElisionState
    tid::UInt32
    owner::Int
    @atomic error::Any
    requested_scope::Any
    pinned_scope::Any
    ready::Int
    ready_cond::Union{Threads.Condition,Nothing}
end
OwnerElisionState(tid, owner, err) = OwnerElisionState(tid, owner, err, nothing, nothing, 0, nothing)
struct OwnerFailure
    error::Any
end
struct OwnerMoveReady end
mutable struct OwnerEarlyState
    error::Any
    ready::Int
end
const OWNER_ELISION_STATES = Dict{UInt32,WeakRef}()
const OWNER_ELISION_WAITING = Dict{UInt32,OwnerElisionState}()
const OWNER_ELISION_DIRTY = Threads.Atomic{Bool}(false)
const OWNER_ELISION_LOCK = ReentrantLock()
const OWNER_ELISION_REGISTERED = Ref{UInt}(0)
# A fast owner can notify a rank before its root submits the same task.
const OWNER_ELISION_EARLY = Dict{UInt32,OwnerEarlyState}()
owner_elision_released!(::OwnerElisionState) = (OWNER_ELISION_DIRTY[] = true; nothing)

# Called with OWNER_ELISION_LOCK held. A shared finalizer marks dead weak
# entries; prune once per GC rather than scanning live tasks per argument.
function owner_elision_register!(state::OwnerElisionState)
    if Threads.atomic_xchg!(OWNER_ELISION_DIRTY, false)
        for (tid, ref) in OWNER_ELISION_STATES
            ref.value === nothing && delete!(OWNER_ELISION_STATES, tid)
        end
    end
    finalizer(owner_elision_released!, state)
    OWNER_ELISION_STATES[state.tid] = WeakRef(state)
    return state
end
function owner_elision_lookup(tid::UInt32)
    ref = get(OWNER_ELISION_STATES, tid, nothing)
    return ref === nothing ? nothing : ref.value::Union{OwnerElisionState,Nothing}
end
function owner_elision_deliver!(root::Int, tag::UInt32, err)
    @lock OWNER_ELISION_LOCK begin
        state = owner_elision_lookup(tag)
        if state !== nothing
            @atomic state.error = err
            state.ready_cond === nothing || notify(state.ready_cond)
        end
        if UInt(tag) > OWNER_ELISION_REGISTERED[]
            early = get!(()->OwnerEarlyState(nothing, 0), OWNER_ELISION_EARLY, tag)
            early.error = err
        end
    end
    return
end
function owner_elision_ready!(tag::UInt32)
    @lock OWNER_ELISION_LOCK begin
        state = owner_elision_lookup(tag)
        if state !== nothing
            state.ready += 1
            state.ready_cond === nothing || notify(state.ready_cond)
        end
        if UInt(tag) > OWNER_ELISION_REGISTERED[]
            early = get!(()->OwnerEarlyState(nothing, 0), OWNER_ELISION_EARLY, tag)
            early.ready += 1
        end
    end
    note_mpi_progress!()
    return
end
function owner_elision_wait_ready!(state::OwnerElisionState)
    timer = DeadlockTimer()
    @lock OWNER_ELISION_LOCK begin
        try
            while true
                err = @atomic state.error
                err === nothing || throw(err)
                if state.ready > 0
                    state.ready -= 1
                    return
                end
                timer = mpi_deadlock_detect(timer, MPI.Comm_rank(MPI.COMM_WORLD), state.tid,
                                            "owner-elision argument readiness", state.owner)
                if state.ready_cond === nothing
                    state.ready_cond = Threads.Condition(OWNER_ELISION_LOCK)
                end
                OWNER_ELISION_WAITING[state.tid] = state
                wait(state.ready_cond)
            end
        finally
            delete!(OWNER_ELISION_WAITING, state.tid)
        end
    end
end

# The relay receives readiness independently of task execution, so this tiny
# control send can finish even if its source task has already failed. Data is
# posted only after the destination reaches this argument; later sources then
# observe poison while waiting, without abandoned rendezvous sends.
function owner_elision_request_argument!(comm::MPI.Comm, source::Int, state::OwnerElisionState)
    relay = bcast_state_for(comm)
    buf = bcast_serialize((MPI.Comm_rank(comm), OwnerMoveReady()))
    req = MPI.Isend(buf, relay.bcast_comm; dest=source, tag=state.tid)
    with(POISON_REF => nothing, POISON_TASK => nothing) do
        __wait_for_request(req, relay.bcast_comm, MPI.Comm_rank(comm), source, state.tid,
                           "owner-elision argument readiness", "send")
    end
    return
end

function Serialization.serialize(s::Serialization.AbstractSerializer, state::OwnerElisionState)
    Serialization.serialize_cycle_header(s, state) && return
    Serialization.serialize(s, state.tid)
    Serialization.serialize(s, state.owner)
    Serialization.serialize(s, @atomic(state.error))
    Serialization.serialize(s, state.requested_scope)
    Serialization.serialize(s, state.pinned_scope)
end
function Serialization.deserialize(s::Serialization.AbstractSerializer, ::Type{OwnerElisionState})
    tid = Serialization.deserialize(s)::UInt32
    owner = Serialization.deserialize(s)::Int
    state = @lock OWNER_ELISION_LOCK begin
        found = owner_elision_lookup(tid)
        found === nothing ? owner_elision_register!(OwnerElisionState(tid, owner, nothing)) : found
    end
    Serialization.deserialize_cycle(s, state)
    err = Serialization.deserialize(s)
    err === nothing || (@atomic state.error = err)
    scope = Serialization.deserialize(s)
    state.requested_scope === nothing && (state.requested_scope = scope)
    pinned = Serialization.deserialize(s)
    state.pinned_scope === nothing && (state.pinned_scope = pinned)
    return state
end

mutable struct MPIRef
    comm::MPI.Comm
    rank::Int
    size::Int
    innerRef::Union{DRef, Nothing}
    id::MPIRefID
    owner_elision::Union{OwnerElisionState,Nothing}
end
MPIRef(comm, rank, size, innerRef, id) = MPIRef(comm, rank, size, innerRef, id, nothing)
Base.hash(ref::MPIRef, h::UInt=UInt(0)) = hash(ref.rank, hash(ref.id, hash(:MPIRef, h)))
root_worker_id(ref::MPIRef) = myid()

function check_uniform(ref::MPIRef, original=ref)
    return check_uniform(ref.rank, original) &&
           check_uniform(ref.id, original)
end

function unwrap(handle::MPIRef)
    @assert handle.rank == MPI.Comm_rank(handle.comm) "MPIRef $handle is not owned by this rank: $(handle.rank) != $(MPI.Comm_rank(handle.comm))"
    return unwrap(handle.innerRef)
end

# An MPIRef's data is only inspectable on the rank that owns it; other ranks
# must not attempt to `unwrap`/`aliasing` it during (rank-uniform) planning.
to_tag(ref::MPIRef) = to_tag(ref.id)

move(from_proc::Processor, to_proc::Processor, x::MPIRef) =
    move(from_proc, to_proc, poolget(x; uniform=uniform_execution()))

# Read the size carried on the MPIRef itself: `innerRef` only exists on the
# owning rank, so querying it there would report 0 everywhere else. Non-owning
# ranks hold a placeholder (size 0) since they never see the value at
# construction; this residual per-rank difference is harmless because `datasize`
# only feeds cost-based placement, which uniform (MPI) execution overrides via
# `select_processors_uniform!` (see estimate_task_costs! / schedule!).
datasize(x::MPIRef) = x.size

next_ref_sub_id!(tid) =
    lock(_MPIREF_TID) do counters
        counters[tid] = get(counters, tid, 0) + 1
    end

# Forget completed tasks' ref-ID sub-counters: a finished task generates no
# further IDs, and without cleanup the table grows with every task for the
# whole session. Reclaim at wait_all (datadeps region end) after execution —
# planning (DATADEPS_THUNK_ID=>uid) and in-task tochunk share the same TID key (eager
# uid == thunk id), so reclaiming between planning and execution would collide
# on sub-ids. Rank-local and timing-independent: only handed-out values matter
# for uniformity, and TIDs never recur (monotonic shared counter). Deferral
# does not exhaust MPI tags (tags track monotonic TIDs / hashed (tid,sub)).
mpi_cleanup_tid(tid::Integer) =
    lock(_MPIREF_TID) do counters
        delete!(counters, Int(tid))
    end

function mpi_cleanup_tids!(tids)
    lock(_MPIREF_TID) do counters
        for tid in tids
            delete!(counters, Int(tid))
        end
    end
end

cleanup_tasks_accel!(::MPIAcceleration, tasks) =
    mpi_cleanup_tids!(Iterators.map(t -> Int(t.uid), tasks))

function schedule_argument_move(::MPIAcceleration, thunk_id::Integer, f::Function)
    with(DATADEPS_THUNK_ID => Int64(thunk_id)) do
        f()
    end
    return nothing
end
function schedule_argument_move(accel::MPIAcceleration, thunk_id::Integer, f::Function, opts::Options, @nospecialize(value))
    state = opts._owner_elision
    if !(state isa OwnerElisionState) || !(value isa Chunk) || value isa Chunk{<:Union{Function,Type}}
        return schedule_argument_move(accel, thunk_id, f)
    end
    with(f, DATADEPS_THUNK_ID => Int64(thunk_id), POISON_TASK => state)
    return nothing
end

# MPI is the only backend that observes SCHED_MOVE inside moves (to suppress
# tag creation); the default acceleration performs the move with no scope.
Dagger.sched_move(::MPIAcceleration, to_proc, @nospecialize(value)) =
    with(() -> Dagger.move(to_proc, value), Dagger.Sch.SCHED_MOVE => true)

function take_ref_id!()
    tid = 0
    generic = 0
    id = 0
    if Dagger.in_task()
        tid = sch_handle().thunk_id.id
        id = next_ref_sub_id!(tid)
    elseif (dtid = DATADEPS_THUNK_ID[]) != 0
        # One lookup: a scoped value is a walk of the scope chain, and this runs for every task
        tid = dtid
        id = next_ref_sub_id!(tid)
    else
        if current_task() !== Base.roottask
            throw(ConcurrencyViolationError("Attempted to generate generic MPIRefID in a multi-threaded context"))
        end
        generic = true
        accel = Dagger.current_acceleration()
        if accel isa MPIAcceleration && accel.comm != MPI.COMM_WORLD
            # A rank-local graph (a Datadeps planner running in it, say) must not draw from the
            # counter the world's uniform generic ids come from: the ranks run different numbers
            # of local operations, and the world's ids would stop agreeing
            id = Int(Dagger.eager_next_id(accel))
        else
            id = next_id() # Abuse the TID counter for generic IDs
            check_uniform(id)
        end
    end
    # Only the tag-relevant component must fit in an MPI tag
    # N.B. Skip when MPI is uninitialized (e.g. pure-Distributed callers)
    mpi_tag_of(generic == true ? id : tid)
    return MPIRefID(tid, generic, id)
end

#TODO: partitioned scheduling with comm bifurcation
function tochunk_pset(x, space::MPIMemorySpace; device=nothing, force_nonlocal=false, _owner_elision=nothing, kwargs...)
    @assert space.comm == MPI.COMM_WORLD || MPI.Comm_size(space.comm) == 1 || mpi_is_group(space.comm) "$(space.comm) is neither the world, a rank-local communicator nor a registered group"
    local_rank = MPI.Comm_rank(space.comm)
    Mid = take_ref_id!()
    if local_rank != space.rank || force_nonlocal
        return MPIRef(space.comm, space.rank, 0, nothing, Mid, _owner_elision)
    else
        # type= is for Chunk metadata only; MemPool.poolset does not accept it
        pset_kw = (; (k => v for (k, v) in pairs(kwargs) if k !== :type)...)
        return MPIRef(space.comm, space.rank, sizeof(x), poolset(x; device, pset_kw...), Mid, _owner_elision)
    end
end

const DEADLOCK_DETECT = TaskLocalValue{Bool}(()->true)

const DEADLOCK_WARN_PERIOD = TaskLocalValue{Float64}(()->parse(Float64, get(ENV, "JULIA_DAGGER_MPI_WARN_PERIOD", "10.0")))
const DEADLOCK_TIMEOUT_PERIOD = TaskLocalValue{Float64}(()->parse(Float64, get(ENV, "JULIA_DAGGER_MPI_TIMEOUT_PERIOD", "120.0")))
# Off by default: a full stacktrace buries the one-line diagnosis (which call
# site is waiting) in noise. Opt in with JULIA_DAGGER_MPI_WARN_BACKTRACE=1 when
# that call site itself is the thing in question.
const DEADLOCK_WARN_BACKTRACE = TaskLocalValue{Bool}(()->parse(Bool, get(ENV, "JULIA_DAGGER_MPI_WARN_BACKTRACE", "0")))

# Monotonic count of cross-rank operations this rank has *completed*: every
# finished `Isend`/`Irecv` request and every broadcast payload the relay hands
# to a slot. Only the volume matters, never the value, so relaxed increments
# from any thread are fine.
#
# This is what lets a wait tell "the job is moving and I am behind a peer" from
# "nothing is moving anywhere". A per-wait stopwatch cannot: how long one rank
# waits for another is bounded by the peer's *backlog*, not by any property of
# the wait itself, and datadeps deliberately lets that backlog grow (a region's
# tasks are submitted in one burst, so a non-owner can reach a task's metadata
# wait long before the owner starts it). Add a first-call JIT of the task body
# -- minutes, for a wide `@stencil` -- and a single legitimate wait runs well
# past any fixed timeout. Timing that wait alone reports a deadlock that is not
# there; timing it against this counter reports one only when the rank has
# genuinely stopped doing cross-rank work.
const MPI_PROGRESS = Threads.Atomic{UInt64}(0)
@inline note_mpi_progress!() = (Threads.atomic_add!(MPI_PROGRESS, UInt64(1)); nothing)

"""
    DeadlockTimer()

The stopwatch one cross-rank wait carries, rebuilt (not mutated) on each poll so
it stays isbits and costs no allocation on the wait loops.

`warn_period` is the live threshold and goes to `typemax` once this wait has
warned, so it warns at most once; `base_warn` is the value to restore when the
clock is reset. `last_progress` is the `MPI_PROGRESS` reading this wait was last
judged against. See `mpi_deadlock_detect`.
"""
struct DeadlockTimer
    detect::Bool
    time_start::UInt64
    warn_period::UInt64
    base_warn::UInt64
    timeout_period::UInt64
    last_progress::UInt64
end
function DeadlockTimer()
    warn_period = round(UInt64, DEADLOCK_WARN_PERIOD[] * 1e9)
    return DeadlockTimer(DEADLOCK_DETECT[], time_ns(), warn_period, warn_period,
                         round(UInt64, DEADLOCK_TIMEOUT_PERIOD[] * 1e9),
                         MPI_PROGRESS[])
end
# A present key with `nothing` denotes an active receiver with no competitors.
# Allocate an event only when a second receiver actually needs to wait.
const RECV_WAITING = LockedObject(Dict{Tuple{MPI.Comm, Int, Int}, Union{Base.Event,Nothing}}())

function acquire_recv!(key::Tuple{MPI.Comm,Int,Int})
    while true
        local other_event
        @lock RECV_WAITING begin
            waiting = Dagger.payload(RECV_WAITING)
            if !haskey(waiting, key)
                waiting[key] = nothing
                return
            end
            other_event = waiting[key]
            if other_event === nothing
                other_event = Base.Event()
                waiting[key] = other_event
            end
        end
        wait(other_event::Base.Event)
    end
end

function release_recv!(key::Tuple{MPI.Comm,Int,Int})
    @lock RECV_WAITING begin
        other_event = pop!(Dagger.payload(RECV_WAITING), key)
        other_event === nothing || notify(other_event)
    end
    return
end

# Envelope for the out-of-place raw-bytes MPI path: serialize a small
# descriptor, then send contiguous bitstype buffers. Types register via
# Dagger's inplace_mpi_parts / inplace_mpi_alloc / inplace_mpi_build (same style
# as move_rewrap_parts / move_rewrap_build). Those generics are declared in core
# Dagger so container-specific methods can live in the extension owning the
# container (e.g. `SparseMatrixCSC` in MPISparseExt).
struct InplaceInfo
    type::DataType
    header  # Any MPI-serializable reconstruction metadata
end

# DenseArray: single contiguous buffer + shape header
function Dagger.inplace_mpi_parts(A::DenseArray)
    isbitstype(eltype(A)) || return nothing
    return ((A,), size(A))
end
function Dagger.inplace_mpi_alloc(::Type{T}, shape::Tuple) where {T<:DenseArray}
    # Always materialize on the host: the sender host-stages device arrays,
    # and callers convert to the destination space's native storage
    return (Array{eltype(T)}(undef, shape),)
end
Dagger.inplace_mpi_build(::Type{<:DenseArray}, (A,), ::Tuple) = A

# Host buffers for a Datadeps slot received into CPU memory. Datadeps frees its
# slot copies eagerly at region end, which only releases memory that is
# Libc-backed (see `libc_backed`), so a dense isbits payload is received
# straight into Libc memory: making it freeable afterwards would cost a second,
# GC-managed buffer of the same size plus a copy. Anything else is allocated as
# usual. Not the default allocator: an ordinary received value (a task result,
# a fetch) is never freed eagerly, and malloc'd memory exerts no GC pressure.
mpi_slot_alloc(::Type{T}, shape::Dims) where {T<:DenseArray} =
    isbitstype(eltype(T)) ? (Dagger.alloc_libc_array(eltype(T), shape),) : inplace_mpi_alloc(T, shape)
mpi_slot_alloc(::Type{T}, header) where {T} = inplace_mpi_alloc(T, header)

function supports_inplace_mpi(value)
    if value isa DenseArray && isbitstype(eltype(value))
        return true
    else
        return false
    end
end

# Whether the loaded MPI library is known to support device buffers of `kind`
# (GPU extensions cannot depend on MPI, so they query through this).
# `mpi_device_direct`/`mpi_device_sync`/`mpi_remap_space` defaults live in core
# Dagger (src/gpu.jl); this method refines `mpi_library_gpu_aware`.
function mpi_library_gpu_aware(kind::Symbol)
    MPI.Initialized() || return false
    kind === :CUDA && return MPI.has_cuda()
    kind === :ROC && return MPI.has_rocm()
    # MPI.jl has no has_ze/has_level_zero; Intel GPU-aware MPI is opt-in via
    # Intel MPI + I_MPI_OFFLOAD, or JULIA_MPI_HAS_ONEAPI / DAGGER_MPI_GPU_DIRECT
    if kind === :oneAPI
        env = get(ENV, "JULIA_MPI_HAS_ONEAPI", "")
        !isempty(env) && return something(tryparse(Bool, env), false)
        offload = get(ENV, "I_MPI_OFFLOAD", "")
        isempty(offload) && return false
        something(tryparse(Int, offload), 0) <= 0 && return false
        impl = try
            MPI.MPI_LIBRARY
        catch
            ""
        end
        return occursin(r"(?i)intel|impi", String(impl))
    end
    return false
end

### Same-node device IPC fast path (MPI handle transport)
# Eligibility and export/import live in gpu.jl / GPU extensions. Here we only
# exchange the small handle over MPI P2P and wait for an ack so the sender can
# release its staging allocation. Host staging for the non-IPC path uses
# STAGE_POOLS / stage_* from gpu.jl.

# The sender keeps its staging alive until the receiver acknowledges the
# device-to-device copy; the ack wait polls via Improbe+yield (recv_yield)
function mpi_ipc_send(value, comm, dest, tag)
    info, token = ipc_export(value)
    try
        send_yield(info, comm, dest, tag)
        ack = recv_yield(comm, dest, tag)
        @assert ack === true "Unexpected IPC ack: $(repr(ack))"
    finally
        ipc_release!(token)
    end
    return
end
function mpi_ipc_recv!(dest, comm, src, tag)
    info = recv_yield(comm, src, tag)
    ipc_copyto!(dest, info)
    send_yield(true, comm, src, tag)
    return dest
end
function mpi_ipc_recv_materialize(comm, src, tag)
    info = recv_yield(comm, src, tag)
    value = ipc_materialize(info)
    send_yield(true, comm, src, tag)
    return value
end
function recv_yield!(buffer, comm, src, tag)
    rank = MPI.Comm_rank(comm)
    #Core.println("buffer recv: $buffer, type of buffer: $(typeof(buffer)), is in place? $(supports_inplace_mpi(buffer))")
    if !supports_inplace_mpi(buffer)
        return recv_yield(comm, src, tag), false
    end
    #Core.println("[rank $(MPI.Comm_rank(comm))][tag $tag] Starting recv! from [$src]")

    key = (comm, Int(src), Int(tag))
    acquire_recv!(key)
    try
        return recv_yield_inplace!(buffer, comm, rank, src, tag), true
    finally
        release_recv!(key)
    end
end

# `alloc(T, header)` supplies the buffers a raw-bytes (`InplaceInfo`) payload is
# received into; see `mpi_slot_alloc` for why a caller would pick another one.
function recv_yield(comm, src, tag, alloc=inplace_mpi_alloc)
    rank = MPI.Comm_rank(comm)
    #Core.println("[rank $(MPI.Comm_rank(comm))][tag $tag] Starting recv from [$src]")

    key = (comm, Int(src), Int(tag))
    acquire_recv!(key)
    try
        value = recv_yield_serialized(comm, rank, src, tag)
        if value isa InplaceInfo
            return recv_yield_inplace(value, comm, rank, src, tag, alloc)
        end
        return value
    finally
        release_recv!(key)
    end
end

# Device-resident dense array: receive directly when the MPI library is
# GPU-aware, otherwise through a host staging buffer
function recv_yield_inplace!(array::DenseArray, comm, my_rank, their_rank, tag)
    if mpi_device_direct(array)
        mpi_device_sync(array)
        return _recv_yield_inplace_raw!(array, comm, my_rank, their_rank, tag)
    end
    kind = gpu_memory_kind(array)
    buf = stage_acquire!(kind, sizeof(array))
    GC.@preserve buf begin
        host = unsafe_wrap(Array, Ptr{eltype(array)}(pointer(buf)), size(array))
        _recv_yield_inplace_raw!(host, comm, my_rank, their_rank, tag)
        with_context!(memory_space(array))
        copyto!(array, host)
    end
    # The upload runs on this task's stream; consumers run on other
    # tasks/streams, so it must be visible before we hand the buffer over
    mpi_device_sync(array)
    stage_release!(kind, buf)
    return array
end
recv_yield_inplace!(array::Array, comm, my_rank, their_rank, tag) =
    _recv_yield_inplace_raw!(array, comm, my_rank, their_rank, tag)
const MPI_POLL_SPIN_ITERS = 4096

# Julia's sub-millisecond sleep creates a millisecond-resolution timer. Only
# sticky tasks need that full deschedule: their yield cannot reach spawned work
# in the multiqueue. Re-check on each backoff, since library code can make a
# previously nonsticky task sticky. A nonsticky task can yield fairly after a
# short OS sleep without paying for a timer on each brief MPI handshake.
@inline function mpi_poll_backoff(seconds::Float64)
    if current_task().sticky
        sleep(seconds)
    else
        Libc.systemsleep(seconds)
        yield()
    end
    return nothing
end

@inline function mpi_poll_pause(polls::Int)
    if polls == MPI_POLL_SPIN_ITERS - 1
        mpi_poll_backoff(0.0001)
        return 0
    end
    yield()
    return polls + 1
end

function _recv_yield_inplace_raw!(array, comm, my_rank, their_rank, tag)
    # The destination and its capacity are already known. Post the receive
    # directly instead of using the matched-message path needed for unknown
    # serialized lengths. Concurrent Improbe/Imrecv corrupts host data on the
    # tested Cray stack even without Dagger; ordinary Irecv passes that control.
    buf = MPI.Buffer(array)
    req = MPI.Irecv!(buf, comm; source=their_rank, tag)
    stat = __wait_for_request_status(req, comm, my_rank, their_rank, tag, "recv_yield", "recv")
    count = MPI.Get_count(stat, buf.datatype)
    @assert count == buf.count "recv_yield_inplace: expected $(buf.count) datatype elements, got $count"
    return array
end

function recv_yield_inplace(_value::InplaceInfo, comm, my_rank, their_rank, tag, alloc=inplace_mpi_alloc)
    T = _value.type
    parts = alloc(T, _value.header)
    parts = map(p -> recv_yield_inplace!(p, comm, my_rank, their_rank, tag), parts)
    return inplace_mpi_build(T, parts, _value.header)
end

function recv_yield_serialized(comm, my_rank, their_rank, tag)
    timer = DeadlockTimer()
    polls = 0

    while true
        (got, msg, stat) = MPI.Improbe(their_rank, tag, comm, MPI.Status)
        if got
            if MPI.Get_error(stat) != MPI.SUCCESS
                error("recv_yield failed with error $(MPI.Get_error(stat))")
            end
            count = MPI.Get_count(stat, UInt8)
            Threads.atomic_add!(BCAST_RX_MSGS, 1); Threads.atomic_add!(BCAST_RX_BYTES, count)
            buf = Array{UInt8}(undef, count)
            req = MPI.Imrecv!(MPI.Buffer(buf), msg)
            __wait_for_request(req, comm, my_rank, their_rank, tag, "recv_yield", "recv")
            return MPI.deserialize(buf)
        end
        timer = mpi_deadlock_detect(timer, my_rank, tag, "recv", their_rank)
        polls = mpi_poll_pause(polls)
    end
end

send_yield!(value, comm, dest, tag) =
    _send_yield(value, comm, dest, tag; inplace=true)
send_yield(value, comm, dest, tag) =
    _send_yield(value, comm, dest, tag; inplace=false)
function _send_yield(value, comm, dest, tag; inplace::Bool)
    rank = MPI.Comm_rank(comm)

    #Core.println("[rank $(MPI.Comm_rank(comm))][tag $tag] Starting send to [$dest]: $(typeof(value)), is support inplace? $(supports_inplace_mpi(value))")
    if inplace && supports_inplace_mpi(value)
        if value isa Array
            send_yield_inplace(value, comm, rank, dest, tag)
        elseif mpi_device_direct(value)
            # GPU-aware MPI: hand the device buffer to MPI directly
            mpi_device_sync(value)
            send_yield_inplace(value, comm, rank, dest, tag)
        else
            # Device-resident dense array: stage through a pooled (pinned)
            # host buffer so the raw-bytes protocol works without GPU-aware
            # MPI. Producers may have enqueued work on other streams, so sync
            # before reading.
            mpi_device_sync(value)
            host, buf, kind = stage_to_host!(value)
            GC.@preserve buf begin
                send_yield_inplace(host, comm, rank, dest, tag)
            end
            stage_release!(kind, buf)
        end
    else
        send_yield_serialized(value, comm, rank, dest, tag)
    end
end

function send_yield_inplace(value, comm, my_rank, their_rank, tag)
    @opcounter :send_yield_inplace
    req = MPI.Isend(value, comm; dest=their_rank, tag)
    __wait_for_request(req, comm, my_rank, their_rank, tag, "send_yield", "send")
end

# Send one contiguous part, staging device arrays through host when needed
function send_yield_inplace_part(part, comm, my_rank, their_rank, tag)
    if part isa Array
        send_yield_inplace(part, comm, my_rank, their_rank, tag)
    elseif part isa DenseArray
        # Device-resident dense array: send bytes directly under GPU-aware
        # MPI, or host-staged otherwise (receiver materializes on the host)
        mpi_device_sync(part)
        if mpi_device_direct(part)
            send_yield_inplace(part, comm, my_rank, their_rank, tag)
        else
            host, buf, kind = stage_to_host!(part)
            GC.@preserve buf begin
                send_yield_inplace(host, comm, my_rank, their_rank, tag)
            end
            stage_release!(kind, buf)
        end
    else
        send_yield_inplace(part, comm, my_rank, their_rank, tag)
    end
end

function send_yield_serialized(value, comm, my_rank, their_rank, tag)
    @opcounter :send_yield_serialized
    parts_hdr = inplace_mpi_parts(value)
    if parts_hdr !== nothing
        parts, header = parts_hdr
        send_yield_serialized(InplaceInfo(typeof(value), header), comm, my_rank, their_rank, tag)
        for part in parts
            send_yield_inplace_part(part, comm, my_rank, their_rank, tag)
        end
    else
        req = MPI.isend(value, comm; dest=their_rank, tag)
        __wait_for_request(req, comm, my_rank, their_rank, tag, "send_yield", "send")
    end
end

function __wait_for_request(req, comm, my_rank, their_rank, tag, fn::String, kind::String)
    __wait_for_request_status(req, comm, my_rank, their_rank, tag, fn, kind)
    return nothing
end

function __wait_for_request_status(req, comm, my_rank, their_rank, tag, fn::String, kind::String)
    timer = DeadlockTimer()
    polls = 0
    try
        while true
            finish, status = MPI.Test(req, MPI.Status)
            if finish
                if MPI.Get_error(status) != MPI.SUCCESS
                    error("$fn failed with error $(MPI.Get_error(status))")
                end
                # Every completed request is this rank's proof of life for the
                # waits running concurrently with it (see `MPI_PROGRESS`).
                note_mpi_progress!()
                return status
            end
            timer = mpi_deadlock_detect(timer, my_rank, tag, kind, their_rank)
            polls = mpi_poll_pause(polls)
        end
    catch
        # Request_free does not finish the transfer. Its finalizer releases the
        # Julia buffer, so retain the request until MPI is done with that buffer.
        # An unmatched send can be cancelled; Imrecv has already matched a
        # message and must finish receiving it. Cleanup deliberately ignores
        # poison and sleeps between polls to let peer tasks make progress.
        if !MPI.isnull(req)
            kind == "send" && MPI.Cancel!(req)
            while !MPI.Test(req)
                sleep(0.0001)
            end
        end
        rethrow()
    end
end

function bcast_send_yield(value, comm, root, tag)
    @opcounter :bcast_send_yield
    sz = MPI.Comm_size(comm)
    rank = MPI.Comm_rank(comm)
    for other_rank in 0:(sz-1)
        rank == other_rank && continue
        send_yield(value, comm, other_rank, tag)
    end
end

# Binomial-tree broadcast built from the tagged nonblocking P2P primitives
# (never an MPI collective). Every rank calls this at the same logical point:
# the root passes the value, the others receive from their tree parent,
# forward to their tree children, and return the received value. The tree is
# a pure function of (rank, root, comm size), hence rank-uniform; O(log P)
# latency instead of the root serially sending to P-1 peers.
function bcast_yield(comm, root::Integer, tag, value=nothing)
    @opcounter :bcast_yield
    sz = MPI.Comm_size(comm)
    sz == 1 && return value
    rank = MPI.Comm_rank(comm)
    vrank = mod(rank - root, sz)
    mask = 1
    while mask < sz
        if vrank & mask != 0
            value = recv_yield(comm, mod(rank - mask, sz), tag)
            break
        end
        mask <<= 1
    end
    mask >>= 1
    while mask > 0
        if vrank + mask < sz
            send_yield(value, comm, mod(rank + mask, sz), tag)
        end
        mask >>= 1
    end
    return value
end

# Escalate a wait only while this rank is doing no cross-rank work at all.
#
# Waiting a long time is not evidence of a deadlock (see `MPI_PROGRESS`): it is
# the normal cost of being behind a peer. What *is* evidence is waiting while
# nothing else on this rank completes, so every poll that sees the counter move
# restarts the clock, and the warn/timeout thresholds then measure a stall
# rather than a wait. A real cycle still trips them, just once the work that
# does not depend on it has drained.
function mpi_deadlock_detect(timer::DeadlockTimer, rank, tag, kind, srcdest)
    # A wait on a task's result ends in that task's error when its owner failed
    POISON_REF[] === nothing || mpi_check_poison()
    task_state = POISON_TASK[]
    if task_state !== nothing
        err = @atomic task_state.error
        err === nothing || throw(err)
    end
    timer.detect || return timer
    progress = MPI_PROGRESS[]
    if progress != timer.last_progress
        return DeadlockTimer(true, time_ns(), timer.base_warn, timer.base_warn,
                             timer.timeout_period, progress)
    end
    time_elapsed = (time_ns() - timer.time_start)
    if time_elapsed > timer.warn_period
        # A hang here is a wait cycle across ranks, so which call site is waiting
        # (and on whose behalf) is the whole diagnosis; a bare tag is not enough.
        # The backtrace that pins down the call site is off by default, though --
        # see DEADLOCK_WARN_BACKTRACE.
        if DEADLOCK_WARN_BACKTRACE[]
            @warn "[rank $rank][tag $tag] Hit probable hang on $kind (dest: $srcdest)" stacktrace=sprint(Base.show_backtrace, stacktrace())
        else
            @warn "[rank $rank][tag $tag] Hit probable hang on $kind (dest: $srcdest)"
        end
        return DeadlockTimer(true, timer.time_start, typemax(UInt64), timer.base_warn,
                             timer.timeout_period, progress)
    end
    if time_elapsed > timer.timeout_period
        error("[rank $rank][tag $tag] Hit hang on $kind (dest: $srcdest)")
    end
    return timer
end

# ---------------------------------------------------------------------------
# Dispatch-decoupled binomial-tree broadcast for per-task metadata
#
# `bcast_yield` (above) is a correct O(log P) tree, but when it runs INSIDE a
# task's syncdep-gated `execute!` coroutine an intermediate rank cannot forward
# a broadcast until the scheduler dispatches that same task on it. With many
# per-task metadata broadcasts overlapping (4 ranks × many chunks) that
# "forward only once I'm dispatched" gate closes a cross-rank wait cycle — the
# hang seen on Julia 1.10/1.11.
#
# A non-owner needs none of the task's data to relay/consume the tiny status/
# type payload, so drive the tree from an always-running per-rank relay that
# forwards ON MESSAGE ARRIVAL (independent of task dispatch) over a dedicated
# duplicated `bcast_comm`, delivering payloads to per-tag slots. The root just
# fires to its children and returns; non-roots yield-wait their slot. The wait
# graph then reduces to the acyclic datadeps DAG (receiver → owner compute →
# owner syncdeps), so it cannot deadlock, while keeping the O(log P) tree.
# Only the fixed-size `execute!` metadata uses this path; large value
# broadcasts (poolget/collect/fetch) keep the in-task tree at their sequential,
# non-overlapping points.

# Binomial-tree children of `rank` in the tree rooted at `root` over `sz` ranks
# (identical virtual-rank math to `bcast_yield`, so relay and root agree on the
# topology).
function bcast_tree_children(rank::Int, root::Int, sz::Int)
    vrank = mod(rank - root, sz)
    mask = 1
    while mask < sz
        (vrank & mask != 0) && break
        mask <<= 1
    end
    mask >>= 1
    children = Int[]
    while mask > 0
        if vrank + mask < sz
            push!(children, mod(rank + mask, sz))
        end
        mask >>= 1
    end
    return children
end

# Delivered broadcast payloads for one (root, tag) pair, in arrival order.
#
# N.B. A FIFO, not a one-shot promise, because a tag does NOT identify a single
# broadcast. `to_tag()` returns the planning task's thunk id, so every
# `move_rewrap` header broadcast issued while generating that task's slots
# shares one tag -- including one per level of a nested wrapper, and one per
# argument. A one-shot slot keeps only the last of those: the earlier payload is
# overwritten before its consumer reads it, the consumer then takes the wrong
# value and the next consumer waits forever on a delivery that already happened.
# That is a silent hang, since nothing downstream of the relay is covered by
# `mpi_deadlock_detect`.
#
# Queue order matches sender intent: MPI's non-overtaking guarantee delivers
# same-(source, tag) messages in send order, each relay forwards in that same
# order, and SPMD planning issues and consumes them in one rank-uniform order.
# Keying on the root as well as the tag keeps two roots that happen to share a
# tag from interleaving into a single queue, where no ordering rule applies.
mutable struct BcastSlot
    values::Vector{Any}
    cond::Union{Threads.Condition,Nothing}
    waiters::Int
    BcastSlot() = new(Any[], nothing, 0)
end

mutable struct BcastState
    bcast_comm::MPI.Comm
    slots::Dict{Tuple{Int,UInt32},BcastSlot}
    # Guards `slots`; each slot's condition shares this lock but has its own
    # wait queue. A delivery must only wake that (root, tag)'s consumers, not
    # every task blocked on an unrelated broadcast in the region.
    cond::Threads.Condition
    running::Threads.Atomic{Bool}
    relay::Union{Task,Nothing}
end

# Keyed by the acceleration comm (what `execute!`/`bcast_meta_yield` see). The
# relay owns the duplicated `bcast_comm`, so it can `Improbe(ANY_SOURCE,
# ANY_TAG)` without colliding with main-comm P2P transfers or the in-task
# `bcast_yield` tree.
const BCAST_STATES = LockedObject(Dict{MPI.Comm,BcastState}())

bcast_state_for(comm::MPI.Comm) =
    lock(BCAST_STATES) do states
        states[comm]
    end

bcast_serialize(x) = (io = IOBuffer(); Serialization.serialize(io, x); take!(io))

function bcast_slot!(state::BcastState, key::Tuple{Int,UInt32})
    slot = get(state.slots, key, nothing)
    if slot === nothing
        slot = BcastSlot()
        state.slots[key] = slot
    end
    return slot
end

function bcast_deliver!(state::BcastState, root::Int, tag::UInt32, value)
    if value isa OwnerFailure
        owner_elision_deliver!(root, tag, value.error)
        note_mpi_progress!()
        return
    end
    # `@lock`, not `lock(...) do`: the `do` block is a closure over `state`,
    # `root`, `tag` and `value`, which boxes them and allocates on a path the
    # relay runs for every delivered payload.
    @lock state.cond begin
        slot = bcast_slot!(state, (root, tag))
        push!(slot.values, value)
        cond = slot.cond
        cond === nothing || notify(cond)
    end
    # A delivered payload is cross-rank progress even when it is not the one a
    # given consumer is waiting for (see `MPI_PROGRESS`).
    note_mpi_progress!()
    return
end

# Wake every consumer so each can re-check its own elapsed time. Called by the
# relay while it is idle, which makes the relay the heartbeat that drives
# deadlock detection -- no `Timer` involved, and so nothing that depends on a
# thread reaching the scheduler's idle loop to service libuv.
function bcast_heartbeat!(state::BcastState)
    @lock state.cond begin
        for slot in values(state.slots)
            cond = slot.cond
            cond === nothing || notify(cond)
        end
    end
    @lock OWNER_ELISION_LOCK begin
        for waiting in values(OWNER_ELISION_WAITING)
            notify(waiting.ready_cond::Threads.Condition)
        end
    end
    return
end

function bcast_slot_wait(state::BcastState, root::Int, tag::UInt32)
    key = (root, tag)
    # Enqueueing under the same lock means relay-before-consumer and
    # consumer-before-relay both work: a payload that arrived first is simply
    # already queued when we first look.
    #
    # The wait is routed through `mpi_deadlock_detect` like every other
    # cross-rank wait in this extension. Before, this was a bare `wait` on a
    # one-shot `Event`, so a delivery that was lost (see `BcastSlot`) stalled
    # here forever with nothing to report -- a CI job exhausting its timeout
    # with no error to point at. Re-checks are driven by `bcast_heartbeat!`
    # rather than by polling, so a blocked consumer costs no CPU.
    timer = DeadlockTimer()
    rank = MPI.Comm_rank(state.bcast_comm)
    # `@lock`, not `lock(...) do`: the loop closes over enough of the enclosing
    # frame (`key`, the deadlock-timer state, `rank`) that the closure boxes
    # them, and `timer` -- reassigned across iterations and captured -- becomes
    # a heap `Box`. Inlining the body keeps all of it on the stack; the `return`
    # below still releases the lock, via `@lock`'s `finally`.
    @lock state.cond begin
        slot = bcast_slot!(state, key)
        slot.waiters += 1
        try
            while true
                if !isempty(slot.values)
                    return popfirst!(slot.values)
                end
                # A heartbeat/delivery may have already woken this consumer
                # when teardown runs, leaving it outside the notified queues.
                state.running[] || throw(ConcurrencyViolationError("MPI broadcast relay stopped while a consumer was waiting"))
                timer = mpi_deadlock_detect(timer, rank, tag, "bcast_meta delivery", root)
                # Already-delivered payloads need no condition allocation.
                if slot.cond === nothing
                    slot.cond = Threads.Condition(state.cond.lock)
                end
                wait(slot.cond::Threads.Condition)
            end
        finally
            slot.waiters -= 1
            # A woken consumer may not have reacquired the lock yet. Retain
            # its slot even if another consumer drains the last payload, or
            # the next delivery would notify a different condition.
            isempty(slot.values) && slot.waiters == 0 && delete!(state.slots, key)
        end
    end
end

# How many consecutive empty probes to spin through before the relay starts
# sleeping between them, and how long it then sleeps.
#
# A bare `Improbe`/`yield()` loop never blocks, so it keeps a whole OS thread at
# 100% forever: a profile of a 4-rank run spent 107 of one thread's 127 samples
# inside `MPI_Improbe`. With one relay per rank that burns one core per rank,
# which is survivable on a workstation but not on a 4-vCPU CI runner hosting 4
# ranks -- there the relays alone claim the entire machine and the threads doing
# real work are left to fight over what is left. The cost scales with rank
# count, so it hits the 4-rank job far harder than the 2-rank one.
#
# Broadcast traffic is bursty -- planning issues them in clusters -- so spin hot
# first and only back off once the burst is clearly over. That keeps the added
# latency off the messages inside a burst and pays it at most once, on the first
# message of the next one.
const BCAST_RELAY_SPIN_ITERS = 4096
const BCAST_RELAY_IDLE_SLEEP = 1e-4
# Heartbeat cadence once idle, counted in backoff iterations: at Julia's 1ms
# timer resolution this wakes blocked consumers roughly every second, enough
# for a 10s warn / 120s error timer and costs nothing when nobody is waiting.
const BCAST_RELAY_HEARTBEAT_ITERS = 1000

# Message traffic of this process (see `Dagger.traffic_stats`): serialized messages and bytes received (point to point or by the relay), and sent by the relay or forwarded
const BCAST_RX_MSGS = Threads.Atomic{Int}(0)
const BCAST_RX_BYTES = Threads.Atomic{Int}(0)
const BCAST_TX_MSGS = Threads.Atomic{Int}(0)
const BCAST_TX_BYTES = Threads.Atomic{Int}(0)
Dagger.traffic_stats(::MPIAcceleration) = (rx_msgs=BCAST_RX_MSGS[], rx_bytes=BCAST_RX_BYTES[], tx_msgs=BCAST_TX_MSGS[], tx_bytes=BCAST_TX_BYTES[])
function Dagger.reset_traffic_stats!(::MPIAcceleration)
    for c in (BCAST_RX_MSGS, BCAST_RX_BYTES, BCAST_TX_MSGS, BCAST_TX_BYTES)
        Threads.atomic_xchg!(c, 0)
    end
    return nothing
end

# Always-running per-rank progress engine: receive a broadcast on `bcast_comm`,
# forward the raw bytes to this rank's tree children, then deliver the payload.
# Forwarding is NOT gated by datadeps task dispatch — that is what breaks the
# forwarder wait-cycle.
function bcast_relay_loop(state::BcastState, spin_iters::Int=BCAST_RELAY_SPIN_ITERS)
    comm = state.bcast_comm
    rank = MPI.Comm_rank(comm)
    sz = MPI.Comm_size(comm)
    idle = 0
    # Back off on every rank, including one-thread ranks. Sticky relays must
    # park their Julia task; nonsticky relays can yield through the multiqueue
    # after a shorter OS sleep (see mpi_poll_backoff).
    while state.running[]
        try
            MPI.Finalized() && break
            got, msg, stat = MPI.Improbe(MPI.ANY_SOURCE, MPI.ANY_TAG, comm, MPI.Status)
            if !got
                idle += 1
                if idle <= spin_iters
                    yield()
                else
                    mpi_poll_backoff(BCAST_RELAY_IDLE_SLEEP)
                end
                # Nothing is arriving, which is exactly when a stalled consumer
                # needs its deadlock timer re-checked -- and the relay is the
                # one thing guaranteed to still be running to do it.
                if idle % BCAST_RELAY_HEARTBEAT_ITERS == 0
                    bcast_heartbeat!(state)
                end
                continue
            end
            idle = 0
            src = MPI.Get_source(stat)
            tag = UInt32(MPI.Get_tag(stat))
            count = MPI.Get_count(stat, UInt8)
            Threads.atomic_add!(BCAST_RX_MSGS, 1); Threads.atomic_add!(BCAST_RX_BYTES, count)
            buf = Array{UInt8}(undef, count)
            req = MPI.Imrecv!(MPI.Buffer(buf), msg)
            __wait_for_request(req, comm, rank, src, tag, "bcast_relay", "recv")
            root, value = Serialization.deserialize(IOBuffer(buf))
            if value isa OwnerMoveReady
                owner_elision_ready!(tag)
                continue
            end
            for child in bcast_tree_children(rank, Int(root), sz)
                Threads.atomic_add!(BCAST_TX_MSGS, 1); Threads.atomic_add!(BCAST_TX_BYTES, length(buf))
                sreq = MPI.Isend(buf, comm; dest=child, tag=tag)
                __wait_for_request(sreq, comm, rank, child, tag, "bcast_relay", "send")
            end
            bcast_deliver!(state, Int(root), tag, value)
        catch err
            # Comm torn down (disable/finalize) races the loop: stop quietly.
            # A genuine mid-session fault surfaces via errormonitor.
            (state.running[] && !MPI.Finalized()) || break
            rethrow(err)
        end
    end
    return
end

# `MPI.Comm_dup` that waits cooperatively: a blocking collective parks the OS thread, and with it any relay or task
# on that thread that other ranks may be waiting for (see `__wait_for_request`)
function mpi_comm_idup(comm::MPI.Comm)
    newcomm = MPI.Comm()
    req = MPI.Request()
    MPI.API.MPI_Comm_idup(comm, newcomm, req)
    __wait_for_request(req, comm, MPI.Comm_rank(comm), -1, 0, "comm_idup", "dup")
    finalizer(MPI.free, newcomm)
    return newcomm
end

function start_bcast_relay!(accel_comm::MPI.Comm; cooperative::Bool=false)
    bcast_comm = cooperative ? mpi_comm_idup(accel_comm) : MPI.Comm_dup(accel_comm)
    state = BcastState(bcast_comm, Dict{Tuple{Int,UInt32},BcastSlot}(),
                       Threads.Condition(), Threads.Atomic{Bool}(true), nothing)
    lock(BCAST_STATES) do states
        states[accel_comm] = state
    end
    # The relay is a polling loop that keeps a thread busy. From 4 default threads on it is migratable: a
    # `Task` made on a thread-bound task (the driver, once Distributed has used `@async`) starts on its
    # creator's thread even with `sticky = false`, and a driver parked in a blocking MPI call (an
    # `MPI.Allgather` or `Barrier` in user code) would then stop it from forwarding the broadcasts the other
    # ranks wait for: a cross-rank cycle that hung the full MPI suite across two nodes. Below 4 threads a
    # migratable relay competes with the tasks for the only free thread and hung the delegation test at
    # 4 ranks x 2 threads, so there it keeps the creator's thread.
    migratable = Threads.nthreads(:default) >= 4
    # A migratable relay that spins on `yield()` wakes another thread with every call (the task goes back to
    # the shared queue), which keeps most of a rank's threads out of sleep; it sleeps between probes at once.
    # One that stays on the driver's thread shares that thread and must yield to the tasks there.
    spin_iters = migratable ? 0 : BCAST_RELAY_SPIN_ITERS
    t = Task(() -> bcast_relay_loop(state, spin_iters))
    Dagger.clear_task_scope!(t)
    if migratable
        Dagger.set_task_migratable!(t)
    else
        t.sticky = false
    end
    schedule(t)
    Dagger.Sch.errormonitor_tracked("mpi_bcast_relay", t)
    state.relay = t
    # `start_bcast_relay!` runs strictly after `MPI.Init`, so this hook is
    # registered after MPI.jl's Finalize hook and (atexit is LIFO) runs before
    # it — the relay is stopped and joined before MPI shuts down, otherwise a
    # relay mid-`Improbe` on another thread races Finalize and MPICH aborts.
    atexit(() -> stop_bcast_relay!(accel_comm))
    return state
end

function stop_bcast_relay!(accel_comm::MPI.Comm)
    state = lock(BCAST_STATES) do states
        s = get(states, accel_comm, nothing)
        s === nothing || delete!(states, accel_comm)
        s
    end
    state === nothing && return nothing
    state.running[] = false
    # Join so no in-flight probe/recv can outlive the comm; a relay that died
    # to a teardown race already reported via errormonitor, so swallow it here.
    relay = state.relay
    if relay !== nothing && relay !== current_task()
        try
            wait(relay)
        catch
        end
    end
    # The relay is the heartbeat that lets a blocked consumer re-check its
    # deadlock timer, so once it is gone nothing would ever wake a consumer
    # still waiting on a payload that is now never coming. Fail them instead of
    # letting teardown hang.
    @lock state.cond begin
        for slot in values(state.slots)
            cond = slot.cond
            if cond !== nothing
                notify(cond,
                       ConcurrencyViolationError("MPI broadcast relay stopped while a consumer was waiting");
                       error=true)
            end
        end
    end
    return nothing
end

# Dispatch-decoupled broadcast used by `execute!` for per-task metadata. The
# root fires `(root, value)` to its tree children on `bcast_comm` and returns;
# every other rank waits for the relay to deliver its copy.
function bcast_meta_yield(comm::MPI.Comm, root::Integer, tag, value=nothing)
    sz = MPI.Comm_size(comm)
    sz == 1 && return value
    rank = MPI.Comm_rank(comm)
    state = bcast_state_for(comm)
    utag = UInt32(tag)
    if rank == root
        buf = bcast_serialize((Int(root), value))
        bcomm = state.bcast_comm
        for child in bcast_tree_children(rank, Int(root), sz)
            Threads.atomic_add!(BCAST_TX_MSGS, 1); Threads.atomic_add!(BCAST_TX_BYTES, length(buf))
            req = MPI.Isend(buf, bcomm; dest=child, tag=utag)
            __wait_for_request(req, bcomm, rank, child, utag, "bcast_meta", "send")
        end
        return value
    else
        return bcast_slot_wait(state, Int(root), utag)
    end
end

# --- Failure-only task status ---------------------------------------------------
#
# `execute!` of a task that may throw makes the owner broadcast `:ok`/`:error` and
# every other rank wait for it, so every rank is coupled to every task. For the
# tasks `elide_task!` handles (see "Owner elision") the status is instead sent
# *only on failure*: ranks never wait for success, and a rank that later needs the
# task's data -- an argument move or a fetch -- stops waiting when the failure
# arrives. A typed failure notification updates a state shared by the local
# task and its result refs. The relay owns only weak state references, so
# exceptions outlive repeated fetches without accumulating in global slots.
# Waits install the ref they are on behalf of
# in `POISON_REF`, and every polling wait already goes through
# `mpi_deadlock_detect`, which checks it.

const POISON_REF = ScopedValue{Union{MPIRef,Nothing}}(nothing)
const POISON_TASK = ScopedValue{Union{OwnerElisionState,Nothing}}(nothing)

function mpi_check_poison()
    ref = POISON_REF[]::MPIRef
    state = ref.owner_elision
    state === nothing && return
    err = @atomic state.error
    err === nothing || throw(err)
    return
end

# Run `f` (a wait on data of `ref`'s task) so that it ends in that task's error
mpi_poisonable(f, ref::MPIRef) =
    ref.owner_elision === nothing ? f() : with(f, POISON_REF => ref)

WeakChunk(c::Chunk{T,H}) where {T,H<:MPIRef} = WeakChunk(c.handle.rank, c.handle.id.id, WeakRef(c), T)

# The generic id a fetch takes (and so the tag of its broadcast) comes from the counter of the communicator the
# chunk lives in, wherever the fetch is called from: a fetch of a result of a group graph outside its `with_group`
# block must not take an id from the world's counter (the ranks outside the group do not take one), and a fetch
# of a world chunk inside a group block must not take one from the group's.
function mpi_fetch_tag(comm::MPI.Comm)
    a = Dagger.current_acceleration()
    a isa MPIAcceleration && a.comm == comm && return to_tag()
    accel = comm == MPI.COMM_WORLD ? MPIAcceleration(comm) : mpi_registered_group_acceleration(comm)
    return Dagger.with_acceleration(to_tag, accel)
end

function MemPool.poolget(ref::MPIRef; uniform::Bool=uniform_execution())
    @assert uniform || ref.rank == MPI.Comm_rank(ref.comm) "MPIRef rank mismatch: $(ref.rank) != $(MPI.Comm_rank(ref.comm))"
    # A chunk of a group that was freed is an error, whatever the size of the group
    uniform && ref.comm != MPI.COMM_WORLD && mpi_registered_group_acceleration(ref.comm)
    # A communicator of size one has nobody to broadcast to, and the tag a broadcast takes
    # would be a generic id that only this rank consumes
    uniform && MPI.Comm_size(ref.comm) == 1 && return poolget(ref.innerRef)
    if uniform
        tag = mpi_fetch_tag(ref.comm)
        if ref.rank == MPI.Comm_rank(ref.comm)
            return bcast_yield(ref.comm, ref.rank, tag, poolget(ref.innerRef))
        else
            return mpi_poisonable(ref) do
                bcast_yield(ref.comm, ref.rank, tag)
            end
        end
    else
        return poolget(ref.innerRef)
    end
end
fetch_handle(ref::MPIRef; uniform::Bool=uniform_execution()) = poolget(ref; uniform)

# A rank can always read what it owns without talking to anyone; for what it does not own
# there is nothing to read, and saying so is the point -- see `Dagger.fetch_local`.
Dagger.fetch_local(ref::MPIRef) =
    ref.rank == MPI.Comm_rank(ref.comm) ? poolget(ref; uniform=false) : nothing

function Dagger._collect_uniform(accel::MPIAcceleration, a::Dagger.DArray{T,N}) where {T,N}
    eligible = a.concat === cat && isbitstype(T) &&
               all(c -> c isa Chunk && c.handle isa MPIRef &&
                        c.handle.comm == accel.comm &&
                        Dagger._collect_is_dense_tile(c, Val(N)), a.chunks)
    Dagger.@check_uniform eligible
    Dagger.@check_uniform T
    Dagger.@check_uniform size(a)
    Dagger.@check_uniform size(a.chunks)
    eligible || return Dagger._collect_uniform_tree(a)

    # A prior async region can have finished its kernels while its newest
    # contents still live in a dirty replica. Preserve the task-graph gather's
    # read dependency by publishing those writes before reading owner storage.
    Dagger.synchronize(a)

    # collect returns the complete host array on EVERY rank. Broadcast each
    # owner-readback tile once and assemble it directly, without task-graph
    # concatenation intermediates or host->device round trips between levels.
    result = Array{T,N}(undef, size(a))
    for i in eachindex(a.chunks, a.subdomains)
        chunk = a.chunks[i]
        ranges = Dagger.indexes(Dagger.project(Dagger.domain(a), a.subdomains[i]))
        Dagger.@check_uniform chunk.handle
        Dagger.@check_uniform chunktype(chunk)
        Dagger.@check_uniform ranges
        tile = mpi_collect_host_tile(accel, chunk)
        copyto!(view(result, ranges...), tile)
    end
    return result
end

function mpi_collect_host_tile(accel::MPIAcceleration, chunk::Chunk)
    owner = chunk.handle.rank
    tile = nothing
    failure = nothing
    if MPI.Comm_rank(accel.comm) == owner
        try
            value = fetch(chunk; uniform=false)
            # The wrapper does not own a GPU stream; synchronize/bind the
            # actual inner processor before owner-side device readback.
            proc = mpi_inner_proc(chunk.processor)
            Dagger.gpu_synchronize(proc)
            tile = Dagger.with_context(() -> Dagger._collect_host_tile_value(value), proc)
        catch err
            failure = mpi_wire_exception(err)
        end
    end
    # Publish readback failures before any peer waits for the tile's payload.
    failure = bcast_yield(accel.comm, owner, to_tag(), failure)
    failure === nothing || throw(failure)
    return bcast_yield(accel.comm, owner, to_tag(), tile)
end

function move!(dep_mod, to_space::MPIMemorySpace, from_space::MPIMemorySpace, to::Chunk, from::Chunk)
    @assert to.handle isa MPIRef && from.handle isa MPIRef "MPIRef expected"
    @assert to.handle.comm == from.handle.comm "MPIRef comm mismatch"
    @assert to.handle.rank == to_space.rank && from.handle.rank == from_space.rank "MPIRef rank mismatch"
    local_rank = MPI.Comm_rank(from.handle.comm)
    if to_space.rank == from_space.rank == local_rank
        move!(dep_mod, to_space.innerSpace, from_space.innerSpace, to, from)
    else
        # Prefer the copy task's own (uniform, unique) tag; fall back to the
        # source handle's tag outside of task context
        tag = Dagger.in_task() ? to_tag() : to_tag(from.handle)
        @dagdebug nothing :mpi "[$local_rank][$tag] Moving from  $(from_space.rank)  to  $(to_space.rank)\n"
        # A whole-object wrapper transports its aliasing root as a full value.
        if dep_mod === identity || dep_mod === Dagger.aliasing_root
            # Below the crossover, handle+ack overhead makes host staging
            # competitive; each side checks its own (equal-sized) buffer
            local_nbytes = local_rank == from_space.rank ? from.handle.size :
                           local_rank == to_space.rank   ? to.handle.size : 0
            if ipc_type_eligible(chunktype(from)) &&
               ipc_eligible(from_space.innerSpace, to_space.innerSpace) &&
               local_nbytes >= IPC_MIN_BYTES[] &&
               same_node(current_acceleration(), from_space.rank, to_space.rank)
                # Same-node device-to-device: ship only an IPC handle
                if local_rank == from_space.rank
                    mpi_ipc_send(poolget(from.handle; uniform=false), to_space.comm, to_space.rank, tag)
                elseif local_rank == to_space.rank
                    mpi_ipc_recv!(poolget(to.handle; uniform=false), from_space.comm, from_space.rank, tag)
                end
            # Full copy: receive directly into the destination buffer when possible
            elseif local_rank == from_space.rank
                from_val = dep_mod(poolget(from.handle; uniform=false))
                send_yield!(from_val, to_space.comm, to_space.rank, tag)
            elseif local_rank == to_space.rank
                to_val = dep_mod(poolget(to.handle; uniform=false))
                val, inplace = recv_yield!(to_val, from_space.comm, from_space.rank, tag)
                if !inplace
                    # Dense payloads may arrive host-staged; materialize in
                    # dest storage so inner move! sees matching spaces
                    val = mpi_localize(to_space.innerSpace, val)
                    move!(identity, to_space.innerSpace, from_space.innerSpace, to_val, val)
                end
            end
        elseif dep_mod isa Symbol
            # A field may contain a GC reference (Any, String, Union, ...).
            # Serialize its value rather than packing process-local pointers.
            if local_rank == from_space.rank
                value = getfield(poolget(from.handle; uniform=false), dep_mod)
                send_yield(value, to_space.comm, to_space.rank, tag)
            elseif local_rank == to_space.rank
                value = recv_yield(from_space.comm, from_space.rank, tag)
                to_val = poolget(to.handle; uniform=false)
                Dagger.move_field_value!(to_space.innerSpace, from_space.innerSpace, to_val, dep_mod, value)
            end
        else
            # Partial copy (e.g. UpperTriangular): the destination must only
            # update the dep_mod-selected region. Both sides compute the
            # modifier's memory spans from their own replicas (counts and
            # lengths are rank-uniform; addresses are local) and only the
            # selected region travels, packed through the staging pool.
            # Device arrays gather/scatter via multi_span_* (one KA launch).
            pack = true
            if local_rank == from_space.rank
                from_val = poolget(from.handle; uniform=false)
                if pack
                    ainfo = _with_default_acceleration() do
                        aliasing(from_val, dep_mod)
                    end
                    # Both sides compute this from identically-typed replicas,
                    # so the protocol choice stays rank-uniform
                    pack = !(ainfo isa NoAliasing || ainfo isa UnknownAliasing)
                end
                if pack
                    spans = memory_spans(ainfo)
                    len = sum(span_len, spans; init=UInt64(0))
                    kind = gpu_memory_kind(from_space.innerSpace)
                    stage_buf = stage_acquire!(kind, len)
                    copies = unsafe_wrap(Array, pointer(stage_buf), Int(len))
                    with_context!(from_space.innerSpace)
                    mpi_device_sync(from_space.innerSpace)
                    GC.@preserve stage_buf begin
                        multi_span_gather!(copies, from_val, spans)
                        send_yield!(copies, to_space.comm, to_space.rank, tag)
                    end
                    stage_release!(kind, stage_buf)
                else
                    send_yield(from_val, to_space.comm, to_space.rank, tag)
                end
            elseif local_rank == to_space.rank
                to_val = poolget(to.handle; uniform=false)
                if pack
                    ainfo = _with_default_acceleration() do
                        aliasing(to_val, dep_mod)
                    end
                    pack = !(ainfo isa NoAliasing || ainfo isa UnknownAliasing)
                end
                if pack
                    spans = memory_spans(ainfo)
                    len = sum(span_len, spans; init=UInt64(0))
                    kind = gpu_memory_kind(to_space.innerSpace)
                    stage_buf = stage_acquire!(kind, len)
                    copies = unsafe_wrap(Array, pointer(stage_buf), Int(len))
                    GC.@preserve stage_buf begin
                        recv_yield!(copies, from_space.comm, from_space.rank, tag)
                        with_context!(to_space.innerSpace)
                        multi_span_scatter!(to_val, copies, spans)
                    end
                    mpi_device_sync(to_space.innerSpace)
                    stage_release!(kind, stage_buf)
                else
                    val = recv_yield(from_space.comm, from_space.rank, tag)
                    # Dense payloads arrive host-staged; materialize in this
                    # space's storage so dep_mod views copy device-to-device
                    val = mpi_localize(to_space.innerSpace, val)
                    move!(dep_mod, to_space.innerSpace, from_space.innerSpace, to_val, val)
                end
            end
        end
    end
    @dagdebug nothing :mpi "[$local_rank] Finished moving from  $(from_space.rank)  to  $(to_space.rank) successfuly\n"
end
function move!(dep_mod::Dagger.RemainderAliasing{<:MPIMemorySpace}, to_space::MPIMemorySpace, from_space::MPIMemorySpace, to::Chunk, from::Chunk)
    @assert to.handle isa MPIRef && from.handle isa MPIRef "MPIRef expected"
    @assert to.handle.comm == from.handle.comm "MPIRef comm mismatch"
    @assert to.handle.rank == to_space.rank && from.handle.rank == from_space.rank "MPIRef rank mismatch"
    local_rank = MPI.Comm_rank(from.handle.comm)
    if to_space.rank == from_space.rank == local_rank
        move!(dep_mod, to_space.innerSpace, from_space.innerSpace, to, from)
    else
        tag = Dagger.in_task() ? to_tag() : to_tag(from.handle)
        @dagdebug nothing :mpi "[$local_rank][$tag] Moving from  $(from_space.rank)  to  $(to_space.rank)\n"
        if Dagger.remainder_needs_fields(chunktype(from))
            # This protocol choice depends only on the rank-uniform chunktype.
            # Field values travel through Julia serialization; dense/device
            # arrays retain the staging-buffer protocol below.
            if local_rank == from_space.rank
                from_raw = poolget(from.handle; uniform=false)
                copies = Dagger.gather_field_remainder(from_raw, Iterators.map(first, dep_mod.spans))
                send_yield(copies, to_space.comm, to_space.rank, tag)
            elseif local_rank == to_space.rank
                copies = recv_yield(from_space.comm, from_space.rank, tag)
                to_raw = poolget(to.handle; uniform=false)
                Dagger.scatter_field_remainder!(to_raw, copies, Iterators.map(last, dep_mod.spans))
                Base.Threads.atomic_fence()
            end
            return
        end
        if local_rank == from_space.rank
            # Gather the source spans into a host buffer (device arrays pack
            # via multi_span_gather! / one KA launch, then a single DtoH)
            len = sum(span_tuple->span_len(span_tuple[1]), dep_mod.spans)
            kind = gpu_memory_kind(from_space.innerSpace)
            stage_buf = stage_acquire!(kind, len)
            copies = unsafe_wrap(Array, pointer(stage_buf), Int(len))
            from_raw = poolget(from.handle; uniform=false)
            with_context!(from_space.innerSpace)
            # Producers may have enqueued work on other tasks' streams
            mpi_device_sync(from_space.innerSpace)
            GC.@preserve stage_buf begin
                multi_span_gather!(copies, from_raw, first.(dep_mod.spans))
                send_yield!(copies, to_space.comm, to_space.rank, tag)
            end
            stage_release!(kind, stage_buf)
        elseif local_rank == to_space.rank
            # Receive the spans
            len = sum(span_tuple->span_len(span_tuple[1]), dep_mod.spans)
            kind = gpu_memory_kind(to_space.innerSpace)
            stage_buf = stage_acquire!(kind, len)
            copies = unsafe_wrap(Array, pointer(stage_buf), Int(len))
            GC.@preserve stage_buf begin
                recv_yield!(copies, from_space.comm, from_space.rank, tag)

                # Scatter the received bytes into the destination spans
                to_raw = poolget(to.handle; uniform=false)
                with_context!(to_space.innerSpace)
                multi_span_scatter!(to_raw, copies, last.(dep_mod.spans))
            end
            # Consumers run on other tasks/streams
            mpi_device_sync(to_space.innerSpace)
            stage_release!(kind, stage_buf)

            # Publish the scattered data with a fence across supported Julia versions.
            Base.Threads.atomic_fence()
        end
    end

    return
end

# Functions route through the inner processor, so GPU backends can swap
# kernels for device equivalents (e.g. LAPACK.potrf! -> CUSOLVER.potrf!)
# Kernel is a zero-field callable, not a subtype of Function. It must remain
# available on spectators too: Datadeps inspects the moved callable on all ranks.
move(::MPIOSProc, dst::MPIProcessor, x::Union{Function,Type,Dagger.Kernel}) = move(OSProc(), dst.innerProc, x)
move(::MPIOSProc, ::MPIProcessor, x::Chunk{<:Union{Function,Type,Dagger.Kernel}}) = poolget(x.handle)

# Out-of-place MPI move for OSProc-labeled Chunks: delegate to the
# MPIProcessor Chunk path so egress runs on the owner and ingress on dest.
function move(src::MPIOSProc, dst::MPIProcessor, x::Chunk)
    @assert src.comm == dst.comm "Multi comm move not supported"
    from = x.processor
    if !(from isa MPIProcessor) || from.rank != x.handle.rank || from.comm != src.comm
        from = MPIProcessor(OSProc(), src.comm, x.handle.rank)
    end
    return move(from, dst, x)
end

function is_local(accel::MPIAcceleration, target)
    return target.rank == MPI.Comm_rank(accel.comm)
end

### SPMD-symmetric datadeps endpoints
#
# Under MPI, datadeps planning (`distribute_tasks!`) runs identically on every
# rank (SPMD). All ranks therefore enter `generate_slot!` /
# `remotecall_endpoint_toplevel` collectively and walk the exact same
# structure-driven path: the aliased-object cache is a per-rank replicated
# store updated symmetrically at the same logical points (no RPC, no
# side-channel registries), aliasing metadata is broadcast from the owner at
# these aligned points, and bulk data is routed owner->destination via P2P
# inside the endpoint.

# A value participating in an SPMD endpoint: the owner rank holds the actual
# value, all other ranks hold only the type and the origin (owner) space.
struct MPIWireValue{T}
    value::Union{Some{T},Nothing}
    space::MPIMemorySpace
    # Aliasing-memo identity of the `Chunk` this value stands in for, or 0 for a
    # sub-value produced by wrapper recursion (which has no chunk of its own).
    # Asking for a wire value's aliasing info means broadcasting from the owner --
    # a global synchronization point during planning -- so when the answer is
    # already memoized for the originating chunk, reuse it (`Dagger.memoized_ainfo`).
    origin_key::UInt
end
MPIWireValue{T}(value::Union{Some{T},Nothing}, space::MPIMemorySpace) where T =
    MPIWireValue{T}(value, space, UInt(0))
wire_type(::MPIWireValue{T}) where T = T
has_value(w::MPIWireValue) = w.value !== nothing
wire_value(w::MPIWireValue) = something(w.value)

memory_space(w::MPIWireValue) = w.space
default_memory_space(accel::MPIAcceleration, w::MPIWireValue) = w.space

function check_uniform(w::MPIWireValue{T}, original=w) where T
    # Compare logical metadata only: the value itself is rank-local. The origin
    # key gates a collective (see `MPIWireValue`), so a rank disagreeing on it
    # would hang in `aliasing` rather than fail loudly.
    return check_uniform(T, original) &&
           check_uniform(w.space, original) &&
           check_uniform(w.origin_key, original)
end

function tochunk(w::MPIWireValue{T}, proc::P, scope::S=Dagger.AnyScope(); kwargs...) where {T,P<:Processor,S}
    if has_value(w)
        return tochunk(wire_value(w), proc, w.space, scope; kwargs...)
    else
        return tochunk(nothing, proc, w.space, scope; type=T, kwargs...)
    end
end

# Remap rank-local memory space stamps (CPURAMMemorySpace(myid()), where
# myid() == 1 on every rank) in aliasing info to the owning rank, so that
# spans from different ranks never falsely alias (SPMD heaps have very
# similar address layouts). `mpi_remap_space` defaults live in core Dagger.
mpi_remap_ptr(ptr::Dagger.RemotePtr{T}, owner::Int) where T =
    RemotePtr{T}(ptr.addr, mpi_remap_space(ptr.space, owner))
mpi_remap_span(span::MemorySpan, owner::Int) =
    MemorySpan(mpi_remap_ptr(span.ptr, owner), span.len)

mpi_remap_ainfo(a::Dagger.NoAliasing, owner::Int) = a
mpi_remap_ainfo(a::Dagger.UnknownAliasing, owner::Int) = a
mpi_remap_ainfo(a::Dagger.ContiguousAliasing, owner::Int) =
    Dagger.ContiguousAliasing(mpi_remap_span(a.span, owner))
mpi_remap_ainfo(a::Dagger.ObjectAliasing, owner::Int) =
    Dagger.ObjectAliasing(mpi_remap_ptr(a.ptr, owner), a.sz)
mpi_remap_ainfo(a::Dagger.FieldAliasing, owner::Int) =
    Dagger.FieldAliasing(mpi_remap_ainfo(a.storage, owner))
function mpi_remap_ainfo(a::Dagger.StridedAliasing{T,N,S}, owner::Int) where {T,N,S}
    base_ptr = mpi_remap_ptr(a.base_ptr, owner)
    return Dagger.StridedAliasing{T,N,typeof(base_ptr.space)}(base_ptr,
                                                       mpi_remap_ptr(a.ptr, owner),
                                                       a.base_inds, a.lengths, a.strides)
end
function mpi_remap_ainfo(a::Dagger.TriangularAliasing{T,S}, owner::Int) where {T,S}
    ptr = mpi_remap_ptr(a.ptr, owner)
    return Dagger.TriangularAliasing{T,typeof(ptr.space)}(ptr, a.stride, a.isupper, a.diagonal)
end
function mpi_remap_ainfo(a::Dagger.DiagonalAliasing{T,S}, owner::Int) where {T,S}
    ptr = mpi_remap_ptr(a.ptr, owner)
    return Dagger.DiagonalAliasing{T,typeof(ptr.space)}(ptr, a.stride)
end
mpi_remap_ainfo(a::Dagger.CombinedAliasing, owner::Int) =
    Dagger.CombinedAliasing(Dagger.AbstractAliasing[mpi_remap_ainfo(sub, owner) for sub in a.sub_ainfos])
mpi_remap_ainfo(a::Dagger.AliasingWrapper, owner::Int) =
    Dagger.AliasingWrapper(mpi_remap_ainfo(a.inner, owner))
mpi_remap_ainfo(a::Dagger.AbstractAliasing, owner::Int) = a

# A wire value stands in for the chunk it was unwrapped from, so its aliasing
# info is the chunk's: reuse the memo entry rather than repeating the collective.
function Dagger.aliasing(accel::MPIAcceleration, w::MPIWireValue, dep_mod)
    w.origin_key == 0 && return _aliasing_bcast(accel, w, dep_mod)
    return Dagger.memoized_ainfo(() -> _aliasing_bcast(accel, w, dep_mod),
                                 Dagger.ainfo_memo_key(w.origin_key, dep_mod))
end

mpi_ainfo_owner(w::MPIWireValue) = w.space.rank
mpi_raw_aliasing(w::MPIWireValue, dep_mod) = Dagger.aliasing(wire_value(w), dep_mod)

# All ranks enter collectively; the owner unwraps its local value, all other
# ranks construct a wire proxy carrying only type and origin space. The
# `move_rewrap` recursion below then walks the same path on every rank.
function remotecall_endpoint_toplevel(f, accel::MPIAcceleration, cache::AliasedObjectCache, from_proc, to_proc, from_space, to_space, data::Chunk)
    local_rank = MPI.Comm_rank(accel.comm)
    T = chunktype(data)
    # The chunk's identity alone: `aliasing` combines it with the `dep_mod` to
    # form the same memo key `ainfo_memo_key` would.
    origin_key = Dagger._identity_hash(data)
    w = if local_rank == from_space.rank
        MPIWireValue{T}(Some{T}(unwrap(data)), from_space, origin_key)
    else
        MPIWireValue{T}(nothing, from_space, origin_key)
    end
    return f(accel, cache, from_proc, to_proc, from_space, to_space, w)::Chunk
end

# Materialize a host-staged received value in the native storage of `space`
# (e.g. upload a host Array into device memory for a GPU destination)
function mpi_localize(space::MemorySpace, value)
    space isa CPURAMMemorySpace && return value
    value isa Array || return value
    return move(OSProc(), first(processors(space)), value)
end

# Inner processor of a possibly-MPI-wrapped processor
mpi_inner_proc(proc::MPIProcessor) = proc.innerProc
mpi_inner_proc(proc::Processor) = proc

# Ensure a processor carries MPI rank metadata for dual-sided OOP move
function as_mpi_proc(proc::MPIProcessor, space::MPIMemorySpace)
    if proc.rank == space.rank && proc.comm == space.comm
        return proc
    end
    return MPIProcessor(proc.innerProc, space.comm, space.rank)
end
as_mpi_proc(proc::Processor, space::MPIMemorySpace) =
    MPIProcessor(proc, space.comm, space.rank)

# Source-half OOP conversion: adapt off the owner's device toward a
# transportable form. Dense device buffers that send_yield can ship
# GPU-direct (or stage itself) are left as-is after a device sync.
function mpi_move_egress(src::MPIProcessor, x)
    if x isa DenseArray && isbitstype(eltype(x)) && !(x isa Array)
        mpi_device_sync(x)
        return x
    end
    return move(src.innerProc, OSProc(), x)
end

# Dest-half OOP conversion: adapt a received (often host-staged) value
# into the destination inner processor's native storage (e.g. HtoD).
mpi_move_ingress(dst::MPIProcessor, x) = move(OSProc(), dst.innerProc, x)

# Rank-aware out-of-place move: egress on the source rank, ingress on the
# destination rank. Distributed can stay dest-pull; MPI needs both sides.
function move(src::MPIProcessor, dst::MPIProcessor, x)
    @assert src.comm == dst.comm "Multi comm move not supported"
    local_rank = MPI.Comm_rank(src.comm)
    if src.rank == dst.rank
        if local_rank == src.rank
            return move(src.innerProc, dst.innerProc, x)
        end
        return nothing
    elseif local_rank == src.rank
        return mpi_move_egress(src, x)
    elseif local_rank == dst.rank
        return mpi_move_ingress(dst, x)
    end
    return nothing
end

# Transfer the wire value from its owner to the destination rank, returning a
# uniform Chunk (real payload on the destination, placeholder elsewhere).
# Both ranks run move: owner does egress before send, dest does ingress after
# recv. Chunk type is computed uniformly on every rank via move_type.
#
# The result is a Datadeps slot copy, which Datadeps frees at region end. Like
# the generic leaf (`tochunk(libc_backed(move(...)))`), the payload is made
# Libc-backed so that free actually releases it; this has to happen here, on
# the rank holding the payload, because the Chunk returned to every rank is
# only a handle (`libc_backed` passes a Chunk through unchanged). Only the
# destination rank's local storage is affected, never the Chunk's type or the
# messages exchanged, so the ranks stay uniform. `libc_backed` leaves anything
# but a CPU isbits `Array` alone, so device payloads are unaffected.
function mpi_endpoint_transfer(accel::MPIAcceleration, from_proc, to_proc, from_space, to_space, w::MPIWireValue{T}) where T
    local_rank = MPI.Comm_rank(accel.comm)
    from_mpi = as_mpi_proc(from_proc, from_space)
    to_mpi = as_mpi_proc(to_proc, to_space)
    from_inner = mpi_inner_proc(from_mpi)
    to_inner = mpi_inner_proc(to_mpi)
    T_new = move_type(from_inner, to_inner, T)
    if from_space.rank == to_space.rank
        # No cross-rank movement; the owner (re)wraps its local value,
        # converting between inner spaces (e.g. CPU -> GPU) when they differ
        if local_rank == from_space.rank
            value = move(from_mpi, to_mpi, wire_value(w))
            # Within one space `move` is the identity: the "copy" is the value
            # itself, which must be neither duplicated nor ever freed.
            if from_space != to_space
                value = Dagger.libc_backed(value)
            end
            return tochunk(value, to_proc, to_space; type=T_new)
        else
            return tochunk(nothing, to_proc, to_space; type=T_new)
        end
    end
    tag = to_tag()
    if ipc_type_eligible(T) &&
       ipc_eligible(from_space.innerSpace, to_space.innerSpace) &&
       same_node(accel, from_space.rank, to_space.rank)
        # Same-node device-to-device slot creation: ship only an IPC handle
        if local_rank == from_space.rank
            mpi_ipc_send(wire_value(w), accel.comm, to_space.rank, tag)
            return tochunk(nothing, to_proc, to_space; type=T_new)
        elseif local_rank == to_space.rank
            value = mpi_ipc_recv_materialize(accel.comm, from_space.rank, tag)
            return tochunk(value, to_proc, to_space; type=T_new)
        else
            return tochunk(nothing, to_proc, to_space; type=T_new)
        end
    end
    if local_rank == from_space.rank
        # Owner: egress move, then send the (possibly host-staged) value
        value = move(from_mpi, to_mpi, wire_value(w))
        send_yield(value, accel.comm, to_space.rank, tag)
        return tochunk(nothing, to_proc, to_space; type=T_new)
    elseif local_rank == to_space.rank
        # Dest: receive a CPU slot's dense payload straight into Libc memory
        # (see `mpi_slot_alloc`); a device slot's host staging stays ordinary
        alloc = to_space.innerSpace isa CPURAMMemorySpace ? mpi_slot_alloc : inplace_mpi_alloc
        value = recv_yield(accel.comm, from_space.rank, tag, alloc)
        # Ingress move into this space's native storage
        value = move(from_mpi, to_mpi, value)
        # A no-op for a payload received into Libc memory; covers any other
        value = Dagger.libc_backed(value)
        return tochunk(value, to_proc, to_space; type=T_new)
    else
        return tochunk(nothing, to_proc, to_space; type=T_new)
    end
end

# Uninitialized slot allocation is a property of the rank-local storage, so
# defer to the inner space. Rank identity is already handled by `!=` on the
# spaces themselves (`MPIMemorySpace` compares innerSpace/comm/rank).
Dagger.can_alloc_uninit(space::MPIMemorySpace, ::Type{T}) where {T} =
    Dagger.can_alloc_uninit(space.innerSpace, T)
Dagger.alloc_uninit(space::MPIMemorySpace, ::Type{T}, header) where {T} =
    Dagger.alloc_uninit(space.innerSpace, T, header)

# Allocate the slot on the destination rank without shipping the payload. Only
# the `alloc_header` travels -- dimensions, for an array -- which is the entire
# saving: the buffer's contents are established later by Datadeps' copy-to
# phase. The header is whatever the value type declares, so a type whose shape
# is not its `size` participates without special-casing here.
#
# N.B. Point-to-point, deliberately *not* `bcast_yield`, even though the payload
# is header-sized. Only the destination rank needs the dimensions, so this keeps
# exactly the communication pattern of the `mpi_endpoint_transfer` it replaces:
# one message between the same two ranks. Broadcasting instead makes every rank
# a participant, and an intermediate rank cannot forward while it is blocked
# inside a task awaiting dispatch -- the cross-rank wait cycle described above
# `bcast_tree_children`, seen as a hang on Julia 1.10/1.11.
function mpi_endpoint_alloc(accel::MPIAcceleration, to_proc, to_space, ::Type{T_dest}, w::MPIWireValue) where T_dest
    local_rank = MPI.Comm_rank(accel.comm)
    from_rank = w.space.rank
    if from_rank == to_space.rank
        # Same rank (e.g. CPU -> GPU on one rank): nothing to communicate
        if local_rank == to_space.rank
            value = Dagger.alloc_uninit(to_space, T_dest, Dagger.alloc_header(wire_value(w)))
            return tochunk(value, to_proc, to_space; type=T_dest)
        end
        return tochunk(nothing, to_proc, to_space; type=T_dest)
    end
    # Every rank takes a tag so the sequence stays rank-uniform, exactly as
    # `mpi_endpoint_transfer` does before its own send/recv.
    tag = to_tag()
    if local_rank == from_rank
        send_yield(Dagger.alloc_header(wire_value(w)), accel.comm, to_space.rank, tag)
        return tochunk(nothing, to_proc, to_space; type=T_dest)
    elseif local_rank == to_space.rank
        # Typed from `T_dest` alone: the receiving rank holds no value to derive
        # it from, and a type-level answer is rank-uniform by construction.
        header = recv_yield(accel.comm, from_rank, tag)::Dagger.alloc_header_type(T_dest)
        return tochunk(Dagger.alloc_uninit(to_space, T_dest, header), to_proc, to_space; type=T_dest)
    else
        return tochunk(nothing, to_proc, to_space; type=T_dest)
    end
end

# Wire types carry only owner-local payloads. Check an ambiguous immutable leaf
# on that owner, then share the answer so every rank takes the same error path.
Dagger.slot_metadata_needs_check(::Type{<:MPIWireValue{T}}) where T =
    Dagger.slot_metadata_needs_check(T)
function Dagger.check_aliased_leaf_metadata!(accel::MPIAcceleration,
                                            cache::AliasedObjectCache,
                                            w::MPIWireValue{T}, ainfo::AbstractAliasing,
                                            x_space::MemorySpace) where T
    source_cache = AliasedObjectCache(accel, x_space, cache.chunk)
    original = Dagger.get_stored(source_cache, ainfo)
    tag = to_tag()
    matches = if has_value(w)
        value = wire_value(w)
        answer = !Dagger.slot_metadata_needs_check(typeof(value)) ||
                 Dagger.leaf_metadata_equal(value, unwrap(original))
        bcast_meta_yield(accel.comm, w.space.rank, tag, answer)
    else
        bcast_meta_yield(accel.comm, w.space.rank, tag)
    end
    matches || Dagger.reject_aliased_leaf_metadata(T)
    return
end

# Generic / wrapper MPIWireValue: leaf transfer, or header+children rebuild
function move_rewrap(accel::MPIAcceleration, cache::AliasedObjectCache, from_proc::Processor, to_proc::Processor, from_space::MemorySpace, to_space::MemorySpace, w::MPIWireValue{T}) where T
    child_types = move_rewrap_child_types(T)
    if child_types === nothing
        # Leaf: materialize the slot on the destination rank, sharing via the
        # aliased-object cache. A dense isbits payload crossing a rank boundary
        # need not be sent at all -- Datadeps' copy-to phase fills the slot, and
        # for a wrapper (e.g. a ChunkView) it sends only the wrapper's own spans
        # instead of the entire backing array. See `slot_may_be_uninit`.
        #
        # N.B. The predicate depends only on the two spaces and the destination
        # type, all rank-uniform, so every rank takes the same branch and the
        # collectives below stay matched.
        #
        # An argument whose aliasing describes no memory is passed by value: its
        # slot must be the transferred copy, never an uninitialized buffer (see
        # the generic `move_rewrap`). The aliasing is the same (collective) query
        # `aliased_object!` would make, just made first.
        ainfo = aliasing(cache.accel, w, identity)
        T_dest = move_type(mpi_inner_proc(as_mpi_proc(from_proc, from_space)),
                           mpi_inner_proc(as_mpi_proc(to_proc, to_space)), T)
        if Dagger.slot_may_be_uninit(from_space, to_space, T_dest) && Dagger.describes_memory(ainfo)::Bool
            return aliased_object!(cache, w; ainfo) do w
                return mpi_endpoint_alloc(accel, to_proc, to_space, T_dest, w)
            end
        end
        # The transfer makes its payload freeable on the destination rank.
        return aliased_object!(cache, w; ainfo) do w
            return mpi_endpoint_transfer(accel, from_proc, to_proc, from_space, to_space, w)
        end
    end

    local_rank = MPI.Comm_rank(accel.comm)
    child_wires = if has_value(w)
        children, _ = move_rewrap_parts(wire_value(w))
        ntuple(length(child_types)) do i
            CT = child_types[i]
            MPIWireValue{CT}(Some{CT}(children[i]), w.space)
        end
    else
        ntuple(length(child_types)) do i
            CT = child_types[i]
            MPIWireValue{CT}(nothing, w.space)
        end
    end

    child_chunks = map(cw -> move_rewrap(accel, cache, from_proc, to_proc, from_space, to_space, cw), child_wires)
    for cc in child_chunks
        check_uniform(cc.handle)
    end

    mode = move_rewrap_header_mode(T)
    header = if mode === :broadcast
        tag = to_tag()
        # `move_rewrap` is reached from `generate_slot!` inside the per-task
        # planning loop, and each task is handed to `eager_launch!` (and so
        # begins executing, concurrently, on this same rank) before the loop
        # moves on to plan the next task. That means this broadcast is NOT at
        # a "sequential, non-overlapping point" the way the doc comment above
        # `bcast_meta_yield` assumes -- it can race an already-dispatched
        # task's own `execute!`/`poolget` activity on this or another rank.
        # Use the dispatch-decoupled relay so a rank busy running a task's
        # `execute!` still forwards this header on message arrival.
        if local_rank == w.space.rank
            _, hdr = move_rewrap_parts(wire_value(w))
            bcast_meta_yield(accel.comm, w.space.rank, tag, hdr)
        else
            bcast_meta_yield(accel.comm, w.space.rank, tag)
        end
    elseif mode === :none
        nothing
    else
        error("MPIWireValue move_rewrap does not support header mode $mode for $T")
    end

    child_cts = map(chunktype, child_chunks)
    T_new = move_rewrap_result_type(T, child_cts, header)
    if local_rank == to_space.rank
        children_local = map(unwrap, child_chunks)
        v_new = move_rewrap_build(T, children_local, header)
        return tochunk(v_new, to_proc, to_space; type=T_new)
    else
        return tochunk(nothing, to_proc, to_space; type=T_new)
    end
end

# ChunkView: replicated SPMD metadata (inner chunk record + slices exist on
# every rank), so all ranks dispatch symmetrically without a wire proxy
function remotecall_endpoint_toplevel(f, accel::MPIAcceleration, cache::AliasedObjectCache, from_proc, to_proc, from_space, to_space, data::ChunkView)
    return f(accel, cache, from_proc, to_proc, from_space, to_space, data)::Chunk
end

# Share/transfer the backing chunk, then re-create the view on the destination
# (header is replicated SPMD metadata — no broadcast)
function move_rewrap(accel::MPIAcceleration, cache::AliasedObjectCache, from_proc::Processor, to_proc::Processor, from_space::MemorySpace, to_space::MemorySpace, slice::ChunkView)
    local_rank = MPI.Comm_rank(accel.comm)
    children, header = move_rewrap_parts(slice)
    p_chunk = move_rewrap(accel, cache, from_proc, to_proc, from_space, to_space, children[1])
    check_uniform(p_chunk.handle)
    T_view = move_rewrap_result_type(typeof(slice), (chunktype(p_chunk),), header)
    if local_rank == to_space.rank
        v_new = move_rewrap_build(typeof(slice), (unwrap(p_chunk),), header)
        return tochunk(v_new, to_proc, to_space; type=T_view)
    else
        return tochunk(nothing, to_proc, to_space; type=T_view)
    end
end

# A Chunk-wrapped ChunkView cannot cross ranks: the inner chunk record is only
# resolvable on the wrapping rank. `datadeps_arg_wrap` keeps ChunkViews raw
# under MPI, so reaching this indicates a manual `tochunk(::ChunkView)`.
function move_rewrap(accel::MPIAcceleration, cache::AliasedObjectCache, from_proc::Processor, to_proc::Processor, from_space::MemorySpace, to_space::MemorySpace, w::MPIWireValue{T}) where {T<:ChunkView}
    throw(ArgumentError("ChunkView must not be wrapped in a Chunk under MPI; pass the ChunkView directly"))
end

# Owner computes the view's aliasing info locally and broadcasts it
aliasing(accel::MPIAcceleration, x::ChunkView, dep_mod) =
    Dagger.memoized_chunk_aliasing(() -> _aliasing_bcast(accel, x, dep_mod), x, dep_mod)

mpi_ainfo_owner(x::ChunkView) = mpi_ainfo_owner(x.chunk)
function mpi_raw_aliasing(x::ChunkView, dep_mod)
    @assert dep_mod === identity "Dependency modifiers not yet supported for ChunkView: $dep_mod"
    v = view(unwrap(x.chunk), x.slices...)
    # Resolve whole-object containers (e.g. `DSparseArray`) where `v`
    # lives; see `aliasing_unwrapped`.
    return aliasing_unwrapped(v, dep_mod)
end

# The aliased-object cache is a per-rank replicated store; every rank updates
# its own copy at the same logical point during SPMD planning, so no
# cross-rank communication is required here.
function set_stored!(accel::MPIAcceleration, cache::AliasedObjectCache, value::Chunk, ainfo::AbstractAliasing, original::Bool=false)
    set_stored!(unwrap(cache.chunk)::AliasedObjectCacheStore, cache.space, value, ainfo, original)
    return
end
function set_key_stored!(accel::MPIAcceleration, cache::AliasedObjectCache, space::MemorySpace, ainfo::AbstractAliasing, value::Chunk)
    set_key_stored!(unwrap(cache.chunk)::AliasedObjectCacheStore, space, ainfo, value)
    return
end

# Chunk may be MPI-backed (MPIRef) but labeled with OSProc; treat source as the owning rank
function move(src::OSProc, dst::MPIProcessor, x::Chunk)
    if x.handle isa MPIRef
        return move(MPIOSProc(x.handle.comm, x.handle.rank), dst, x)
    end
    error("MPI move not supported")
end

move(src::Processor, dst::MPIProcessor, x::Chunk) = error("MPI move not supported")
move(to_proc::MPIProcessor, chunk::Chunk) =
    move(chunk.processor, to_proc, chunk)
move(to_proc::Processor, d::MPIRef) =
    move(MPIOSProc(d.rank), to_proc, d)
move(to_proc::MPIProcessor, x) =
    move(MPIOSProc(to_proc.comm), to_proc, x)

# Non-Chunk task arguments: dual-sided OOP move via MPIProcessor ranks
move(src::MPIOSProc, dst::MPIProcessor, x) =
    move(MPIProcessor(OSProc(), src.comm, src.rank), dst, x)

# Functions route through the inner processor, so GPU backends can swap
# kernels for device equivalents (e.g. BLAS.gemm! -> CUBLAS.gemm!)
move(src::MPIProcessor, dst::MPIProcessor, x::Union{Function,Type,Dagger.Kernel}) =
    move(OSProc(), dst.innerProc, x)
move(::MPIProcessor, ::MPIProcessor, x::Chunk{<:Union{Function,Type,Dagger.Kernel}}) = poolget(x.handle)

# A chunk of one communicator used by a task of another: only what this process owns can cross.
# A rank-local task may read a chunk of the world that this rank owns, in place; the other
# direction (a shared task reading a rank-local chunk) needs `per_rank` to make it a shared chunk.
function mpi_move_across_comms(src::MPIProcessor, dst::MPIProcessor, x::Chunk)
    h = x.handle
    # Only the world cannot take a chunk of a smaller communicator (it would need every rank to take part)
    dst.comm == MPI.COMM_WORLD &&
        error("A task of the world cannot read a chunk of a rank-local graph or a group; hand it over with `Dagger.per_rank`")
    # Every member of the destination communicator enters the argument move; only the destination rank
    # reads the chunk, and only if this process owns it (nothing crosses communicators over the network)
    dst.rank == MPI.Comm_rank(dst.comm) || return nothing
    if h isa MPIRef && h.rank == MPI.Comm_rank(h.comm)
        return move(src.innerProc, dst.innerProc, poolget(h.innerRef))
    end
    error("A task of a rank-local graph or group cannot read a chunk owned by rank $(h.rank) of another communicator: it is not in this process")
end

function move(src::MPIProcessor, dst::MPIProcessor, x::Chunk)
    src.comm == dst.comm || return mpi_move_across_comms(src, dst, x)
    if Dagger.Sch.SCHED_MOVE[]
        # SPMD argument move at task launch: every rank enters; owner runs
        # egress move before send, destination runs ingress after recv.
        # When the chunk is not resident on the destination rank, the owner
        # sends it P2P on the thunk's uniform tag (argument moves run
        # sequentially in argument order, so FIFO matching is safe).
        local_rank = MPI.Comm_rank(dst.comm)
        if x.handle.rank == dst.rank
            if local_rank == dst.rank
                value = poolget(x.handle; uniform=false)
                return move(src, dst, value)
            end
            return nothing
        else
            @assert DATADEPS_THUNK_ID[] != 0 "Cross-rank argument transfer requires the thunk's TID in scope (chunk owner $(x.handle.rank), destination rank $(dst.rank))"
            tag = UInt32(mpi_tag_of(DATADEPS_THUNK_ID[]))
            # Source processor for egress uses the chunk's owning rank
            from = src.rank == x.handle.rank ? src :
                   MPIProcessor(src.innerProc, src.comm, x.handle.rank)
            state = POISON_TASK[]
            if state !== nothing
                if local_rank == x.handle.rank
                    owner_elision_wait_ready!(state)
                elseif local_rank == dst.rank
                    owner_elision_request_argument!(dst.comm, x.handle.rank, state)
                end
            end
            if local_rank == x.handle.rank
                value = move(from, dst, poolget(x.handle; uniform=false))
                send_yield(value, dst.comm, dst.rank, tag)
                return nothing
            elseif local_rank == dst.rank
                value = mpi_poisonable(x.handle) do
                    recv_yield(dst.comm, x.handle.rank, tag)
                end
                return move(from, dst, value)
            end
            return nothing
        end
    else
        uniform = uniform_execution()
        # Either we're uniform (so everyone cooperates), or we're unwrapping locally
        if !uniform
            @assert src.rank == MPI.Comm_rank(src.comm) "Unwrapping not permitted"
            @assert src.rank == x.handle.rank == dst.rank
        end
        return poolget(x.handle; uniform)
    end
end

gpu_kernel_backend(proc::MPIProcessor) = gpu_kernel_backend(proc.innerProc)

# Without this, `task_processor()` inside a spawned allocation task returns the
# `MPIProcessor` wrapper (that's what the scheduler assigns), which has no
# matching backend-specific `allocate_array_func` method (those are all
# defined on the raw device proc, e.g. `CuArrayDeviceProc`). It then silently
# falls through to the generic identity fallback and allocates a plain CPU
# array instead of a device array, even though the chunk is (correctly, after
# the scope fix above) recorded as living on that GPU.
Dagger.allocate_array_func(proc::MPIProcessor, f) = Dagger.allocate_array_func(proc.innerProc, f)

# Same forwarding as above: `task_processor()` inside `multi_span_copy!`'s
# `gpu_kernel_lock` call sees the `MPIProcessor` wrapper, so a backend's
# override (keyed on its raw device proc type, e.g. `CLArrayDeviceProc`) would
# otherwise never fire under MPI.
Dagger.gpu_kernel_lock(f, proc::MPIProcessor) = Dagger.gpu_kernel_lock(f, proc.innerProc)

# And again for the sparse tile allocators, which each GPU × SparseArrays
# extension overrides on its raw device proc. Falling through to the host
# default here is worse than a slow path: the tile is built as a host CSC, but
# the chunk is still recorded on the device, so nothing ever moves it and the
# host operand reaches a device `mul!` — which fails on scalar indexing of the
# device vector. Only a re-tiling allocation (`repartition`, `spzeros`) takes
# this path, so it stayed hidden while every sparse tile came from `distribute`
# (whose `move` does dispatch on the unwrapped proc).
Dagger.allocate_sparse_zeros(proc::MPIProcessor, ::Type{T}, dims::Dims) where T =
    Dagger.allocate_sparse_zeros(proc.innerProc, T, dims)
Dagger.allocate_sparse_rand(proc::MPIProcessor, ::Type{T}, dims::Dims, sparsity::AbstractFloat) where T =
    Dagger.allocate_sparse_rand(proc.innerProc, T, dims, sparsity)

# Owner-local payload that preserves the Chunk's SPMD-uniform chunktype after
# Sch unwraps a Chunk to a device value (e.g. Matrix chunktype + CuArray value).
# Without this, promote_op/chunktype diverge across ranks (CuArray vs Matrix).
struct MPILocalArg{T}
    value
end
chunktype(::MPILocalArg{T}) where T = T
mpi_unwrap_arg(a::MPILocalArg) = a.value
mpi_unwrap_arg(a) = a

function bind_moved_argument(::MPIAcceleration, original, moved)
    if moved === nothing && (original isa Chunk || original isa WeakChunk)
        return original
    elseif (original isa Chunk || original isa WeakChunk) &&
           moved !== nothing && !(moved isa Chunk)
        return MPILocalArg{chunktype(original)}(moved)
    end
    return moved
end

# Exceptions may capture rank-local, non-serializable state; fall back to a
# string summary when they can't go over the wire
function mpi_wire_exception(err)
    try
        Serialization.serialize(IOBuffer(), err)
        return err
    catch
        return ErrorException(sprint(showerror, err))
    end
end

# Result chunk space follows the *value*, not the processor. A GPU-scoped
# task that returns a host `Array` (collect's cat tree) must not be stamped
# VRAM — that label would send the next hop through device IPC.
mpi_result_space(result, proc::MPIProcessor) =
    MPIMemorySpace(value_memory_space(result), proc.comm, proc.rank)

# The chunk types of a task's arguments as a plain tuple. `map(chunktype, args)` is compiled anew for every
# tuple type of `args`, i.e. for every new argument count and mix of types a rank meets (80-140 ms each, and
# a rank sees new ones whenever the data distribution changes: AGENTS.md lesson 149); the callee only needs the
# types as values (its lookups are `@nospecialize`), so build the tuple without specializing on `args`.
mpi_arg_types(@nospecialize(args::Tuple)) = ntuple(i -> chunktype(args[i]), length(args))

# Decide how much result metadata execute! must broadcast.
# - need_type_bcast: return type/space unknown → full (:ok,T,space)/(:error,ex)
# - !need_type_bcast && nothrow: concrete + proven non-throwing → zero MPI
# - !need_type_bcast && !nothrow: concrete but may throw → status-only (:ok / :error)
#
# Device processors (CUDA/ROCm/…) adapt values (e.g. Matrix→CuArray), so
# promote_op on chunktypes is not a safe SPMD stamp; keep full broadcast there.
#
# N.B. Both inference queries go through Dagger's memos: this runs per task on
# every rank, and an uncached compiler invocation per dispatch costs far more than
# the task bodies it is deciding about.
function mpi_execute_bcast_plan(f, @nospecialize(args), proc::MPIProcessor)
    arg_types = mpi_arg_types(args)
    # One key for both memo lookups: building it splats `arg_types` into a
    # `Type` and allocates, and this runs per task on every rank.
    key = Dagger.call_signature_key(f, arg_types)
    if !(proc.innerProc isa ThreadProc)
        inferred = Dagger.cached_return_type(key, f, arg_types)
        return (; need_type_bcast=true, nothrow=false, inferred)
    end
    inferred = Dagger.cached_return_type(key, f, arg_types)
    # `Nothing` is a concrete type and is deliberately NOT forced onto the
    # broadcast path: a `nothing` return (the common in-place / mutating task)
    # is fully known on every rank (all ranks stamp `Chunk{Nothing}` and
    # `memory_space(nothing, proc)`), so it can take the concrete fast path and
    # skip metadata traffic. `Union{}` (function always throws) and `Any`
    # (inference gave up) are not concrete and still need the full broadcast.
    need_type_bcast = !isconcretetype(inferred) || inferred === Union{} ||
                      inferred === Any
    if need_type_bcast
        return (; need_type_bcast=true, nothrow=false, inferred)
    end
    nothrow = Dagger.cached_nothrow(key, f, arg_types)
    return (; need_type_bcast=false, nothrow, inferred)
end

# Every rank runs every task below, but a non-owning rank only takes part, so
# only the owner's measurements are the task's cost. A copy has two ranks doing
# real work: the destination (which owns it) receives, and the source sends --
# the only rank that knows the copy's size, so the only source of move rates.
function Dagger.records_metrics(proc::MPIProcessor, f, args)
    local_rank = MPI.Comm_rank(proc.comm)
    local_rank == proc.rank && return true
    Dagger.is_move_task(f) || return false
    return (mpi_unwrap_arg(args[3])::MPIMemorySpace).rank == local_rank
end

# --- The rank gate: a ready queue with a concurrency limit and priorities for the tasks of a rank ---------------
#
# Under MPI every task has occupancy 0, so Dagger's processor queues never hold one back: each task that is ready
# starts at once as a Julia task, and Julia runs them first come first served on the threads of the rank. A flood of
# long tasks (say 250 tiles of 30 ms on 8 threads, ~0.9 s of backlog) then delays a small urgent task submitted after
# it (an export other ranks wait for) by the whole backlog. The gate gives the rank what a shared-memory processor queue
# has: at most `cap - reserve` ordinary tasks run at once (the rest wait, holding no thread), `reserve` slots are kept
# for urgent tasks (`priority > 0`), and waiting tasks are granted slots by priority, then arrival. It wraps only the
# call of the task's function (arguments are already moved, the result is not yet broadcast), so a task holds a slot
# only while it computes. Opt-in: `Dagger.mpi_rank_gate!(true)`.
# Compare priorities without negation so the full Int range is ordered.
# Equal priorities retain FIFO order even when heap layout changes.
struct RankGateKey
    priority::Int
    seq::UInt64
end
Base.isless(a::RankGateKey, b::RankGateKey) =
    a.priority > b.priority || (a.priority == b.priority && a.seq < b.seq)

mutable struct RankGate
    const lock::ReentrantLock
    const cap::Int
    const reserve::Int
    running::Int
    seq::UInt64
    const waiters::PriorityQueue{Base.Event,RankGateKey,Base.Order.ForwardOrdering}
end
RankGate(cap::Int, reserve::Int) = RankGate(ReentrantLock(), max(1, cap), clamp(reserve, 0, max(0, cap - 1)), 0, UInt64(0),
                                           PriorityQueue{Base.Event,RankGateKey}())
const MPI_RANK_GATE = Ref{Union{Nothing,RankGate}}(nothing)
function Dagger.mpi_rank_gate!(on::Bool=true; cap::Int=Threads.nthreads(:default), reserve::Int=1)
    MPI_RANK_GATE[] = on ? RankGate(cap, reserve) : nothing
    return on
end
gate_limit(g::RankGate, priority::Int) = priority > 0 ? g.cap : g.cap - g.reserve

function gate_acquire!(g::RankGate, priority::Int)
    ev = nothing
    @lock g.lock begin
        if g.running < gate_limit(g, priority) && isempty(g.waiters)
            g.running += 1
        else
            ev = Base.Event()
            g.waiters[ev] = RankGateKey(priority, g.seq += 1)
            # a slot may be free for this task even though others wait (they may be ordinary tasks blocked by the reserve)
            gate_grant!(g)
        end
    end
    ev === nothing && return
    try
        wait(ev)
    catch
        # Interrupted (a cancelled task) while waiting: leave the queue, or give back the slot that was
        # granted in the meantime. Otherwise the slot is lost for good.
        @lock g.lock begin
            if haskey(g.waiters, ev)
                delete!(g.waiters, ev)
            else
                g.running -= 1
            end
            gate_grant!(g)
        end
        rethrow()
    end
    return
end
# Grant free slots to the best waiters (highest priority, then earliest); the lock is held
function gate_grant!(g::RankGate)
    while !isempty(g.waiters)
        _, key = first(g.waiters)
        # A blocked highest-priority head means no later entry is eligible:
        # positive priorities share cap; all others share cap - reserve.
        g.running < gate_limit(g, key.priority) || return
        ev, _ = popfirst!(g.waiters)
        g.running += 1
        notify(ev)
    end
end
function gate_release!(g::RankGate)
    @lock g.lock begin
        g.running -= 1
        gate_grant!(g)
    end
    return
end

# `execute!` of the rank's own processor, through the gate when it is on
@inline function mpi_gated_execute!(proc, f, args...; kwargs...)
    gate = MPI_RANK_GATE[]
    gate === nothing && return mpi_execute_inner(proc, f, args...; kwargs...)
    return mpi_gated_execute!(gate, proc, f, args...; kwargs...)
end
# The slot a running task holds, found by its task id: the function of a task may run on another Julia task than the
# one that took the slot (`execute!(::ThreadProc)` hands over), so task-local storage would not do
mutable struct GateSlot
    const gate::RankGate
    const priority::Int
    held::Bool
end
const GATE_SLOTS = LockedObject(Dict{Int,GateSlot}())
mpi_gate_task_id() = Int(Dagger.get_tls().sch_handle.thunk_id.id)

function mpi_gated_execute!(gate::RankGate, proc, f, args...; kwargs...)
    spec = Dagger.get_tls().task_spec
    opts = spec === nothing ? nothing : spec.options
    slot = GateSlot(gate, opts === nothing ? 0 : something(opts.priority, 0), false)
    id = mpi_gate_task_id()
    gate_acquire!(gate, slot.priority)
    slot.held = true
    try
        lock(GATE_SLOTS) do slots
            slots[id] = slot
        end
        return mpi_execute_inner(proc, f, args...; kwargs...)
    finally
        try
            lock(GATE_SLOTS) do slots
                delete!(slots, id)
            end
        finally
            slot.held && gate_release!(gate)
        end
    end
end

# A task that waits for another task (`fetch`, `wait`) holds a thread but computes nothing: it gives its gate slot
# back while it waits, so the tasks it waits for can run however few slots there are, and takes a slot again
# before it goes on.
function Dagger.task_blocked(::MPIAcceleration, f)
    id = mpi_gate_task_id()
    slot = lock(GATE_SLOTS) do slots
        get(slots, id, nothing)
    end
    (slot === nothing || !slot.held) && return f()
    @lock slot.gate.lock begin
        # Waiting for the lock can be interrupted: retain ownership until the
        # counter changes, so the executor's outer cleanup can still release it.
        slot.gate.running -= 1
        slot.held = false
        gate_grant!(slot.gate)
    end
    try
        return f()
    finally
        gate_acquire!(slot.gate, slot.priority)
        slot.held = true
    end
end

include("MPIExtDelegation.jl")

# A task that is not part of a Datadeps region (no tag option) generates ref ids only while it
# is moved to and executed on its processor, never during planning, so once `execute!` returns
# nobody takes another id for its thunk id and its sub-counter is dead. Without this the table
# grew by one entry per task until the next Datadeps `wait_all`, which a program that only uses
# `@spawn` never reaches. Datadeps tasks (tagged) keep the later cleanup: their planning shares
# the key with their execution, and reclaiming between the two would collide on sub-ids.

# --- Running a task on a free thread of its rank --------------------------------------

function Dagger.task_processor(proc::MPIProcessor{ThreadProc})
    inner = ThreadProc(proc.innerProc.owner, Threads.threadid())
    return MPIProcessor(inner, proc.comm, proc.rank)
end
#
# `execute!(::ThreadProc)` binds the function to the processor's thread, so an MPI task
# waits behind anything that occupies that thread without yielding (a long kernel, a
# rank-local task), whichever thread the scheduler happened to name. A task whose scope
# leaves every thread of its rank open did not ask for a thread: the choice is the
# runtime's and need not be kept, so it runs on whichever eligible thread of its rank is free.
# Custom function/argument compatibility that excludes a CPU thread also pins execution
# to the processor selected by the scheduler.
# A task whose scope excludes some thread of its rank (an `ExactScope`, which is what
# Datadeps and explicit pinning use, or a union of only some threads) did ask for one:
# it stays on the thread of the processor the scheduler picked within that scope.

function mpi_thread_scopes(proc::MPIProcessor)
    key = (proc.comm, proc.rank)
    while true
        @lock MPI_PROC_CACHE_LOCK begin
            haskey(MPIThreadScopesCache, key) && return MPIThreadScopesCache[key]
        end
        children = ensure_children!(proc.comm)
        scopes = Dagger.ExactScope[]
        for inner in children
            inner isa ThreadProc || continue
            push!(scopes, Dagger.ExactScope(MPIProcessor(inner, proc.comm, proc.rank)))
        end
        @lock MPI_PROC_CACHE_LOCK begin
            # A processor callback may have refreshed children while these
            # scopes were built outside the registry lock. Retry that snapshot.
            if get(MPIClusterProcChildren, proc.comm, nothing) === children
                return get!(MPIThreadScopesCache, key, scopes)
            end
        end
    end
end

# Does `scope` leave out a thread of the rank of `proc`?
function mpi_thread_requested(proc::MPIProcessor, scope)
    (scope === nothing || scope isa Dagger.AnyScope || scope === Dagger.DefaultScope()) && return false
    thread_scopes = mpi_thread_scopes(proc)
    # The scheduler has already established that this processor is eligible.
    # On a one-thread rank there is no other CPU thread a scope could exclude.
    length(thread_scopes) <= 1 && return false
    members = scope isa Dagger.UnionScope ? mpi_exact_scope_members(scope) : nothing
    if members !== nothing
        for candidate in thread_scopes
            haskey(members, candidate) || return true
        end
        return false
    end
    return mpi_thread_requested_slow(thread_scopes, scope)
end
function mpi_thread_requested_slow(thread_scopes, scope)
    for candidate in thread_scopes
        Dagger.proc_in_scope(candidate.processor, scope) || return true
    end
    return false
end

# A broad scope does not override extension compatibility constraints. A
# custom function/argument predicate may support only some CPU threads, so
# every physical candidate must be eligible before Julia may migrate the task.
function mpi_task_thread_requested(proc::MPIProcessor, task::Dagger.Sch.TaskSpec, scope=task.scope)
    mpi_thread_requested(proc, scope) && return true
    options = task.options::Dagger.Options
    for scope in mpi_thread_scopes(proc)
        candidate = scope.processor::MPIProcessor{ThreadProc}
        Dagger.iscompatible_func(candidate, options, task.Tf) || return true
        for idx in 2:length(task.data)
            Dagger.iscompatible_arg(candidate, options, chunktype(task.data[idx])) || return true
        end
    end
    return false
end

# Start the task of an MPI processor already pinned to the thread of its inner processor.
# Without this the task is migratable, and `execute!(::ThreadProc)` then misses its inline
# fast path: it creates a second task pinned to the thread, schedules it and waits, which
# measured 160-190 us per task (a dependent chain of tasks pinned to one thread: 387 us per
# link at 4 ranks x 16 threads, of which 161 us was this hand-over). Only for processors of
# this rank, and not for a task that asked for no particular thread. `task.scope` is the
# scope the scheduler placed the task under (it includes Datadeps' exact scope and the scopes
# of chunk arguments), the same one `mpi_execute_inner` looks at.
function Dagger.Sch.task_tid_for_processor(proc::MPIProcessor{Dagger.ThreadProc}, task)
    proc.rank == MPI.Comm_rank(proc.comm) || return nothing
    mpi_task_thread_requested(proc, task, mpi_execution_scope(task)) || return nothing
    return Dagger.Sch.task_tid_for_processor(proc.innerProc)
end

function mpi_execution_scope(task)
    # Owner elision pins the logical processor to keep result metadata equal.
    # The user's original scope still decides whether a CPU thread was requested.
    if hasproperty(task, :options)
        state = task.options._owner_elision
        state isa OwnerElisionState && state.owner >= 0 && return state.requested_scope
    end
    return task.scope
end

function mpi_execute_inner(proc::MPIProcessor, f, args...; kwargs...)
    if proc.innerProc isa ThreadProc && Dagger.in_task()
        task = Dagger.get_tls().task_spec
        if !mpi_task_thread_requested(proc, task, mpi_execution_scope(task))
            return Dagger.execute_thread_function(f, args...; kwargs...)
        end
    end
    return execute!(proc.innerProc, f, args...; kwargs...)
end

# A task that is not part of a Datadeps region (no tag option) generates ref ids only while it
# is moved to and executed on its processor, never during planning, so once `execute!` returns
# nobody takes another id for its thunk id and its sub-counter is dead. Without this the table
# grew by one entry per task until the next Datadeps `wait_all`, which a program that only uses
# `@spawn` never reaches. Datadeps tasks (tagged) keep the later cleanup: their planning shares
# the key with their execution, and reclaiming between the two would collide on sub-ids.
function execute!(proc::MPIProcessor, f, args...; kwargs...)
    opts = Dagger.get_tls().task_spec.options
    if opts !== nothing && opts.tag === nothing
        tid = sch_handle().thunk_id.id
        try
            return mpi_execute_lend(proc, f, args...; kwargs...)
        finally
            mpi_cleanup_tid(tid)
        end
    end
    return mpi_execute_lend(proc, f, args...; kwargs...)
end

function mpi_execute_lend(proc::MPIProcessor, f, args...; kwargs...)
    # Opt-in delegation (`lend=true`): one flag read for every other task
    if LEND_ENABLED[]
        spec = Dagger.get_tls().task_spec
        opts = spec === nothing ? nothing : spec.options
        if opts !== nothing
            lend = mpi_lend_state(proc, f, opts::Options)
            lend === nothing || return mpi_execute_body(lend, proc, f, args...; kwargs...)
        end
    end
    return mpi_execute_body(nothing, proc, f, args...; kwargs...)
end

# What the owner calls to run the function itself: through the rank gate, or (a task that may be lent, see
# `mpi_lend_state`) through the lend pool. A separate method per `lend` type, so that the code of a task
# that does not lend is compiled as before.
mpi_owner_run(::Nothing, proc::MPIProcessor, f, raw_args::Tuple, kwargs) =
    mpi_gated_execute!(proc, f, raw_args...; kwargs...)
mpi_owner_run(lend::LendState, proc::MPIProcessor, f, raw_args::Tuple, kwargs) =
    mpi_lend_run(lend, proc, f, raw_args, kwargs)

function mpi_execute_body(lend::Union{Nothing,LendState}, proc::MPIProcessor, f, args...; kwargs...)
    local_rank = MPI.Comm_rank(proc.comm)
    islocal = local_rank == proc.rank
    inplace_move = Dagger.is_move_task(f)
    tag = to_tag()
    # Plan from SPMD-uniform chunktypes (Chunk / MPILocalArg); run on unwrapped values
    raw_args = map(mpi_unwrap_arg, args)

    if inplace_move
        # Copy tasks are dest-scoped, but every rank runs move!. Bind the
        # local endpoint's device (source vs dest), not always dest's
        # mirrored innerProc — otherwise multi-GPU ranks activate the wrong
        # context before DtoH/gather. Spectators use ThreadProc so no
        # unrelated GPU context is set.
        to_space = raw_args[2]::MPIMemorySpace
        from_space = raw_args[3]::MPIMemorySpace
        local_proc = if local_rank == to_space.rank
            first(processors(to_space.innerSpace))
        elseif local_rank == from_space.rank
            first(processors(from_space.innerSpace))
        else
            # The first default-pool thread; thread 1 is interactive
            # whenever an interactive thread exists.
            ThreadProc(myid(), Dagger.first_default_tid())
        end
        execute!(local_proc, f, raw_args...; kwargs...)
        space = memory_space(nothing, proc)::MPIMemorySpace
        dest_type = chunktype(args[4])
        return tochunk(nothing, proc, space; type=dest_type)
    end

    # A communicator of one rank (a one-rank job, or a rank-local graph): nobody to tell about the
    # status, the type or the space of the result, so there is nothing to plan or to broadcast
    if MPI.Comm_size(proc.comm) == 1
        result = mpi_gated_execute!(proc, f, raw_args...; kwargs...)
        space = mpi_result_space(result, proc)
        return tochunk(result, proc, space; type=typeof(result))
    end

    opts = Dagger.get_tls().task_spec.options
    owner_state = opts._owner_elision

    # Captured elision is a protocol choice made at submission, independent of
    # inference here. A declared concrete return type can still infer as Any or
    # Union{}; ordinary metadata would have no consumer on an elided rank.
    if mpi_failure_only(opts)
        if islocal
            # task_failed! covers failures in f and in argument movement.
            result = mpi_gated_execute!(proc, f, raw_args...; kwargs...)
            space = mpi_result_space(result, proc)
            return tochunk(result, proc, space; type=opts.return_type, _owner_elision=owner_state)
        else
            space = memory_space(nothing, proc)::MPIMemorySpace
            return tochunk(nothing, proc, space; type=opts.return_type, _owner_elision=owner_state)
        end
    end

    plan = mpi_execute_bcast_plan(f, args, proc)

    # Concrete + nothrow: type/space known locally and the call cannot throw,
    # so non-owners need no status or metadata traffic. Stamp the inferred
    # type on every rank so chunktype stays SPMD-uniform.
    if !plan.need_type_bcast && plan.nothrow
        if islocal
            result = mpi_owner_run(lend, proc, f, raw_args, kwargs)
            space = mpi_result_space(result, proc)
            return tochunk(result, proc, space; type=plan.inferred, _owner_elision=owner_state)
        else
            space = memory_space(nothing, proc)::MPIMemorySpace
            return tochunk(nothing, proc, space; type=plan.inferred, _owner_elision=owner_state)
        end
    end

    # Concrete but may throw: broadcast only status (no T/space on the wire).
    # Type inference still skips metadata; poison keeps SPMD aligned on error.
    if !plan.need_type_bcast
        if islocal
            result = try
                mpi_owner_run(lend, proc, f, raw_args, kwargs)
            catch err
                @opcounter :execute_bcast_send_yield
                bcast_meta_yield(proc.comm, proc.rank, tag, (:error, mpi_wire_exception(err)))
                rethrow()
            end
            @opcounter :execute_bcast_send_yield
            bcast_meta_yield(proc.comm, proc.rank, tag, :ok)
            space = mpi_result_space(result, proc)
            return tochunk(result, proc, space; type=plan.inferred, _owner_elision=owner_state)
        else
            msg = bcast_meta_yield(proc.comm, proc.rank, tag)
            if msg isa Tuple && first(msg) === :error
                throw(msg[2])
            end
            space = memory_space(nothing, proc)::MPIMemorySpace
            return tochunk(nothing, proc, space; type=plan.inferred, _owner_elision=owner_state)
        end
    end

    # Non-concrete return type: full status + type/space (or error) broadcast
    if islocal
        result = try
            mpi_owner_run(lend, proc, f, raw_args, kwargs)
        catch err
            @opcounter :execute_bcast_send_yield
            bcast_meta_yield(proc.comm, proc.rank, tag, (:error, mpi_wire_exception(err)))
            rethrow()
        end
        T = typeof(result)
        space = mpi_result_space(result, proc)
        @opcounter :execute_bcast_send_yield
        bcast_meta_yield(proc.comm, proc.rank, tag, (:ok, T, space.innerSpace))
        return tochunk(result, proc, space; type=T)
    else
        msg = bcast_meta_yield(proc.comm, proc.rank, tag)
        if msg[1] === :error
            throw(msg[2])
        end
        _, T, innerSpace = msg
        space = MPIMemorySpace(innerSpace, proc.comm, proc.rank)
        return tochunk(nothing, proc, space; type=T)
    end
end

accelerate!(::Val{:mpi}) = accelerate!(MPIAcceleration())

# Comms with an active MPI acceleration. Guards `initialize_acceleration!`
# idempotency.
const MPI_INITIALIZED_COMMS = LockedObject(Set{MPI.Comm}())

# rank -> system_uuid (node identity), populated once at initialization via
# Allgather — same node definition as Distributed CUDAExt IPC.
const MPI_NODE_UUIDS = LockedObject(Dict{MPI.Comm, Vector{UInt128}}())

# Whether two ranks share a node (false when the map is unavailable)
function same_node(accel::MPIAcceleration, r1::Integer, r2::Integer)
    uuids = lock(MPI_NODE_UUIDS) do node_maps
        get(node_maps, accel.comm, nothing)
    end
    uuids === nothing && return false
    return uuids[r1+1] == uuids[r2+1]
end
# Compat for benches that still have a raw comm
function mpi_same_node(comm::MPI.Comm, r1::Integer, r2::Integer)
    uuids = lock(MPI_NODE_UUIDS) do node_maps
        get(node_maps, comm, nothing)
    end
    uuids === nothing && return false
    return uuids[r1+1] == uuids[r2+1]
end

function initialize_acceleration!(a::MPIAcceleration)
    # Idempotent: user `accelerate!` may be called more than once, but
    # initialization involves collectives (`MPI.Comm_dup`) which must only
    # ever run once per installed session. `accelerate!` skips this when
    # `same_acceleration` holds; after `finalize_acceleration!` the backend
    # entry is gone and re-init is allowed. Per-task execution uses
    # `set_task_acceleration!` in `do_task` (TLS only, no re-init).
    already = lock(MPI_INITIALIZED_COMMS) do comms
        a.comm in comms
    end
    already && return
    if !MPI.Initialized()
        MPI.Init(;threadlevel=:multiple)
    end
    lock(MPI_INITIALIZED_COMMS) do comms
        push!(comms, a.comm)
    end
    # Node-locality map for shared-memory/IPC fast paths. Init-time
    # collectives are sanctioned only here (alongside the RPC backend setup);
    # the map is cached for the whole session. Uses system_uuid (same as
    # Distributed CUDAExt) rather than COMM_TYPE_SHARED.
    local_uuid = system_uuid().value
    node_uuids = MPI.Allgather(local_uuid, a.comm)
    lock(MPI_NODE_UUIDS) do node_maps
        node_maps[a.comm] = node_uuids
    end
    # Dedicated broadcast communicator + per-rank relay for per-task metadata
    # broadcasts (see `bcast_meta_yield`). `Comm_dup` is collective and, like
    # `Allgather` above, is sanctioned only at init.
    start_bcast_relay!(a.comm)
    ctx = Dagger.Sch.eager_context()
    sz = MPI.Comm_size(a.comm)
    lock(ctx) do
        for i in 0:(sz-1)
            push!(ctx.procs, MPIOSProc(a.comm, i))
        end
        unique!(ctx.procs)
    end
    # SPMD planning can call `rand`/`randperm`; keep default RNGs aligned.
    sync_mpi_rng!(a.comm)
    check_mpi_rng_coherent!(a.comm)
end

function finalize_acceleration!(a::MPIAcceleration)
    stop_bcast_relay!(a.comm)
    lock(TILE_TRANSPORTS_LOCK) do
        delete!(TILE_TRANSPORTS, a.comm.val)
    end
    lock(MPI_INITIALIZED_COMMS) do comms
        delete!(comms, a.comm)
    end
    lock(MPI_NODE_UUIDS) do node_maps
        delete!(node_maps, a.comm)
    end
    ctx = Dagger.Sch.eager_context()
    lock(ctx) do
        filter!(p -> !(p isa MPIOSProc && p.comm == a.comm), ctx.procs)
    end
    return nothing
end

"""
    mpi_propagate_chunk_types!(tasks, accel::MPIAcceleration, expected_type)

Ensure all ranks use the same concrete type for the given tasks by setting
each task's options.return_type to expected_type when it is concrete.
This allows chunktype(task) to return the concrete type on every rank
without an MPI allgather of actual result types.
"""
function mpi_propagate_chunk_types!(tasks, accel::MPIAcceleration, expected_type)
    isconcretetype(expected_type) || return
    for t in tasks
        if t isa Thunk
            if t.options !== nothing
                # Respect a more specific tile type already set by the spawner
                # (e.g. `DSparseArray` from sparse allocators).
                if t.options.return_type === nothing
                    t.options.return_type = expected_type
                end
            else
                t.options = Options(return_type=expected_type)
            end
        end
    end
    return
end

# Deterministic round-robin assignment of array blocks to MPI processors:
# every rank computes the same grid, so block ownership is uniform by
# construction (the scheduler's measured costs are rank-local and cannot be
# used for placement decisions under SPMD).
#
# `uniform_mpi_processors` already filters by the ambient scope, including GPU
# scopes. Keep an explicit grid there too: without one, hierarchical data
# affinity can put every allocation on the rank holding the host input array.
# A scope admitting two GPUs does not by itself distribute array chunks.
# Only rank 0 runs AOT planners; the others adopt its plan in
# `uniform_aot_schedule!`, rather than computing one they would then discard.
Dagger.aot_plans_locally(accel::MPIAcceleration) = MPI.Comm_rank(accel.comm) == 0

# Processors travel as indices into `all_procs`, whose order is rank-uniform
# (`select_processors_uniform!`, checked by the planners), and `pairs` is the
# region's uniform submission order, so an index names the same task and
# processor on every rank. 0 means the task was left to JIT placement.
function Dagger.uniform_aot_schedule!(accel::MPIAcceleration,
                                      schedule::Dict{Dagger.DTask,Processor},
                                      pairs::Vector{Dagger.DTaskPair}, all_procs)
    tag = to_tag()
    check_uniform(tag)
    check_uniform(length(pairs))
    check_uniform(length(all_procs))
    if MPI.Comm_rank(accel.comm) == 0
        enc = Vector{Int32}(undef, length(pairs))
        for (i, pair) in enumerate(pairs)
            proc = get(schedule, pair.task, nothing)
            idx = proc === nothing ? nothing : findfirst(==(proc), all_procs)
            enc[i] = idx === nothing ? Int32(0) : Int32(idx)
        end
        @opcounter :aot_schedule_bcast_send_yield
        bcast_yield(accel.comm, 0, tag, enc)
    else
        enc = bcast_yield(accel.comm, 0, tag)::Vector{Int32}
    end
    empty!(schedule)
    for (i, idx) in enumerate(enc)
        idx == 0 || (schedule[pairs[i].task] = all_procs[idx])
    end
    return schedule
end

function default_procgrid(accel::MPIAcceleration, nblocks::NTuple{N,Int}) where N
    return CyclicProcGrid(uniform_mpi_processors(accel), nblocks)
end

function post_stage_array_chunks!(accel::MPIAcceleration, tasks, eltype::Type{T}, nd::Int) where {T}
    mpi_propagate_chunk_types!(tasks, accel, Array{eltype, nd})
    return tasks
end

# The block grid of an array is the same on every rank, so a block placed on one processor has a
# known rank at spawn time. The tasks that make the blocks run inside a Datadeps region (they
# cannot be elided and are not failure-only), but the tasks that read a block can: they only
# need to know who owns it (`mpi_arg_participates`).
function Dagger.note_chunk_placement!(accel::MPIAcceleration, task, scope)
    if accel.comm == MPI.COMM_WORLD && scope isa Dagger.ExactScope && scope.processor isa MPIProcessor
        task.placed = scope.processor.rank
    end
    return
end

# Processors belong to a communicator: a rank-local graph (communicator of size one) must not
# be placed on the processors of the world, and the other way round
accel_matches_proc(accel::MPIAcceleration, proc::MPIOSProc) = proc.comm == accel.comm
accel_matches_proc(accel::MPIAcceleration, proc::MPIClusterProc) = proc.comm == accel.comm
accel_matches_proc(accel::MPIAcceleration, proc::MPIProcessor) = proc.comm == accel.comm
accel_matches_proc(accel::MPIAcceleration, proc) = false
# A task with `acceleration=DistributedAcceleration()` runs only on this rank, outside
# SPMD execution: it must not be placed on (or stolen by) an MPI processor, whose
# execution protocol expects every rank to run the same task.
Dagger.accel_matches_proc(::Dagger.DistributedAcceleration, ::Union{MPIProcessor,MPIOSProc,MPIClusterProc}) = false

# --- Self-scheduling loops (`Dagger.dynamic_for`) under MPI --------------------------------------------------------------
#
# The default scope of a loop is the processors this rank owns. In a graph shared by several ranks that is ambiguous (every
# rank plans the same tasks, so a scope that differs per rank would make them disagree about where a worker runs), so it is an
# error there and the caller passes the same `scope=` on every rank. Built once per communicator (a union scope has one member
# per thread).
function Dagger.local_scope(accel::MPIAcceleration)
    comm = accel.comm
    MPI.Comm_size(comm) == 1 || throw(ArgumentError(
        "the default scope of a self-scheduling loop is ambiguous in a graph shared by $(MPI.Comm_size(comm)) ranks; pass the same `scope=` on every rank, e.g. `Dagger.scope(mpi_rank=r)`"))
    ensure_children!(comm)
    # Build and publish under the children-cache lock: a processor refresh
    # invalidates this scope atomically with replacing its child set.
    @lock MPI_PROC_CACHE_LOCK begin
        sc = get(MPI_LOCAL_SCOPE_CACHE, comm, nothing)
        sc === nothing || return sc
        rank = MPI.Comm_rank(comm)
        sc = Dagger.UnionScope(Dagger.ExactScope[
            Dagger.ExactScope(MPIProcessor(p, comm, rank)) for p in MPIClusterProcChildren[comm]])
        MPI_LOCAL_SCOPE_CACHE[comm] = sc
        return sc
    end
end

# The workers of a loop under MPI. A scope over several threads of a rank does not bind a task to any of them, and the
# scheduler's deterministic order would put every worker on the first thread; a scope that names ONE processor does bind. So a
# scope that covers several threads of ONE rank becomes one exact scope per thread, in thread order, and thread 1 is left out
# when the rank has three or more: it runs the driver and the broadcast relay, and a worker that holds it for the whole loop
# blocks the tasks pinned there that other ranks wait for. Worker w then runs on its own thread and the workers cannot pile up.
# A scope that is already a single processor, spans several ranks, or contains anything but thread processors is passed on
# unchanged.
function Dagger.loop_worker_scopes(accel::MPIAcceleration, scope::Dagger.AbstractScope, workers::Int)
    procs = collect(Dagger.compatible_processors(accel, scope))
    length(procs) >= 2 || return scope
    all(p -> p isa MPIProcessor && p.innerProc isa Dagger.ThreadProc, procs) || return scope
    first_p = first(procs)
    all(p -> p.comm == first_p.comm && p.rank == first_p.rank && p.innerProc.owner == first_p.innerProc.owner, procs) || return scope
    sort!(procs; by=p -> p.innerProc.tid)
    if length(procs) >= 3
        filtered = filter(p -> p.innerProc.tid != 1, procs)
        isempty(filtered) || (procs = filtered)
    end
    return Dagger.AbstractScope[Dagger.ExactScope(p) for p in procs]
end

# --- Moving chunks between ranks (Dagger.rebalance) -------------------------------------------------------------------------
# A chunk's owner is part of its handle, so "moving" one means making a NEW chunk on the destination: a task scoped to that rank that
# returns its argument (the data is copied there by the ordinary argument move). The assignment (`Dagger.rebalance_plan`) is a pure
# function of the chunks' owners and the costs, so every rank derives the same plan and plans the same tasks.
Dagger.owner_rank(c::Dagger.Chunk{<:Any,<:MPIRef}) = c.handle.rank
# An element of `chunks` is a Chunk, a DTask whose result is a Chunk (what `DArray.chunks` may hold), or a tuple / vector of those: a
# group of chunks that must stay together. A group has one owner, one cost, and is moved as a unit.
_rebalance_chunk(x::Dagger.Chunk) = x
_rebalance_chunk(x::Dagger.DTask) = fetch(x; raw=true)
_rebalance_chunk(x) = throw(ArgumentError("`Dagger.rebalance` moves Chunks (or DTasks that produce one), got $(typeof(x))"))
_rebalance_members(x::Union{Tuple,AbstractVector}) = Dagger.Chunk[_rebalance_chunk(m) for m in x]
_rebalance_members(x) = Dagger.Chunk[_rebalance_chunk(x)]
_rebalance_isgroup(x) = x isa Union{Tuple,AbstractVector}

function Dagger.rebalance(accel::MPIAcceleration, chunks::AbstractVector, costs::AbstractVector;
                          tolerance::Real=1.05, max_moves::Integer=length(chunks),
                          speeds::Union{Nothing,AbstractVector{<:Real}}=nothing,
                          move_cost::Union{Real,AbstractVector{<:Real}}=0.0, horizon::Real=1)
    comm = accel.comm
    comm == MPI.COMM_WORLD || throw(ArgumentError("`Dagger.rebalance` works on the graph of the whole job, not on a rank-local or group graph"))
    groups = [_rebalance_members(x) for x in chunks]
    all(g -> !isempty(g) && all(c -> c isa Dagger.Chunk{<:Any,<:MPIRef}, g), groups) || throw(ArgumentError("`Dagger.rebalance` moves MPI chunks"))
    owners = Int[Dagger.owner_rank(first(g)) for g in groups]
    for (g, o) in zip(groups, owners)
        all(c -> Dagger.owner_rank(c) == o, g) || throw(ArgumentError("the chunks of one group must have the same owner"))
    end
    # Always checked (not only under `check_uniformity!`): a rebalance is rare, and ranks that plan from different inputs would
    # plan different moves and wait for each other forever.
    # Compare every planning input in one unconditional handshake. In particular,
    # tolerance/max_moves can make one rank return without launching the moves
    # that its peers wait for; optional speeds must not change the handshake count.
    # Equal numeric values may dispatch to different arithmetic (Float64 vs
    # BigFloat), and MPFR's active context can change a break-even comparison.
    float_context = if tolerance isa BigFloat || horizon isa BigFloat
        (precision(BigFloat), rounding(BigFloat),
         tolerance isa BigFloat ? precision(tolerance) : 0,
         horizon isa BigFloat ? precision(horizon) : 0)
    else
        nothing
    end
    inputs = (owners, Float64[x for x in costs], typeof(tolerance), tolerance,
              typeof(max_moves), max_moves,
              speeds === nothing ? nothing : Float64[x for x in speeds],
              move_cost isa Real, Float64[x for x in (move_cost isa Real ? (move_cost,) : move_cost)],
              typeof(horizon), horizon, float_context)
    compare_all(hash(inputs), comm) || throw(ArgumentError(
        "`Dagger.rebalance`: owners, costs or planning options differ between ranks"))
    plan = Dagger.rebalance_plan(owners, costs, MPI.Comm_size(comm); tolerance, max_moves, speeds, move_cost, horizon)
    out = Any[_rebalance_isgroup(chunks[i]) ? groups[i] : only(groups[i]) for i in eachindex(chunks)]
    moves = [(i, [Dagger.@spawn(scope=Dagger.scope(mpi_rank=dst), identity(c)) for c in groups[i]]) for (i, dst) in plan]
    for (i, ts) in moves
        moved = Dagger.Chunk[fetch(t; raw=true) for t in ts]   # every rank takes part, so the new chunks exist on all of them
        out[i] = _rebalance_isgroup(chunks[i]) ? moved : only(moved)
    end
    return (all(x -> x isa Dagger.Chunk, out) ? Dagger.Chunk[x for x in out] : out), plan
end

# --- Owner elision --------------------------------------------------------------
#
# Under SPMD every rank builds, places and "executes" every task, whether or not
# it takes part: a rank that neither runs a task nor owns data the task reads pays
# nearly the full planning cost (measured: 168 us against the owner's 188 us) only
# to stamp an empty result. A task qualifies for elision on a rank when
#
# * its scope is a single `ExactScope(::MPIProcessor)`, so its rank is known at
#   spawn time, on every rank, without consulting the scheduler;
# * that rank is not this one, and this rank owns none of its arguments (an owner
#   has to send its data, so it takes part in the move);
# * its return type is concrete (a non-concrete one needs the type broadcast to every
#   rank), and it reports failures only: `execute!` then does not make the other
#   ranks wait for its status (see "Failure-only task status");
# * every argument is a plain value, an `MPIRef` chunk with no scope restriction,
#   or an earlier task whose owner is known and is not this rank.
#
# Such a task skips thunk creation, scheduling, dispatch and the placeholder
# execution; the rank only takes the task id (done by `eager_spawn`, so ids and
# tags stay uniform) and builds the same placeholder result `execute!` would have.
# Uniformity checks are collective over all ranks, so they disable elision.

# A processor of the one rank `opts` restricts a task to, or `nothing` when the scope
# allows several ranks (or is not a scope of MPI processors). Only its rank and
# communicator are meaningful: a scope that names a whole rank, as
# `Dagger.scope(mpi_rank=r)` does, leaves the choice of thread to the scheduler, and a
# rank that elides the task never learns which thread that was. `scope=` sets both
# `scope` and `compute_scope`; accept either, or both when equal.
function mpi_task_scope(opts::Options)
    return if opts.compute_scope === nothing
        opts.scope
    elseif opts.scope === nothing || opts.scope === opts.compute_scope || opts.scope == opts.compute_scope
        opts.compute_scope
    else
        nothing
    end
end

function mpi_scope_processor(opts::Options)::Union{Nothing,MPIProcessor}
    scope = mpi_task_scope(opts)
    if scope isa Dagger.ExactScope
        proc = scope.processor
        return proc isa MPIProcessor ? proc : nothing
    elseif scope isa Dagger.UnionScope
        return mpi_union_scope_processor(scope)
    end
    return nothing
end

# Scopes are reused (a `with_options(scope=...)` block hands the same object to every
# task spawned under it), so what a union scope names is worked out once per scope.
#
# The key is not `objectid(scope)`: a `UnionScope` holds a tuple with one `ExactScope` per
# processor, and `objectid` hashes all of it, which made a plain rank scope
# (`Dagger.scope(mpi_rank=r)`, one entry per thread) cost time proportional to the thread
# count, several times per task. It is not the scope's address either: for a statically
# typed immutable the compiler may pass a fresh box, so an "address" can differ on every
# call and the cache would never hit. The key is a function of the contents (length and
# three members); `===` on a hit confirms it, and a miss only costs a recomputation.
# Reads take no lock: the table is replaced as a whole.
function mpi_union_key(scope::Dagger.UnionScope)
    s = scope.scopes
    n = length(s)
    h = hash(n)
    if n > 0
        h = hash(s[1], h); h = hash(s[n], h); h = hash(s[(n >> 1) + 1], h)
    end
    return UInt(h)
end

mutable struct MPIUnionScopeCache
    @atomic table::Dict{UInt,Tuple{Any,Any}}
end
const MPI_UNION_SCOPE_CACHE = MPIUnionScopeCache(Dict{UInt,Tuple{Any,Any}}())
const MPI_UNION_SCOPE_CACHE_LOCK = ReentrantLock()

function mpi_union_scope_processor(scope::Dagger.UnionScope)
    key = mpi_union_key(scope)
    hit = get((@atomic MPI_UNION_SCOPE_CACHE.table), key, nothing)
    hit !== nothing && hit[1] === scope && return hit[2]
    proc = nothing
    scopes = scope.scopes
    if !isempty(scopes) && all(sc -> sc isa Dagger.ExactScope && sc.processor isa MPIProcessor, scopes)
        first_proc = first(scopes).processor
        if all(sc -> sc.processor.rank == first_proc.rank && sc.processor.comm == first_proc.comm, scopes)
            # The same processor on every rank, whatever order the scopes came in
            proc = argmin(short_name, [sc.processor for sc in scopes])
        end
    end
    lock(MPI_UNION_SCOPE_CACHE_LOCK) do
        old = @atomic MPI_UNION_SCOPE_CACHE.table
        table = length(old) >= 256 ? Dict{UInt,Tuple{Any,Any}}() : copy(old)
        table[key] = (scope, proc)
        @atomic MPI_UNION_SCOPE_CACHE.table = table
    end
    return proc
end

# At spawn time the scheduler has not yet filled in the execution or result scope
function mpi_task_processor(opts::Options)::Union{Nothing,MPIProcessor}
    (opts.exec_scope === nothing && opts.result_scope === nothing) || return nothing
    return mpi_scope_processor(opts)
end

# Whether the owner of this task reports only failures (see "Failure-only task
# status"). Captured in the task's own options at submission, independently of
# later optimization/uniformity switches. Only tasks with a validated placement
# bind an owner and use this protocol.
mpi_failure_only(::Nothing) = false
mpi_failure_only(opts::Options) =
    opts._owner_elision isa OwnerElisionState && opts._owner_elision.owner >= 0
Dagger.preplaced_scope(::MPIAcceleration, opts::Options) =
    mpi_failure_only(opts) ? opts._owner_elision.pinned_scope : nothing
# With the task's processor already worked out (`elide_task!` needs it for other things too)
function mpi_failure_only(opts::Options, proc::Union{Nothing,MPIProcessor})
    opts._owner_elision isa OwnerElisionState && opts.tag === nothing || return false
    # Only the world communicator: ids and failure tags of other graphs are not uniform
    return proc !== nothing && proc.comm == MPI.COMM_WORLD
end

function Dagger.prepare_owner_elision!(accel::MPIAcceleration, spec, task)
    # Root submissions are rank-uniform and ordered. Other producers use the
    # ordinary status protocol; their interleaving cannot define a watermark.
    current_task() === Base.roottask && !Dagger.in_task() || return
    if accel.comm != MPI.COMM_WORLD
        Dagger.ELIDE_FOREIGN_TASKS[] && elide_no(E_NOT_APPLICABLE)
        return
    end
    @lock OWNER_ELISION_LOCK begin
        if Threads.atomic_xchg!(OWNER_ELISION_DIRTY, false)
            for (tid, ref) in OWNER_ELISION_STATES
                ref.value === nothing && delete!(OWNER_ELISION_STATES, tid)
            end
        end
        OWNER_ELISION_REGISTERED[] = task.uid
        eligible = Dagger.ELIDE_FOREIGN_TASKS[]
        if eligible
            if CHECK_UNIFORMITY[] || !(0 < task.uid < MPI.tag_ub()) || mpi_failure_tag(task.uid) === nothing
                elide_no(E_NOT_APPLICABLE)
                eligible = false
            elseif spec.options.tag !== nothing
                elide_no(E_NOT_FAILURE_ONLY)
                eligible = false
            elseif !mpi_elision_host_type(task.metadata.return_type)
                # A scoped owner still owns the task when its type requires
                # ordinary metadata exchange. No speculative placement needed.
                proc = mpi_scope_processor(spec.options)
                if proc !== nothing && proc.rank == MPI.Comm_rank(accel.comm)
                    elide_no(E_OWN_TASK)
                elseif !isconcretetype(task.metadata.return_type) || task.metadata.return_type === Union{}
                    elide_no(E_RETURN_TYPE_NOT_CONCRETE)
                else
                    elide_no(E_NOT_APPLICABLE)
                end
                eligible = false
            else
                queue = Dagger.get_options(:task_queue, Dagger.DefaultTaskQueue())
                if !(queue isa Union{Dagger.DefaultTaskQueue,Dagger.LazyTaskQueue})
                    elide_no(E_NOT_APPLICABLE)
                    eligible = false
                end
            end
        end
        early = eligible ? pop!(OWNER_ELISION_EARLY, UInt32(task.uid), nothing) : nothing
        if eligible
            state = owner_elision_lookup(UInt32(task.uid))
            state === nothing && (state = owner_elision_register!(OwnerElisionState(UInt32(task.uid), -1, nothing)))
            if early !== nothing
                early.error === nothing || (@atomic state.error = early.error)
                # An existing deserialized state has already counted these.
                state.ready = max(state.ready, early.ready)
            end
            spec.options._owner_elision = state
            task.owner_elision = state
        end
    end
    return
end

# Whether `local_rank` takes part in moving `v` to the task's rank, or cannot tell
function mpi_arg_participates(v, local_rank::Int)
    # A lowered task still needs ordinary result transport from its owner.
    v isa Dagger.TileStub && return true
    if v isa Dagger.DTask
        v.stub !== nothing && return mpi_arg_participates(v.stub, local_rank)
        # `placed`: the rank a block of an array was put on (it does not make the task failure-only)
        where = v.owner >= 0 ? v.owner : v.placed
        return where < 0 || where == local_rank
    elseif v isa Chunk
        # N.B. A scope restriction on the chunk (a `DArray` block has one) only matters through
        # `constrain(task scope, chunk scope)`, which `elide_task!` checks for the task as a whole
        v.handle isa MPIRef || return true
        return v.handle.rank == local_rank
    elseif v isa Dagger.WeakChunk
        return true
    end
    return false
end

# The tag a failure is broadcast under, or `nothing` when the id cannot be one: MPI only guarantees tags up
# to `MPI.tag_ub()` (32767 at the least), and Open MPI's is 8388607.
function mpi_failure_tag(id::Integer)
    0 <= id < MPI.tag_ub() || return nothing
    return UInt32(id)
end

# The owner tells everyone when a failure-only task fails, whatever the cause: an
# error in the task, in moving its arguments, or an upstream failure. This runs
# under the scheduler lock, so the send is handed to another task.
function Dagger.Sch.task_failed!(::MPIAcceleration, thunk, value)
    opts = thunk.options
    mpi_failure_only(opts) || return
    proc = opts._owner_elision.pinned_scope.processor
    # An argument's source rank can fail before the owner receives its data.
    # Every participating rank must publish such a failure, so the owner's
    # pending receive and spectators' result fetches can both terminate.
    reporter = MPI.Comm_rank(proc.comm)
    ex = mpi_wire_exception(value isa Dagger.DTaskFailedException ? value.ex : value)
    state = opts._owner_elision::OwnerElisionState
    @atomic state.error = ex
    tag = mpi_failure_tag(state.tid)
    if tag === nothing
        # Captured state normally comes from validated root submission. Keep
        # failures visible even if an invalid state reaches this boundary.
        id = state.tid
        @error "Task failed; not broadcast (id $id is not a valid MPI tag)" exception=value
        return
    end
    Dagger.Sch.errormonitor_tracked("mpi_task_failed", Threads.@spawn begin
        bcast_meta_yield(proc.comm, reporter, tag, OwnerFailure(ex))
    end)
    return
end

# A fetch that throws on the owner still has to take the generic id that the
# broadcast of a successful fetch takes on every other rank (see `poolget`)
function Dagger.fetch_failed_uniform!(::MPIAcceleration)
    take_ref_id!()
    return
end

# --- Placement at spawn for tasks without a scope ----------------------------------
#
# A task without a scope is placed by the scheduler, so no rank knows the owner when
# the task is created. The placement rule is deterministic and identical on every
# rank, though: the cached canonical order of the candidate processors, the rank that
# owns the task's first MPI argument moved to the front, then a rotation by the task
# id. `elide_task!` therefore applies that rule at spawn time and pins the task to the
# result with an ExactScope: the scheduler is handed a decision instead of making it,
# so it cannot disagree with the ranks that elide the task. Whatever cannot be
# decided at spawn time (an argument whose owner is unknown, a result scope, a
# processor list, a processor that rejects the function or an argument) is left to
# the scheduler and nothing is elided.

# Rank that owns `v`, `nothing` for a plain value (the scheduler ignores those when it
# looks for the owner), `-1` when it cannot be told at spawn time
function mpi_arg_owner(v)
    v isa Dagger.TileStub && return -1
    if v isa Dagger.DTask
        v.stub !== nothing && return mpi_arg_owner(v.stub)
        return v.owner >= 0 ? v.owner : v.placed
    elseif v isa Chunk
        v.handle isa MPIRef || return -1
        return v.handle.rank
    elseif v isa Dagger.WeakChunk
        return -1
    end
    return nothing
end

function mpi_preplace!(accel::MPIAcceleration, spec, task)
    opts = spec.options
    state = Dagger.Sch.EAGER_STATE[]
    state === nothing && return elide_no(E_NO_OWNER_KNOWN)
    # Match the scheduler's option defaults before proving eligibility. Defaults
    # may restrict processors even when the caller supplied only a rank scope.
    Dagger.options_merge!(opts, state.sch_options)
    fargs = spec.fargs
    for arg in fargs
        Dagger.ispositional(arg) || return elide_no(E_ARGUMENT_NOT_POSITIONAL)
    end
    sig = Dagger.Signature(Any[chunktype(Dagger.value(arg)) for arg in fargs])
    Base.invokelatest(Dagger.populate_defaults!, opts, sig)
    opts.restore === nothing || return elide_no(E_SYNCDEPS_OR_RESTORE)
    opts.exec_scope === nothing && opts.result_scope === nothing && opts.proclist === nothing &&
        (opts.single === nothing || opts.single == 0) &&
        opts.tag === nothing || return elide_no(E_NO_OWNER_KNOWN)
    opts.checkpoint === nothing || return elide_no(E_NOT_APPLICABLE)
    opts.get_result === true && return elide_no(E_NOT_APPLICABLE)
    opts.meta === true && return elide_no(E_NOT_APPLICABLE)
    (opts.syncdeps === nothing || isempty(opts.syncdeps)) || return elide_no(E_SYNCDEPS_OR_RESTORE)
    scope = if opts.compute_scope === nothing
        opts.scope
    elseif opts.scope === nothing || opts.scope === opts.compute_scope || opts.scope == opts.compute_scope
        opts.compute_scope
    else
        return elide_no(E_SCOPE_CONFLICT)
    end
    scope === nothing && (scope = Dagger.DefaultScope())
    f = Dagger.value(fargs[1])
    (f isa Function || f isa Type) || return elide_no(E_FUNCTION_NOT_PLAIN)
    pref = nothing
    for i in 2:length(fargs)
        arg = fargs[i]
        Dagger.ispositional(arg) || return elide_no(E_ARGUMENT_NOT_POSITIONAL)
        owner = mpi_arg_owner(Dagger.value(arg))
        owner === nothing && continue
        owner < 0 && return elide_no(E_NO_OWNER_KNOWN)
        pref === nothing && (pref = owner)
    end
    for i in 2:length(fargs)
        val = Dagger.value(fargs[i])
        val isa Chunk || continue
        scope = Dagger.constrain(scope, val.scope)
        scope isa Dagger.InvalidScope && return elide_no(E_SCOPE_CONFLICT)
    end
    ctx = Dagger.Sch.eager_context()
    procs = Dagger.@reusable_vector :mpi_elision_procs Processor OSProc() 32
    for candidate in Dagger.Sch.procs_to_use(ctx, state.sch_options)
        haskey(state.worker_chans, root_worker_id(candidate)) && push!(procs, candidate)
    end
    isempty(procs) && return elide_no(E_NO_OWNER_KNOWN)
    # The scheduler's own rule (`schedule_one!`): the compatible processors, re-ordered under uniform
    # execution by the canonical key with the owner of the first MPI argument in front, then rotated by the id
    candidates = Dagger.Sch.compatible_processors_ordered(accel, scope, procs)
    isempty(candidates) && return elide_no(E_NO_OWNER_KNOWN)
    # Only the first candidate is needed. Select the same preferred rank/ring
    # offset as place_processors_uniform!, without copying or rotating the cache.
    lo, hi = 1, length(candidates)
    if pref !== nothing
        first_pref, last_pref = Dagger.preferred_processor_range(candidates, accel, pref)
        if first_pref <= last_pref
            lo, hi = first_pref, last_pref
        end
    end
    proc = candidates[lo + mod(Int(task.uid) - 1, hi - lo + 1)]
    proc isa MPIProcessor || return elide_no(E_NOT_APPLICABLE)
    proc.innerProc isa ThreadProc || return elide_no(E_NOT_APPLICABLE)
    # What `can_use_proc` would check of the processor the scheduler picks first
    Dagger.proc_in_scope(proc, scope) || return elide_no(E_SCOPE_CONFLICT)
    Base.invokelatest(Dagger.iscompatible_func, proc, opts, typeof(f)) || return elide_no(E_NO_OWNER_KNOWN)
    for i in 2:length(fargs)
        Base.invokelatest(Dagger.iscompatible_arg, proc, opts, chunktype(Dagger.value(fargs[i]))) || return elide_no(E_NO_OWNER_KNOWN)
        # The scheduler also constrains the task's scope by that of every chunk argument
        val = Dagger.value(fargs[i])
        val isa Chunk && !Dagger.proc_in_scope(proc, val.scope) && return elide_no(E_SCOPE_CONFLICT)
    end
    pinned = Dagger.ExactScope(proc)
    opts._owner_elision.requested_scope = scope
    opts._owner_elision.pinned_scope = pinned
    return true
end

# The scheduler constrains a task's scope by the scope of every chunk argument and fails the task when they
# cannot be satisfied together; a rank that elides the task only needs to know that they can. The result scope is
# `nothing` for every task that gets here (`mpi_task_processor` refuses one), so the chain starts from the compute scope.
# N.B. Computed only for chunk arguments that carry a restriction: `constrain` on the union scope of a whole rank
# costs time proportional to its size, which showed up as +30 us per task at 16 threads when it ran for every task.
function mpi_chunk_scopes_fit(opts::Options, fargs)
    scope = nothing
    for i in 2:length(fargs)
        val = Dagger.value(fargs[i])
        val isa Chunk || continue
        val.scope isa Dagger.AnyScope && continue
        scope === nothing && (scope = @something(opts.compute_scope, opts.scope, Dagger.DefaultScope()))
        scope = Dagger.constrain(scope, val.scope)
        scope isa Dagger.InvalidScope && return false
    end
    return true
end

# Why a task was or was not elided on this rank (read with `Dagger.elision_stats()`), counted where the
# decision is made: root preparation, preplacement or final launch. One atomic
# increment per root submission created while elision is enabled.
const E_ELIDED, E_OWN_TASK, E_NO_OWNER_KNOWN, E_NOT_FAILURE_ONLY, E_SYNCDEPS_OR_RESTORE,
      E_RETURN_TYPE_NOT_CONCRETE, E_FUNCTION_NOT_PLAIN, E_ARGUMENT_NOT_POSITIONAL,
      E_ARGUMENT_PARTICIPATES, E_SCOPE_CONFLICT, E_NOT_APPLICABLE = 1:11
const ELISION_REASONS = (:elided, :own_task, :no_owner_known, :not_failure_only, :syncdeps_or_restore,
                         :return_type_not_concrete, :function_not_plain, :argument_not_positional,
                         :argument_participates, :scope_conflict, :not_applicable)
const ELISION_COUNTS = [Threads.Atomic{Int}(0) for _ in ELISION_REASONS]
elide_no(reason::Int) = (Threads.atomic_add!(ELISION_COUNTS[reason], 1); false)

function Dagger.elision_stats(::MPIAcceleration)
    return NamedTuple{ELISION_REASONS}(ntuple(i -> ELISION_COUNTS[i][], length(ELISION_REASONS)))
end
function Dagger.reset_elision_stats!(::MPIAcceleration)
    foreach(c -> Threads.atomic_xchg!(c, 0), ELISION_COUNTS)
    return
end

function Dagger.elide_task!(accel::MPIAcceleration, spec, task)
    try
        return mpi_elide_task!(accel, spec, task)
    finally
        state = spec.options._owner_elision
        if state isa OwnerElisionState && state.owner < 0
            spec.options._owner_elision = nothing
            task.owner_elision = nothing
        end
    end
end

# A placeholder may use the predicted processor's host space only when the
# actual result cannot introduce another backend. Custom structs and GPU values
# need the normal metadata exchange, even with a concrete declared return type.
mpi_elision_host_type(T) = isconcretetype(T) && T !== Union{} &&
    ((isbitstype(T) && parentmodule(T) in (Core, Base)) ||
     T === String || T === Symbol || T <: Array)

function mpi_elide_task!(accel::MPIAcceleration, spec, task)
    # Placement, ids and failure tags here are those of the world communicator only
    accel.comm == MPI.COMM_WORLD || return elide_no(E_NOT_APPLICABLE)
    opts = spec.options
    T = task.metadata.return_type
    mpi_elision_host_type(T) || return false
    # An explicit scope that permits several ranks stays a scheduler decision.
    mpi_task_scope(opts) === nothing || mpi_scope_processor(opts) !== nothing || return elide_no(E_NO_OWNER_KNOWN)
    # Use the scheduler's registered candidate set and compatibility predicates
    # for every scope, then pin the proven decision. A union's syntactic members
    # alone do not account for disabled/custom/incompatible processors.
    mpi_preplace!(accel, spec, task) || return false
    proc = opts._owner_elision.pinned_scope.processor
    proc === nothing && return false
    proc.innerProc isa ThreadProc || return false
    # Later submissions use this to decide about their own arguments, and `fetch`
    # to stay uniform when the task fails. Only failure-only tasks have an owner.
    mpi_failure_only(opts, proc) || return false
    opts._owner_elision.owner = proc.rank
    task.owner = proc.rank
    local_rank = MPI.Comm_rank(proc.comm)
    proc.rank == local_rank && return elide_no(E_OWN_TASK)
    (opts.syncdeps === nothing || isempty(opts.syncdeps)) || return false
    opts.restore === nothing || return false
    fargs = spec.fargs
    f = Dagger.value(fargs[1])
    (f isa Function || f isa Type) || return elide_no(E_FUNCTION_NOT_PLAIN)
    for i in 2:length(fargs)
        arg = fargs[i]
        Dagger.ispositional(arg) || return elide_no(E_ARGUMENT_NOT_POSITIONAL)
        mpi_arg_participates(Dagger.value(arg), local_rank) && return elide_no(E_ARGUMENT_PARTICIPATES)
    end
    mpi_chunk_scopes_fit(opts, fargs) || return elide_no(E_SCOPE_CONFLICT)
    # The placeholder `execute!` stamps on a non-owner, with the id it would get, on the
    # processor the owner will run it on
    space = memory_space(nothing, proc)::MPIMemorySpace
    # N.B. `execute!` first takes a ref id for the task's tag when the task has no
    # tag option (`to_tag()`), so the result chunk is the second id of its task.
    # The owner builds the real chunk with that id, and every rank must agree on it.
    stub = with(DATADEPS_THUNK_ID => Int64(task.uid)) do
        opts.tag === nothing && take_ref_id!()
        tochunk(nothing, proc, space; type=T, _owner_elision=opts._owner_elision)
    end
    mpi_cleanup_tid(task.uid)
    task.stub = stub
    put!(task.future, stub)
    Threads.atomic_add!(ELISION_COUNTS[E_ELIDED], 1)
    return true
end

function Dagger.skip_tasks!(accel::MPIAcceleration, n::Integer)
    n >= 0 || throw(ArgumentError("cannot skip a negative number of tasks"))
    n == 0 && return nothing
    # Without elision the owner announces every task's result type to ALL ranks, which a rank that never planned the task
    # cannot receive; only failure-only (elided) tasks may be skipped.
    Dagger.ELIDE_FOREIGN_TASKS[] || throw(ArgumentError("`Dagger.skip_tasks!` needs foreign-task elision: call `Dagger.elide_foreign_tasks!(true)` first"))
    CHECK_UNIFORMITY[] && throw(ArgumentError("`Dagger.skip_tasks!` cannot skip collective uniformity checks; disable them first"))
    accel.comm == MPI.COMM_WORLD || throw(ArgumentError("`Dagger.skip_tasks!` is only supported for the world communicator"))
    current_task() === Base.roottask && !Dagger.in_task() ||
        throw(ConcurrencyViolationError("`Dagger.skip_tasks!` requires ordered root submissions"))
    # Validate before initialization too; eager roots use a disjoint local id.
    # Normalize only after bounding n, so every Integer width is accepted and
    # an oversized BigInt cannot overflow either conversion or the counter.
    initialize = Dagger.Sch.EAGER_STATE[] === nothing
    counter = Dagger.ID_COUNTER[]
    remaining = MPI.tag_ub() - counter
    counter > 0 && n <= remaining || throw(ArgumentError("skipped task ids exceed the MPI tag range"))
    count = Int(n)
    initialize && Dagger.Sch.init_eager()
    first_id = Threads.atomic_add!(Dagger.ID_COUNTER, count)
    # Skipped ids are registrations too: no later handle can consume failure
    # notifications for them. Advance the early-delivery watermark and drop
    # only messages at or below it; retain states for existing live handles.
    @lock OWNER_ELISION_LOCK begin
        OWNER_ELISION_REGISTERED[] = max(OWNER_ELISION_REGISTERED[], UInt(first_id + count - 1))
        for tid in keys(OWNER_ELISION_EARLY)
            UInt(tid) <= OWNER_ELISION_REGISTERED[] && delete!(OWNER_ELISION_EARLY, tid)
        end
    end
    return nothing
end

# --- cooperative collectives: barrier, bcast, gather, allgather, scatter, alltoall (and, on top of gather and allgather,
# reduce_to and allreduce in src/acceleration.jl) ---------------------------------------------------------------------
#
# A blocking MPI collective called from the driver parks an OS thread inside MPI. That thread reaches no GC safepoint and
# runs no relay, so a rank can freeze while a peer waits for something the frozen rank should forward. Here every collective
# is posted as a non-blocking request (`MPI_Ibarrier`, `MPI_Ibcast`, `MPI_Igather(v)`, `MPI_Iallgather(v)`, `MPI_Iscatter(v)`,
# `MPI_Ialltoall(v)`) and waited for with `MPI.Test` and `yield`, like every other MPI wait in this file (`coll_run`). MPI.jl
# wraps only some of these, so the low-level `MPI.API` calls are used. Values travel serialized (for an array of bits
# elements that is a small header and the raw bytes), so every contribution has its own size: the sizes are exchanged first,
# then the bytes with the `v` variant of the collective.
#
# A contribution that cannot be serialized (or is too large for MPI's `Cint` counts) must not make one rank leave the
# collective while the others wait in it. It is sent as an error contribution instead, and the ranks that receive it throw.
#
# MPI requires the processes of a communicator to start their collectives in the same order. Collectives on different
# communicators may be in flight at the same time (for example one `MPI.Comm_dup` per task that communicates).

const COLL_OK = 0x00
const COLL_ERR = 0x01

# One contribution is at most this many bytes, so that `P` of them still fit one `Cint` count in a gather or scatter.
coll_limit(comm::MPI.Comm) = typemax(Cint) ÷ max(1, MPI.Comm_size(comm))

function coll_error_blob(msg::String, limit::Integer)
    # Error contributions share the same Cint count budget as successful
    # values. Raw UTF-8 text has no serialization overhead and permits even
    # a one-byte, flag-only frame. Keep any truncation on a character boundary.
    @assert limit >= 1
    n = min(ncodeunits(msg), limit - 1)
    n < ncodeunits(msg) && (n = thisind(msg, n + 1) - 1)
    blob = Vector{UInt8}(undef, n + 1)
    blob[1] = COLL_ERR
    copyto!(blob, 2, codeunits(msg), 1, n)
    return blob
end

# User exceptions can have throwing showerror methods. Failure framing must
# survive their rendering so every peer still enters the collective.
function coll_error_message(err)
    try
        return sprint(showerror, err)
    catch
        return "a contribution could not be sent (its error could not be displayed)"
    end
end

function coll_encode(x, limit::Integer)
    io = IOBuffer()
    try
        write(io, COLL_OK)
        Serialization.serialize(io, x)
        io.size <= limit || error("a contribution of $(io.size) bytes exceeds the limit of $limit bytes (2 GiB divided by the number of ranks)")
    catch err
        err isa InterruptException && rethrow()
        return coll_error_blob(coll_error_message(err), limit)
    end
    return take!(io)
end

function coll_decode(blob::AbstractVector{UInt8}, from_rank::Integer)
    io = IOBuffer(blob)
    flag = read(io, UInt8)
    if flag == COLL_ERR
        message = String(read(io))
        isempty(message) && (message = "serialization failed")
        error("collective failed, the contribution of rank $from_rank could not be sent: $message")
    end
    flag == COLL_OK || error("collective failed: invalid contribution flag from rank $from_rank")
    return Serialization.deserialize(io)
end

coll_wait(req, comm::MPI.Comm, name::String) =
    __wait_for_request(req, comm, MPI.Comm_rank(comm), -1, UInt32(0), name, "collective")

# Post one non-blocking collective with `post(req)`, keep every buffer it uses alive, wait for it cooperatively.
function coll_run(post, comm::MPI.Comm, name::String, keep...)
    req = MPI.Request()
    GC.@preserve keep begin
        post(req)
        MPI.setbuffer!(req, keep)
        coll_wait(req, comm, name)
    end
    return nothing
end

function coll_check_root(comm::MPI.Comm, root::Integer)
    0 <= root < MPI.Comm_size(comm) || throw(ArgumentError("root $root is not a rank of a communicator of size $(MPI.Comm_size(comm))"))
    return Cint(root)
end

function coll_split(recv::Vector{UInt8}, counts::Vector{Cint})
    blocks = Vector{Vector{UInt8}}(undef, length(counts))
    off = 0
    for r in eachindex(counts)
        n = Int(counts[r])
        blocks[r] = recv[off+1:off+n]
        off += n
    end
    return blocks
end

function coll_bcast_bytes(comm::MPI.Comm, root::Cint, blob::Union{Nothing,Vector{UInt8}})
    MPI.Comm_size(comm) == 1 && return blob::Vector{UInt8}
    isroot = MPI.Comm_rank(comm) == root
    nref = Ref(Cint(isroot ? length(blob::Vector{UInt8}) : 0))
    nbuf = MPI.Buffer(nref)
    coll_run(comm, "bcast", nbuf, nref) do req
        MPI.API.MPI_Ibcast(nbuf.data, nbuf.count, nbuf.datatype, root, comm, req)
    end
    data = isroot ? blob::Vector{UInt8} : Vector{UInt8}(undef, Int(nref[]))
    dbuf = MPI.Buffer(data)
    coll_run(comm, "bcast", dbuf, data) do req
        MPI.API.MPI_Ibcast(dbuf.data, dbuf.count, dbuf.datatype, root, comm, req)
    end
    return data
end

# The sizes of all contributions on the root (everywhere when `all`), by `MPI_Igather` / `MPI_Iallgather`; and then the bytes
# by the matching `v` variant. Returns one `Vector{UInt8}` per rank on a receiving rank, `nothing` elsewhere.
function coll_gather_bytes(comm::MPI.Comm, root::Cint, mine::Vector{UInt8}, all::Bool)
    sz = MPI.Comm_size(comm)
    sz == 1 && return Vector{UInt8}[mine]
    recving = all || MPI.Comm_rank(comm) == root
    name = all ? "allgather" : "gather"
    counts = Vector{Cint}(undef, recving ? sz : 0)
    sref = Ref(Cint(length(mine)))
    sbuf = MPI.Buffer(sref)
    if recving
        rbuf = MPI.UBuffer(counts, 1)
        coll_run(comm, name, sbuf, rbuf, sref, counts) do req
            if all
                MPI.API.MPI_Iallgather(sbuf.data, sbuf.count, sbuf.datatype, rbuf.data, rbuf.count, rbuf.datatype, comm, req)
            else
                MPI.API.MPI_Igather(sbuf.data, sbuf.count, sbuf.datatype, rbuf.data, rbuf.count, rbuf.datatype, root, comm, req)
            end
        end
    else
        coll_run(comm, name, sbuf, sref) do req
            MPI.API.MPI_Igather(sbuf.data, sbuf.count, sbuf.datatype, C_NULL, Cint(0), sbuf.datatype, root, comm, req)
        end
    end
    sbuf2 = MPI.Buffer(mine)
    if recving
        recv = Vector{UInt8}(undef, sum(counts; init=0))
        vbuf = MPI.VBuffer(recv, counts)
        coll_run(comm, name, sbuf2, vbuf, mine, recv, counts) do req
            if all
                MPI.API.MPI_Iallgatherv(sbuf2.data, sbuf2.count, sbuf2.datatype, vbuf.data, vbuf.counts, vbuf.displs, vbuf.datatype, comm, req)
            else
                MPI.API.MPI_Igatherv(sbuf2.data, sbuf2.count, sbuf2.datatype, vbuf.data, vbuf.counts, vbuf.displs, vbuf.datatype, root, comm, req)
            end
        end
        return coll_split(recv, counts)
    end
    coll_run(comm, name, sbuf2, mine) do req
        MPI.API.MPI_Igatherv(sbuf2.data, sbuf2.count, sbuf2.datatype, C_NULL, C_NULL, C_NULL, sbuf2.datatype, root, comm, req)
    end
    return nothing
end

# Root sends one blob to every rank (`blobs` has one per rank, only read on the root); every rank returns its own.
function coll_scatter_bytes(comm::MPI.Comm, root::Cint, blobs::Union{Nothing,Vector{Vector{UInt8}}})
    sz = MPI.Comm_size(comm)
    sz == 1 && return (blobs::Vector{Vector{UInt8}})[1]
    isroot = MPI.Comm_rank(comm) == root
    sizes = isroot ? Cint[length(b) for b in blobs::Vector{Vector{UInt8}}] : Cint[]
    nref = Ref(Cint(0))
    nbuf = MPI.Buffer(nref)
    if isroot
        ubuf = MPI.UBuffer(sizes, 1)
        coll_run(comm, "scatter", nbuf, ubuf, nref, sizes) do req
            MPI.API.MPI_Iscatter(ubuf.data, ubuf.count, ubuf.datatype, nbuf.data, nbuf.count, nbuf.datatype, root, comm, req)
        end
    else
        coll_run(comm, "scatter", nbuf, nref) do req
            MPI.API.MPI_Iscatter(C_NULL, Cint(0), nbuf.datatype, nbuf.data, nbuf.count, nbuf.datatype, root, comm, req)
        end
    end
    mine = Vector{UInt8}(undef, Int(nref[]))
    mbuf = MPI.Buffer(mine)
    if isroot
        all = reduce(vcat, blobs::Vector{Vector{UInt8}})
        vbuf = MPI.VBuffer(all, sizes)
        coll_run(comm, "scatter", mbuf, vbuf, mine, all, sizes) do req
            MPI.API.MPI_Iscatterv(vbuf.data, vbuf.counts, vbuf.displs, vbuf.datatype, mbuf.data, mbuf.count, mbuf.datatype, root, comm, req)
        end
    else
        coll_run(comm, "scatter", mbuf, mine) do req
            MPI.API.MPI_Iscatterv(C_NULL, C_NULL, C_NULL, mbuf.datatype, mbuf.data, mbuf.count, mbuf.datatype, root, comm, req)
        end
    end
    return mine
end

# Every rank sends one blob to every rank (`blobs[r]` goes to rank r-1) and returns the blobs it received, by source rank.
function coll_alltoall_bytes(comm::MPI.Comm, blobs::Vector{Vector{UInt8}})
    sz = MPI.Comm_size(comm)
    sz == 1 && return blobs
    scounts = Cint[length(b) for b in blobs]
    rcounts = Vector{Cint}(undef, sz)
    sbuf = MPI.UBuffer(scounts, 1)
    rbuf = MPI.UBuffer(rcounts, 1)
    coll_run(comm, "alltoall", sbuf, rbuf, scounts, rcounts) do req
        MPI.API.MPI_Ialltoall(sbuf.data, sbuf.count, sbuf.datatype, rbuf.data, rbuf.count, rbuf.datatype, comm, req)
    end
    all = reduce(vcat, blobs)
    recv = Vector{UInt8}(undef, sum(rcounts; init=0))
    svb = MPI.VBuffer(all, scounts)
    rvb = MPI.VBuffer(recv, rcounts)
    coll_run(comm, "alltoall", svb, rvb, all, recv, scounts, rcounts) do req
        MPI.API.MPI_Ialltoallv(svb.data, svb.counts, svb.displs, svb.datatype, rvb.data, rvb.counts, rvb.displs, rvb.datatype, comm, req)
    end
    return coll_split(recv, rcounts)
end

# Allgather has a second implementation, hand-written dissemination rounds, because for small contributions it measured
# faster than the library's collective, and the crossover depends on the MPI implementation:
#
# * Rounds (default): before a round a rank holds the contributions of the `have` ranks that follow it (cyclically), itself
#   first. In the round it sends its first `min(have, P - j*have)` blocks to the rank j*have below it and receives as many
#   from the rank j*have above it, for j = 1..k, so it holds (k+1)*have blocks afterwards: ceil(log_(k+1) P) rounds for any
#   P. All sends of a round are posted, then all receives are waited for. Messages of a round come from distinct sources,
#   and messages from one source arrive in order, so a single tag serves every round and every call.
# * Native: `MPI_Iallgather` / `MPI_Iallgatherv` (`coll_gather_bytes`).
#
# Measured on our cluster with Open MPI (slowest rank, ms, exchange only): about 3-10 KB per rank at 26-104 ranks, the rounds
# were about twice as fast (20 against 40 ms at 104 ranks, 15 against 24 ms at 52); at 4 KB per rank and 24 / 48 / 96 ranks
# rounds 5.0 / 6.3 / 19 against native 7.8 / 11 / 20; at 16 KB 7.5 / 22 / 121 against 14 / 18 / 39; from about 16 KB per rank
# the native one wins (64 KB: 34 / 43 / 258 against 17 / 28 / 171). On MPICH on a laptop the rounds were about twice as
# fast at 4 KB with 4 and 8 ranks, on Open MPI on the same machine native was faster (41 / 96 us against 105 / 274 us). None
# of this was re-measured on other systems. The size of a contribution differs between ranks, so it cannot choose the
# algorithm per call: the choice is a scoped value that every rank must set alike, and so is the fanout.

"Use the library's non-blocking allgather instead of the hand-written rounds in `Dagger.allgather`. Set it alike on every rank (with `with`)."
const MPI_ALLGATHER_NATIVE = ScopedValue(false)
"Number of partners per round of the hand-written allgather (3 rounds instead of 7 for 96 ranks at 4). Set it alike on every rank."
const MPI_ALLGATHER_FANOUT = ScopedValue(4)

# A tag of its own: `compare_all_mpi_tag()` carries the uniformity checks, which may run while a collective does.
allgather_rounds_tag() = UInt32(MPI.tag_ub()) - UInt32(1)

function coll_allgather_rounds(comm::MPI.Comm, mine::Vector{UInt8})
    rank = MPI.Comm_rank(comm); sz = MPI.Comm_size(comm)
    blocks = Vector{Vector{UInt8}}(undef, sz)
    blocks[rank + 1] = mine
    sz == 1 && return blocks
    tag = allgather_rounds_tag()
    k = clamp(MPI_ALLGATHER_FANOUT[], 1, sz - 1)
    have = 1
    while have < sz
        # Only partners with a nonempty contribution participate. This bounds
        # every j*have below sz, even for a typemax(Int) requested fanout.
        partners = min(k, (sz - 1) ÷ have)
        sreqs = Tuple{MPI.Request,Int}[]
        for j in 1:partners
            cnt = min(have, sz - j * have)
            cnt <= 0 && break
            out = Vector{Vector{UInt8}}(undef, cnt)
            for m in 0:cnt-1
                out[m + 1] = blocks[mod(rank + m, sz) + 1]
            end
            to = mod(rank - j * have, sz)
            push!(sreqs, (MPI.isend(out, comm; dest=to, tag), to))
        end
        for j in 1:partners
            cnt = min(have, sz - j * have)
            cnt <= 0 && break
            from = mod(rank + j * have, sz)
            got = recv_yield(comm, from, tag)::Vector{Vector{UInt8}}
            for m in 1:cnt
                blocks[mod(rank + j * have + m - 1, sz) + 1] = got[m]
            end
        end
        for (req, to) in sreqs
            __wait_for_request(req, comm, rank, to, tag, "allgather", "send")
        end
        have += min(have * partners, sz - have)
    end
    return blocks
end

coll_allgather_bytes(comm::MPI.Comm, mine::Vector{UInt8}) =
    MPI_ALLGATHER_NATIVE[] ? coll_gather_bytes(comm, Cint(0), mine, true) : coll_allgather_rounds(comm, mine)

function Dagger.barrier(accel::MPIAcceleration; comm::MPI.Comm=accel.comm)
    MPI.Comm_size(comm) == 1 && return nothing
    coll_wait(MPI.Ibarrier(comm), comm, "barrier")
    return nothing
end

function Dagger.bcast(accel::MPIAcceleration, x; root::Integer=0, comm::MPI.Comm=accel.comm)
    r = coll_check_root(comm, root)
    isroot = MPI.Comm_rank(comm) == r
    blob = coll_bcast_bytes(comm, r, isroot ? coll_encode(x, coll_limit(comm)) : nothing)
    return coll_decode(blob, r)
end

function Dagger.allgather(accel::MPIAcceleration, x; comm::MPI.Comm=accel.comm)
    blocks = coll_allgather_bytes(comm, coll_encode(x, coll_limit(comm)))::Vector{Vector{UInt8}}
    return Any[coll_decode(b, r - 1) for (r, b) in enumerate(blocks)]
end

function Dagger.gather(accel::MPIAcceleration, x; root::Integer=0, comm::MPI.Comm=accel.comm)
    r = coll_check_root(comm, root)
    mine = coll_encode(x, coll_limit(comm))
    blocks = coll_gather_bytes(comm, r, mine, false)
    if blocks === nothing
        # a contributor learns of its own failure too; the root throws when it decodes the error contribution
        mine[1] == COLL_OK || coll_decode(mine, MPI.Comm_rank(comm))
        return nothing
    end
    return Any[coll_decode(b, i - 1) for (i, b) in enumerate(blocks)]
end

# The task form of allgather: every rank contributes the results of the tasks it owns, so nothing is moved to a single rank first.
function Dagger.allgather_tasks(accel::MPIAcceleration, tasks::AbstractVector)
    comm = accel.comm
    rank = MPI.Comm_rank(comm)
    # Read raw results without moving/unwrapping them or taking reference IDs.
    # DTask's fetch guard also rejects an unlaunched bulk task before waiting.
    mine = Tuple{Int,Bool,Any}[]
    for (i, t) in enumerate(tasks)
        try
            raw = fetch(t; raw=true, uniform=false)
            raw isa Chunk && raw.handle isa MPIRef ||
                error("Dagger.allgather_tasks needs tasks whose results are MPI chunks, got $(typeof(raw))")
            h = raw.handle
            h.comm == comm || error("Dagger.allgather_tasks: a task belongs to another communicator than the current one")
            h.rank == rank && push!(mine, (i, false, poolget(h; uniform=false)))
        catch err
            err isa InterruptException && rethrow()
            push!(mine, (i, true, CapturedException(err, catch_backtrace())))
        end
    end
    values = Vector{Any}(undef, length(tasks))
    filled = fill(false, length(tasks))
    failure = nothing
    for part in Dagger.allgather(accel, mine; comm), (i, failed, v) in part
        if failed
            (failure === nothing || i < failure[1]) && (failure = (i, v))
        else
            values[i] = v; filled[i] = true
        end
    end
    failure === nothing || throw(failure[2])
    all(filled) || error("Dagger.allgather_tasks: no process owned the result of task $(findfirst(!, filled))")
    return values
end

# One blob per rank from a vector with one element per rank; a wrong length or an element that cannot be sent becomes an
# error blob for every rank, so that nobody is left waiting.
function coll_encode_each(xs, comm::MPI.Comm, what::String)
    sz = MPI.Comm_size(comm)
    limit = coll_limit(comm)
    try
        n = length(xs)
        n == sz || throw(ArgumentError("$what needs one element per rank ($sz), got $n"))
        blobs = Vector{Vector{UInt8}}(undef, sz)
        for i in 1:sz
            blobs[i] = coll_encode(xs[i], limit)
            if blobs[i][1] != COLL_OK
                return fill(blobs[i], sz)
            end
        end
        return blobs
    catch err
        err isa InterruptException && rethrow()
        return fill(coll_error_blob(coll_error_message(err), limit), sz)
    end
end

function Dagger.scatter(accel::MPIAcceleration, xs; root::Integer=0, comm::MPI.Comm=accel.comm)
    r = coll_check_root(comm, root)
    isroot = MPI.Comm_rank(comm) == r
    blob = coll_scatter_bytes(comm, r, isroot ? coll_encode_each(xs, comm, "scatter") : nothing)
    return coll_decode(blob, r)
end

function Dagger.alltoall(accel::MPIAcceleration, xs; comm::MPI.Comm=accel.comm)
    blocks = coll_alltoall_bytes(comm, coll_encode_each(xs, comm, "alltoall"))
    return Any[coll_decode(b, r - 1) for (r, b) in enumerate(blocks)]
end

# --- Rank-local task graphs: a graph on a communicator of size one --------------------
#
# Under `with_rank_local` the current acceleration is an `MPIAcceleration` over
# `MPI.COMM_SELF`. Everything a communicator has to keep in agreement across its ranks is
# trivially in agreement (one rank), so no other rank plans, places or waits for these tasks
# and the world's uniform ids and tags cannot be shifted by differing numbers of local tasks.
# The tasks are ordinary MPI tasks: MPI processors of this rank (placement by the cached
# deterministic order, no cost estimate), MPI chunks, the MPI execution protocol with size one.

# Task ids of a rank-local graph live above the tag range, so they can never become a tag
# that a task of the world could receive: ids of the world stay below `MPI.tag_ub()`, which is at most
# 2^31 - 1 (a tag is a C `int`), and the ids of a rank-local graph start at 2^31.
const MPI_LOCAL_ID_BASE = 1 << 31
const MPI_LOCAL_ID_COUNTER = Threads.Atomic{Int}(MPI_LOCAL_ID_BASE)


function Dagger.eager_next_id(accel::MPIAcceleration)
    accel.comm == MPI.COMM_WORLD && return Dagger.eager_next_id()
    if accel.comm != MPI.COMM_SELF
        g = @lock MPI_GROUPS get(MPI_GROUPS.payload, accel.comm, nothing)
        g === nothing && error("Task ids of a group graph need the group to be registered (`Dagger.with_group`)")
        c = Threads.atomic_add!(g.counter, 1)
        # Only the low 22 bits reach the wire. Stop before those tags repeat, and keep
        # the communicator's top two tags reserved for agreement and group exchange.
        limit = g.counter_limit
        c < limit || error("A group graph has used up its task ids ($limit); free it with `Dagger.free_group!` and start a new one")
        return UInt64(MPI_GROUP_ID_BASE + (g.index << 24) + c)
    end
    return UInt64(Threads.atomic_add!(MPI_LOCAL_ID_COUNTER, 1))
end

const MPI_RANK_LOCAL_ACCELERATION = Ref{Union{MPIAcceleration,Nothing}}(nothing)
const MPI_RANK_LOCAL_LOCK = ReentrantLock()

# The one-rank communicator is registered once, lazily: its processors join the scheduler's
# list (the world's processors are filtered out for it by `accel_matches_proc`).
function mpi_rank_local_acceleration()
    lock(MPI_RANK_LOCAL_LOCK) do
        accel = MPI_RANK_LOCAL_ACCELERATION[]
        accel !== nothing && return accel
        MPI.Initialized() || error("Rank-local task graphs need MPI: call `Dagger.accelerate!(:mpi)` first")
        MPI.tag_ub() >= MPI_LOCAL_TAG_MASK ||
            error("Rank-local task graphs need an MPI implementation whose tag limit is at least $MPI_LOCAL_TAG_MASK (it is $(MPI.tag_ub()))")
        comm = MPI.COMM_SELF
        ensure_children!(comm)
        lock(MPI_NODE_UUIDS) do node_maps
            node_maps[comm] = [system_uuid().value]
        end
        lock(MPI_INITIALIZED_COMMS) do comms
            push!(comms, comm)
        end
        ctx = Dagger.Sch.eager_context()
        lock(ctx) do
            push!(ctx.procs, MPIOSProc(comm, 0))
            unique!(ctx.procs)
        end
        accel = MPIAcceleration(comm)
        MPI_RANK_LOCAL_ACCELERATION[] = accel
        return accel
    end
end

Dagger.with_rank_local(f) = Dagger.with_acceleration(f, mpi_rank_local_acceleration())

# --- Location transparency of rank scopes ----------------------------------------------------------------------------------
# `Dagger.scope(mpi_rank=r)` is a union of `ExactScope`s of the WORLD processors of rank r. Inside a rank-local graph (comm
# COMM_SELF, which only knows its own processors) a scope that names this rank's world processors must mean the same processors
# of that graph. The scheduler asks `localize_scope` before it matches the scope; the common cases (a graph that is not the
# rank-local one) return at the first test.
const MPI_LOCAL_PROC_MAP = LockedObject(Dict{MPI.Comm,Dict{Any,Any}}())
function mpi_local_proc_map(comm::MPI.Comm)
    lock(MPI_LOCAL_PROC_MAP) do maps
        get!(maps, comm) do
            m = Dict{Any,Any}()
            for p in Dagger.get_processors(MPIOSProc(comm, MPI.Comm_rank(comm)))
                p isa MPIProcessor && (m[p.innerProc] = p)
            end
            m
        end
    end
end
mpi_localize_scope(accel::MPIAcceleration, s::Dagger.AbstractScope) = s
function mpi_localize_scope(accel::MPIAcceleration, s::Dagger.ExactScope)
    p = s.processor
    (p isa MPIProcessor && p.comm == MPI.COMM_WORLD && p.rank == MPI.Comm_rank(MPI.COMM_WORLD)) || return s
    lp = get(mpi_local_proc_map(accel.comm), p.innerProc, nothing)
    return lp === nothing ? s : Dagger.ExactScope(lp)
end
function mpi_localize_scope(accel::MPIAcceleration, s::MPIProcessScope)
    (s.comm == MPI.COMM_WORLD && s.rank == MPI.Comm_rank(MPI.COMM_WORLD)) ? MPIProcessScope(accel.comm, MPI.Comm_rank(accel.comm)) : s
end
function mpi_localize_scope(accel::MPIAcceleration, s::Dagger.UnionScope)
    mine = Dagger.AbstractScope[]
    changed = false
    for m in s.scopes
        l = mpi_localize_scope(accel, m)
        if l !== m
            changed = true; push!(mine, l)
        elseif !(m isa Dagger.ExactScope && m.processor isa MPIProcessor && m.processor.comm == MPI.COMM_WORLD)
            push!(mine, m)
        end   # else: a world processor of another rank, which this graph cannot run
    end
    # members of other ranks stay out: a union over several ranks keeps what this graph can run
    return changed ? Dagger.UnionScope(mine) : s
end
function mpi_localize_scope(accel::MPIAcceleration, s::Dagger.TaintScope)
    inner = mpi_localize_scope(accel, s.scope)
    return inner === s.scope ? s : Dagger.TaintScope(inner, s.taints)
end
function Dagger.localize_scope(accel::MPIAcceleration, scope::Dagger.AbstractScope)
    accel.comm == MPI.COMM_SELF || return scope
    return mpi_localize_scope(accel, scope)
end

# --- Group graphs: a graph on a communicator of k ranks --------------------------------
#
# The one-rank communicator generalized: a task graph that only the members of a communicator plan
# and run (every member runs the same program inside `with_group`, as under the world), with its
# own id counter, its own processors and its own message space. Ranks outside the group never see
# its tasks, so planning per rank does not depend on how many ranks there are in total. What the
# group needs from the application: a communicator (`MPI.Comm_create_group` over the members, or
# `Comm_split`), and the rule that data crosses between groups only where one process is a member
# of both and owns the chunk (the owner reads it in place), as for the one-rank case.

struct MPIGroupState
    index::Int                        # unique across all groups of the job (see `mpi_group_acceleration`)
    counter::Threads.Atomic{Int}      # task ids of this group: MPI_GROUP_ID_BASE + (index << 24) + counter
    accel::MPIAcceleration
    counter_limit::Int                # exclusive bound, including reserved MPI tags
end
const MPI_GROUP_COUNTER_LIMIT = 1 << 22
const MPI_GROUPS = LockedObject(Dict{MPI.Comm,MPIGroupState}())
const MPI_NEXT_GROUP_CANDIDATE = Threads.Atomic{Int}(1)
mpi_is_group(comm::MPI.Comm) = lock(MPI_GROUPS) do groups
    haskey(groups, comm)
end

# Every member's `vals`, in rank order: an allgather by point-to-point messages that waits cooperatively (a blocking
# `MPI.Allgather` would park the thread of the broadcast relay of the world, which other ranks may be waiting for).
# Small values only: every member sends to every other.
function mpi_group_exchange(comm::MPI.Comm, vals::Vector{UInt128})
    n = MPI.Comm_size(comm)
    me = MPI.Comm_rank(comm)
    tag = Int(MPI.tag_ub()) - 1
    out = [Vector{UInt128}(undef, length(vals)) for _ in 1:n]
    out[me+1] .= vals
    reqs = MPI.Request[]
    for r in 0:n-1
        r == me && continue
        push!(reqs, MPI.Irecv!(out[r+1], comm; source=r, tag=tag))
        push!(reqs, MPI.Isend(vals, comm; dest=r, tag=tag))
    end
    for (i, req) in enumerate(reqs)
        __wait_for_request(req, comm, me, -1, tag, "group_exchange", "wait")
    end
    return out
end

# Collective over the members of `comm` the first time it is used. The group index that makes the task
# ids of two groups distinct in a process that is a member of both is chosen without any coordination
# between groups: every process reserves a candidate (unique across the job: counter * world size +
# world rank) and the members take the largest one, which is some member's reservation and so
# belongs to this group alone.
function mpi_group_acceleration(comm::MPI.Comm)
    comm == MPI.COMM_WORLD && return MPIAcceleration(comm)
    comm == MPI.COMM_SELF && return mpi_rank_local_acceleration()
    st = lock(MPI_GROUPS) do groups
        get(groups, comm, nothing)
    end
    st !== nothing && return st.accel
    MPI.Initialized() || error("Group graphs need MPI: call `Dagger.accelerate!(:mpi)` first")
    MPI.tag_ub() >= MPI_LOCAL_TAG_MASK ||
        error("Group graphs need an MPI implementation whose tag limit is at least $MPI_LOCAL_TAG_MASK (it is $(MPI.tag_ub()))")
    world = MPI.COMM_WORLD
    candidate = Threads.atomic_add!(MPI_NEXT_GROUP_CANDIDATE, 1) * MPI.Comm_size(world) + MPI.Comm_rank(world)
    # One exchange gives the index (largest candidate) and the node map
    exchanged = mpi_group_exchange(comm, UInt128[UInt128(candidate), system_uuid().value])
    index = Int(maximum(first, exchanged))
    accel = MPIAcceleration(comm)
    mpi_initialize_group!(accel, UInt128[e[2] for e in exchanged])
    lock(MPI_GROUPS) do groups
        groups[comm] = MPIGroupState(index, Threads.Atomic{Int}(1), accel,
                                     min(MPI_GROUP_COUNTER_LIMIT, Int(MPI.tag_ub()) - 1))
    end
    return accel
end

# The acceleration of a group that is already registered; never creates one (that is collective).
# A fetch of a chunk of a group that was freed must fail, not silently register the group again.
function mpi_registered_group_acceleration(comm::MPI.Comm)
    comm == MPI.COMM_SELF && return mpi_rank_local_acceleration()
    st = lock(MPI_GROUPS) do groups
        get(groups, comm, nothing)
    end
    st === nothing && error("The group graph of this chunk is not registered: it was freed with `Dagger.free_group!` or never used with `Dagger.with_group`")
    return st.accel
end

# `initialize_acceleration!` for a communicator that is not the world: the same node map, broadcast
# relay and processors, without the global side effects (the default RNGs of the members stay as they are)
function mpi_initialize_group!(a::MPIAcceleration, node_uuids::Vector{UInt128})
    lock(MPI_INITIALIZED_COMMS) do comms
        push!(comms, a.comm)
    end
    lock(MPI_NODE_UUIDS) do node_maps
        node_maps[a.comm] = node_uuids
    end
    start_bcast_relay!(a.comm; cooperative=true)
    ctx = Dagger.Sch.eager_context()
    lock(ctx) do
        for i in 0:(MPI.Comm_size(a.comm)-1)
            push!(ctx.procs, MPIOSProc(a.comm, i))
        end
        unique!(ctx.procs)
    end
    return
end

Dagger.with_group(f, comm::MPI.Comm) = Dagger.with_acceleration(f, mpi_group_acceleration(comm))

# Collective over the members, which must have finished the tasks of the group. Stops the broadcast relay and
# frees the communicator it duplicated. The communicator itself stays the caller's to free, and only after this.
function Dagger.free_group!(comm::MPI.Comm)
    lock(MPI_GROUPS) do groups
        haskey(groups, comm)
    end || return
    # Nobody may still be sending to a member's relay: wait for every member to get here, cooperatively
    # (a blocking barrier parks the thread the broadcast relay needs)
    req = MPI.Ibarrier(comm)
    __wait_for_request(req, comm, MPI.Comm_rank(comm), -1, 0, "free_group", "barrier")
    lock(MPI_GROUPS) do groups
        delete!(groups, comm)
    end
    bcomm = lock(BCAST_STATES) do states
        s = get(states, comm, nothing)
        s === nothing ? nothing : s.bcast_comm
    end
    stop_bcast_relay!(comm)
    bcomm === nothing || MPI.free(bcomm)
    lock(MPI_INITIALIZED_COMMS) do comms
        delete!(comms, comm)
    end
    lock(MPI_NODE_UUIDS) do node_maps
        delete!(node_maps, comm)
    end
    ctx = Dagger.Sch.eager_context()
    lock(ctx) do
        filter!(p -> !(p isa MPIOSProc && p.comm == comm), ctx.procs)
    end
    # Handles of freed communicators are reused: nothing keyed by this one may outlive it
    @lock MPI_PROC_CACHE_LOCK begin
        delete!(MPIClusterProcChildren, comm)
        invalidate_uniform_cache!(comm)
    end
    return
end

# Handoff metadata must come from each owner, including its concrete value type.
# Encode communicator-bearing scopes separately: MPI handles are process-local and must
# be reconstructed using the destination communicator on every receiving rank.
mpi_handoff_scope(s::Dagger.AbstractScope) = (:scope, s)
function mpi_handoff_scope(s::Dagger.ExactScope)
    p = s.processor
    return p isa MPIProcessor && p.comm == MPI.COMM_SELF ? (:exact, p.innerProc) : (:scope, s)
end
mpi_handoff_scope(s::MPIProcessScope) = s.comm == MPI.COMM_SELF ? (:process,) : (:scope, s)
mpi_handoff_scope(s::Dagger.UnionScope) = (:union, map(mpi_handoff_scope, s.scopes))
mpi_handoff_scope(s::Dagger.TaintScope) = (:taint, mpi_handoff_scope(s.scope), s.taints)
function mpi_handoff_scope(meta::Tuple, comm::MPI.Comm, rank::Int)
    kind = meta[1]
    kind === :exact && return Dagger.ExactScope(MPIProcessor(meta[2], comm, rank))
    kind === :process && return MPIProcessScope(comm, rank)
    kind === :union && return Dagger.UnionScope(map(s -> mpi_handoff_scope(s, comm, rank), meta[2]))
    kind === :taint && return Dagger.TaintScope(mpi_handoff_scope(meta[2], comm, rank), meta[3])
    return meta[2]
end

function mpi_handoff_metadata(c, ::Type{T}) where {T}
    c isa Chunk && c.handle isa MPIRef &&
        c.handle.comm == MPI.COMM_SELF && c.handle.rank == 0 && c.handle.innerRef !== nothing &&
        c.processor isa MPIProcessor && c.processor.comm == MPI.COMM_SELF && c.processor.rank == 0 &&
        c.space isa MPIMemorySpace && c.space.comm == MPI.COMM_SELF && c.space.rank == 0 ||
        error("`per_rank`/`per_group` expects a task or chunk owned by the rank-local graph")
    value = poolget(c.handle.innerRef)
    value isa T || error("`per_rank`/`per_group` was told the result type $T, but the rank-local value has type $(typeof(value))")
    return (:ok, typeof(value), c.domain, c.processor.innerProc, c.space.innerSpace,
            mpi_handoff_scope(c.scope), c.handle.size)
end

function mpi_handoff_chunk(meta, inner_ref, id::MPIRefID, comm::MPI.Comm, rank::Int)
    _, T, domain, inner_proc, inner_space, scope_meta, size = meta
    ref = MPIRef(comm, rank, size, inner_ref, id)
    proc = MPIProcessor(inner_proc, comm, rank)
    space = MPIMemorySpace(inner_space, comm, rank)
    scope = mpi_handoff_scope(scope_meta, comm, rank)
    return Chunk{T,typeof(ref),typeof(proc),typeof(scope),typeof(space)}(T, domain, ref, proc, scope, space)
end

# Every producer reports a status, even if its function, result validation or metadata
# serialization failed. Drain every report before throwing so all ranks leave the handoff
# together, with the same error, rather than letting peers resume shared planning.
function mpi_handoff(f, ::Type{T}, comm::MPI.Comm, ids) where {T}
    me, P = MPI.Comm_rank(comm), MPI.Comm_size(comm)
    local_chunk = nothing
    packet = try
        local_chunk = Dagger.with_rank_local() do
            r = f()
            r isa Chunk ? r : fetch(r isa Dagger.DTask ? r : Dagger.@spawn(identity(r)); raw=true)
        end
        metadata = mpi_handoff_metadata(local_chunk, T)
        bcast_serialize(metadata) # Fail locally before entering the exchange if metadata cannot travel.
        metadata
    catch err
        message = try
            sprint(showerror, CapturedException(err, catch_backtrace()))
        catch
            "Producer exception could not be displayed"
        end
        (:error, message)
    end
    packets = Vector{Any}(undef, P)
    for r in 0:P-1
        packets[r+1] = bcast_yield(comm, r, to_tag(ids[r+1]), r == me ? packet : nothing)
    end
    for r in 0:P-1
        meta = packets[r+1]
        meta[1] === :error && error("MPI handoff producer rank $r failed: $(meta[2])")
    end
    return [mpi_handoff_chunk(packets[r+1], r == me ? local_chunk.handle.innerRef : nothing,
                              ids[r+1], comm, r) for r in 0:P-1]
end

function Dagger.per_group(f, comm::MPI.Comm, ::Type{T}) where {T}
    ids = Dagger.with_group(comm) do
        [take_ref_id!() for _ in 1:MPI.Comm_size(comm)]
    end
    return mpi_handoff(f, T, comm, ids)
end
Dagger.per_rank(f, ::Type{T}) where {T} = Dagger.per_group(f, MPI.COMM_WORLD, T)

# A Datadeps input already owned by this physical rank is the same storage in
# SELF's graph. Keep the DRef alive, but give the planning handle graph-local
# processors, spaces and IDs; no payload fetch, collective or copy is needed.
function Dagger.localize_datadeps_arg(accel::MPIAcceleration, c::Chunk)
    accel.comm == MPI.COMM_SELF || return c
    ref = c.handle
    ref isa MPIRef && ref.comm != accel.comm || return c
    ref.rank == MPI.Comm_rank(ref.comm) && ref.innerRef !== nothing ||
        throw(ArgumentError("rank-local Datadeps requires a locally owned input Chunk"))
    proc = MPIProcessor(c.processor.innerProc, accel.comm, 0)
    space = MPIMemorySpace(c.space.innerSpace, accel.comm, 0)
    scope = Dagger.localize_scope(accel, c.scope)
    local_ref = MPIRef(accel.comm, 0, ref.size, ref.innerRef, take_ref_id!())
    T = chunktype(c)
    return Chunk{T,typeof(local_ref),typeof(proc),typeof(scope),typeof(space)}(T, c.domain, local_ref, proc, scope, space)
end
function Dagger.localize_datadeps_arg(accel::MPIAcceleration, v::ChunkView)
    chunk = Dagger.localize_datadeps_arg(accel, v.chunk)
    return chunk === v.chunk ? v : ChunkView(chunk, v.slices)
end

# Precompile workload: run one small Datadeps region on a single MPI rank, so that the first MPI region of
# a process does not compile the concrete-MPI planner (its methods are specialized on the MPI types, which
# the package's own workload cannot reach). The workload initializes MPI in the precompilation process and
# shuts the scheduler down again afterwards; it is skipped if that fails.
using PrecompileTools: @compile_workload
function mpi_precompile_workload()
    accel = MPIAcceleration(MPI.COMM_WORLD)
    try
        Dagger.accelerate!(accel)
        c1 = Dagger.tochunk(zeros(4, 4))
        c2 = Dagger.tochunk(zeros(4, 4))
        Dagger.spawn_datadeps() do
            Dagger.spawn(copyto!, Dagger.InOut(c1), Dagger.In(c2))
            Dagger.spawn(copyto!, Dagger.InOut(c2), Dagger.In(c1))
        end
        fetch(c1); fetch(c2)
    finally
        # Initialization may fail after starting the relay but before
        # accelerate! installs the acceleration in task-local state.
        try
            finalize_acceleration!(accel)
        finally
            Dagger.set_task_acceleration!(Dagger.DistributedAcceleration())
            # Cached processors describe the one-thread precompile child,
            # not the process that will later load the extension image.
            lock(MPI_PROC_CACHE_LOCK) do
                empty!(MPIClusterProcChildren)
                empty!(MPIUniformProcsCache)
            end
            lock(MPI_INITIALIZED_COMMS) do comms; empty!(comms); end
            lock(MPI_NODE_UUIDS) do m; empty!(m); end
        end
    end
    return nothing
end
# `MPI_Init` aborts in a process that an MPI launcher started as a rank but that is not meant to be one (this is
# the case when the extension is precompiled inside `mpiexec`/`prterun`): skip the workload there.
function mpi_launched(env=ENV)
    # Precompile children inherit launcher state even when they are not ranks.
    # Recognize launcher families, including scheduler/PMI size-only variants,
    # rather than relying on one vendor-specific rank variable being present.
    prefixes = ("PMI_", "PMIX_", "OMPI_", "MPI_LOCAL", "PALS_", "ALPS_", "SLURM_", "I_MPI_")
    return any(k -> any(prefix -> startswith(k, prefix), prefixes), keys(env))
end

# ------------------------------------------------------------------------------------------------------------------------------------------
# Owner-computes transport (src/owner_computes.jl).  One progress task polls every outstanding tile request; a sender or receiver only waits on an Event.
# (A poll loop per request would put a `yield()` spinner on the queue for each message.)
struct MPITileTransport <: Dagger.TileTransport
    source_comm::MPI.Comm
    comm::MPI.Comm
    collective_seq::Threads.Atomic{Int}
end
MPITileTransport(source::MPI.Comm, comm::MPI.Comm) =
    MPITileTransport(source, comm, Threads.Atomic{Int}(0))
Dagger.tile_next_collective!(tr::MPITileTransport) = Threads.atomic_add!(tr.collective_seq, 1)
# Cache by the MPI handle and retain its source wrapper. Neither wrapper identity
# nor rank-local garbage collection may decide entry into collective duplication.
const TILE_TRANSPORTS_LOCK = ReentrantLock()
const TILE_TRANSPORTS = Dict{typeof(MPI.COMM_WORLD.val),MPITileTransport}()

function tile_duplicate_comm(comm::MPI.Comm)
    duplicate = MPI.Comm()
    request = MPI.Request()
    MPI.API.MPI_Comm_idup(comm, duplicate, request)
    GC.@preserve comm duplicate begin
        tile_wait_request!(request)
    end
    # MPI.jl's normal owned communicator finalizer checks MPI.Finalized().
    finalizer(MPI.free, duplicate)
    return duplicate
end
function MPITileTransport(source::MPI.Comm)
    MPI.tag_ub() >= Dagger.TAG_MOD + 4999 ||
        throw(ArgumentError("MPI tag upper bound is too small for owner-computes control tags"))
    lock(TILE_TRANSPORTS_LOCK)
    try
        transport = get(TILE_TRANSPORTS, source.val, nothing)
        if transport !== nothing
            original = transport.source_comm
            original == source && return transport
        end
        # Cold communicator registration only; never iterate the shared registry
        # across the cooperative wait in tile_duplicate_comm below.
        for key in collect(keys(TILE_TRANSPORTS))
            original = TILE_TRANSPORTS[key].source_comm
            (original == MPI.COMM_NULL) && delete!(TILE_TRANSPORTS, key)
        end
        transport = MPITileTransport(source, tile_duplicate_comm(source))
        TILE_TRANSPORTS[source.val] = transport
        return transport
    finally
        unlock(TILE_TRANSPORTS_LOCK)
    end
end
Dagger.tile_transport(accel::MPIAcceleration) = MPITileTransport(accel.comm)
# Distinct spaces may be live at once. Their per-pair tag sequences must never
# share a matching context, even though control operations share a cached one.
Dagger.tile_space_transport(transport::MPITileTransport) =
    MPITileTransport(transport.source_comm, tile_duplicate_comm(transport.comm))
Dagger.tile_rank(t::MPITileTransport) = MPI.Comm_rank(t.comm)
Dagger.tile_nranks(t::MPITileTransport) = MPI.Comm_size(t.comm)

mutable struct TileRequestState
    request::MPI.Request
    event::Base.Event
    # Published before event notification; wait(event) provides synchronization.
    failure::Any
    keepalive::MPI.Comm
end
function Base.wait(state::TileRequestState)
    wait(state.event)
    state.failure === nothing || throw(state.failure)
    return nothing
end
Dagger.tile_wait_type(::MPITileTransport) = TileRequestState

const TILE_PENDING = TileRequestState[]
const TILE_LOCK = ReentrantLock()
const TILE_PROGRESS = Ref{Union{Nothing,Task}}(nothing)

function tile_progress_loop()
    polls = 0
    while true
        lock(TILE_LOCK)
        try
            i = 1
            while i <= length(TILE_PENDING)
                state = TILE_PENDING[i]
                completed = try
                    MPI.Test(state.request)
                catch err
                    state.failure = CapturedException(err, catch_backtrace())
                    true
                end
                if completed
                    notify(state.event)
                    TILE_PENDING[i] = TILE_PENDING[end]
                    pop!(TILE_PENDING)
                else
                    i += 1
                end
            end
            if isempty(TILE_PENDING)
                # Retire under the same lock used for registration. A new
                # request either belongs to this loop or starts its successor.
                TILE_PROGRESS[] = nothing
                return
            end
        finally
            unlock(TILE_LOCK)
        end
        polls += 1
        if polls < 32
            yield()
        else
            sleep(0.0001)
            polls = 0
        end
    end
end

# Caller holds TILE_LOCK and has already published at least one request.
function tile_start_progress_locked!()
    task = TILE_PROGRESS[]
    (task === nothing || istaskdone(task)) || return
    task = Task(tile_progress_loop)
    Dagger.set_task_migratable!(task)
    if Dagger.TILE_COMM_POOL === :interactive && Threads.threadpoolsize(:interactive) > 0
        @static if isdefined(Base.Threads, :_spawn_set_thrpool)
            Base.Threads._spawn_set_thrpool(task, :interactive)
        end
    end
    Dagger.clear_task_scope!(task)
    TILE_PROGRESS[] = task
    Dagger.Sch.errormonitor_tracked("MPI tile progress", schedule(task))
    return
end
function tile_register!(request, comm)
    state = TileRequestState(request, Base.Event(), nothing, comm)
    lock(TILE_LOCK)
    try
        push!(TILE_PENDING, state)
        tile_start_progress_locked!()
    finally
        unlock(TILE_LOCK)
    end
    return state
end
Dagger.tile_post_send(t::MPITileTransport, arr, dest, tag) = tile_register!(MPI.Isend(arr, t.comm; dest, tag), t.comm)
Dagger.tile_post_recv(t::MPITileTransport, arr, source, tag) = tile_register!(MPI.Irecv!(arr, t.comm; source, tag), t.comm)
Dagger.tile_chunk_owner(c::Dagger.Chunk{<:Any,<:MPIRef}) = c.handle.rank
Dagger.tile_chunk_array(c::Dagger.Chunk{<:Any,<:MPIRef}) = c.handle.rank == MPI.Comm_rank(c.handle.comm) ? unwrap(c.handle) : nothing
function Dagger.tile_chunk_transport_ok(t::MPITileTransport, c::Dagger.Chunk{<:Any,<:MPIRef})
    return c.handle.comm == t.source_comm
end
# Ordinary MPIRef storage currently supports COMM_WORLD only. Preserve the
# ordinary planner on other communicators instead of exposing partial results.
Dagger.owner_computes_results_supported(accel::MPIAcceleration) = accel.comm == MPI.COMM_WORLD
function Dagger.owner_computes_result(accel::MPIAcceleration, rank, value, metadata, uid)
    T, dom = metadata
    proc = MPIProcessor(ThreadProc(myid(), Threads.threadpoolsize(:interactive) + 1), accel.comm, rank)
    space = MPIMemorySpace(CPURAMMemorySpace(myid()), accel.comm, rank)
    result = Dagger.with(Dagger.DATADEPS_THUNK_ID => Int64(uid)) do
        tochunk(value, proc, space; type=T)
    end
    result.domain = dom
    return result
end
# An exact processor restriction cannot be represented by a migratable light
# task. Rank-only scopes are safe only when they admit the entire default CPU
# pool; a thread subset or any device restriction retains ordinary scheduling.
Dagger.tile_scope_rank(::Dagger.ExactScope) = nothing
function Dagger.tile_scope_rank(scope::MPIProcessScope)
    accel = Dagger.current_acceleration()
    return accel isa MPIAcceleration && scope.comm == accel.comm ? scope.rank : nothing
end
function Dagger.tile_scope_rank(scope::Dagger.UnionScope)
    accel = Dagger.current_acceleration()
    accel isa MPIAcceleration || return nothing
    rank = nothing
    for member in scope.scopes
        member isa Dagger.ExactScope || return nothing
        proc = member.processor
        (proc isa MPIProcessor && proc.innerProc isa Dagger.ThreadProc && proc.comm == accel.comm) || return nothing
        (rank === nothing || rank == proc.rank) || return nothing
        rank = proc.rank
    end
    rank === nothing && return nothing
    offset = Threads.threadpoolsize(:interactive)
    for tid in (offset + 1):(offset + Threads.threadpoolsize(:default))
        admitted = false
        for member in scope.scopes
            proc = member.processor::MPIProcessor
            if proc.innerProc.tid == tid
                admitted = true
                break
            end
        end
        admitted || return nothing
    end
    return rank
end
# MPI waits may become sticky after transport/library activity. Bounded yields
# are cheap, but a real deschedule is required to let spawned work run again.
function tile_wait_request!(req)
    polls = 0
    while !MPI.Test(req)
        polls += 1
        if polls < 32
            yield()
        else
            sleep(0.0001)
        end
    end
    return
end
Dagger.tile_barrier(t::MPITileTransport) = tile_wait_request!(MPI.Ibarrier(t.comm))



# Run only after transport registries and methods used by finalization exist.
@compile_workload begin
    if mpi_launched()
        @warn "MPIExt precompile workload skipped: precompiling under an MPI launcher"
    else
        try
            try
                mpi_precompile_workload()
            finally
                # A failed region can leave the scheduler running too.
                if Dagger.Sch.EAGER_STATE[] !== nothing
                    Dagger.shutdown_precompile_workload!()
                end
            end
        catch err
            @warn "MPIExt precompile workload skipped" exception=err
        end
    end
end

end # module MPIExt
