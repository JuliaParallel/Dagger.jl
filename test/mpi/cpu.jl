# Unified CPU MPI test suite (datadeps + linalg smokes).
#
# Acceleration-independent logic — aliasing algebra (will_alias, span math),
# dependency-ordering semantics (In/Out/InOut/Deps), remainder computation —
# is covered by the Distributed suite (test/datadeps.jl) and is intentionally
# NOT re-tested here. This suite covers only MPI-exclusive machinery:
#
#   - SPMD-uniform chunk creation (deterministic placement, MPIRef handles)
#   - deterministic Datadeps placement across the threads within each rank
#   - check_uniform / compare_all agreement
#   - acceleration-aware wrapping of non-Chunk arguments (rank-0 ownership)
#   - the SPMD-symmetric endpoint (MPIWireValue move_rewrap, aliased-object
#     cache sharing, rank-stamped aliasing spans)  [mirrors "Aliased Object
#     Copying"]
#   - cross-rank copies at execution time (identity, view/remainder, and
#     non-identity dep_mod transfers)
#   - collect/fetch under uniform execution
#   - result-type broadcast for untyped task results
#   - Cholesky / LU DArray smokes
#   - sparse DArray smokes (SpGEMM/SpMV, Krylov solvers, bare sparse Datadeps
#     arguments), which travel as whole objects over the MPISparseExt
#     raw-bytes transport rather than as memory spans
#   - @stencil DArray smoke (full boundary-condition suite, shared with
#     test/array/stencil.jl via test/array/stencil_defs.jl), exercising
#     halo exchange (including the stencil_source_chunks pre-sweep snapshot
#     for self-referencing Wrap stencils) across MPI ranks
#
# GPU coverage lives in test/mpi/cuda.jl (CUDA) and test/mpi/rocm.jl (ROCm).
#
# Known gaps (not tested here): the non-default `DataDepsScheduler`s. Both now
# raise under uniform execution rather than deadlocking. `NaiveScheduler`
# ranks with per-rank measurements and breaks ties with `randperm!`, so it
# cannot agree across ranks. `UltraScheduler` was *built* to be rank-uniform
# (flattened task times, no locality weights, positional tie-breaks) but
# measured otherwise: 3 of 4 isolated 2-rank runs hung on recv. The divergent
# input has not been found.
#
# Run: mpiexec -n 4 julia --project --threads=2 test/mpi/cpu.jl

using Dagger, MPI, LinearAlgebra, Random, SparseArrays, Krylov, Test
using Dagger: In, Out, InOut, Deps

using Distributed

# MPI-specific types live in the MPIExt extension (loaded via `using MPI`),
# not in Dagger core. Reference them through the extension module.
const MPIExt = Base.get_extension(Dagger, :MPIExt)

include(joinpath(@__DIR__, "..", "util.jl"))
include(joinpath(@__DIR__, "..", "array", "stencil_defs.jl"))
include(joinpath(@__DIR__, "..", "array", "sparse_defs.jl"))
include(joinpath(@__DIR__, "..", "field_deps_defs.jl"))
@testset "Nested field remainder payload" test_nested_field_remainders()

Dagger.accelerate!(:mpi)
Dagger.check_uniformity!(true)
include("alias_ordering.jl")
const comm = MPI.COMM_WORLD
const rank = MPI.Comm_rank(comm)
const nranks = MPI.Comm_size(comm)
const accel = Dagger.current_acceleration()

include("stable_identity.jl")
include("broadcast.jl")
include("receive.jl")
include("callables.jl")
include("scoped_procgrid.jl")
@testset "MPI scoped array placement" begin
    test_scoped_mpi_procgrid(Dagger.scope(mpi_ranks=:))
    test_scoped_mpi_procgrid(Dagger.scope(mpi_rank=0))
end
include("collect_dense.jl")
test_mpi_dense_collect(Dagger.scope(mpi_ranks=:))
include(joinpath(@__DIR__, "..", "datadeps", "launch_order.jl"))

mpi_procs() = sort(collect(Dagger.get_processors(MPIExt.MPIClusterProc(comm)));
                   by=p->(p.rank, Dagger.short_name(p)))
proc_for_rank(r) = first(filter(p->p.rank == r, mpi_procs()))
space_for_rank(r) = MPIExt.MPIMemorySpace(Dagger.CPURAMMemorySpace(1), comm, r)
rank_scope(r) = Dagger.ExactScope(proc_for_rank(r))

struct SpectatorThreadCopy end
const spectator_copy_tid = Ref(0)
function Dagger.move!(::SpectatorThreadCopy, to_space::MPIExt.MPIMemorySpace,
                      from_space::MPIExt.MPIMemorySpace, to::Dagger.Chunk, from::Dagger.Chunk)
    spectator_copy_tid[] = Threads.threadid()
    return Dagger.move!(identity, to_space, from_space, to, from)
end

@testset "MPI copy spectators use the default thread pool" begin
    if nranks >= 3
        src_space, dst_space = space_for_rank(0), space_for_rank(1)
        payload = collect(1:4)
        src = Dagger.tochunk(payload, proc_for_rank(0), src_space)
        dst = Dagger.tochunk(zeros(Int, 4), proc_for_rank(1), dst_space)
        copy_task = Dagger.@spawn scope=rank_scope(1) meta=true Dagger.move!(
            SpectatorThreadCopy(), dst_space, src_space, dst, src)
        wait(copy_task)
        if rank >= 2
            @test spectator_copy_tid[] == first(Threads.threadpooltids(:default))
        end
        @test fetch(dst) == payload
    end
end

# Rank pairs for slot tests (mirrors Distributed's worker pairs), including a
# same-rank pair to check that origin slots alias the original data
const rank_pairs = if nranks >= 3
    [(0, 1), (1, 0), (1, 2), (1, 1)]
else
    [(0, nranks-1), (nranks-1, 0), (0, 0)]
end

inc!(X) = (X .+= 1; nothing)
add1!(X) = (X .+= 1; nothing)
delayed_add1!(X) = (sleep(0.25); X .+= 1; nothing)
scale2!(X) = (X .*= 2; nothing)
sum_into!(r, X) = (r[] = Int(sum(X)); nothing)
sum_into_f!(r, X) = (r[] = Float64(sum(X)); nothing)
function upper_double!(X)
    for j in axes(X, 2), i in 1:j
        X[i, j] *= 2
    end
    return nothing
end
function diag_inc!(X)
    for i in 1:minimum(size(X))
        X[i, i] += 1
    end
    return nothing
end
function strict_upper_double!(X)
    for j in axes(X, 2), i in 1:j-1
        X[i, j] *= 2
    end
    return nothing
end
function lower_double!(X)
    for j in axes(X, 2), i in j:size(X, 1)
        X[i, j] *= 2
    end
    return nothing
end
function strict_lower_double!(X)
    for j in axes(X, 2), i in j+1:size(X, 1)
        X[i, j] *= 2
    end
    return nothing
end
untyped_result(x) = x > 0 ? Int(x) : Float64(x)
concrete_fail(x) = x > 0 ? error("Test concrete") : x + 1 # inferred Int, throws at runtime
nothrow_add(x) = x + 1 # concrete Int, proven nothrow → execute! skips status bcast
mut_ref!(R) = (R[] .= 0; nothing)
exec_rank() = MPI.Comm_rank(MPI.COMM_WORLD) # rank actually executing a task
# Burns CPU, returning the thread CPU time it measured itself
function metrics_probe()
    t0 = Dagger.MT.cputhreadtime()
    x = 0.0
    for i in 1:2_000_000
        x += sin(i)
    end
    return (Dagger.MT.cputhreadtime() - t0, x)
end

function fresh_cache(dst_space)
    backing = Dagger._with_default_acceleration() do
        Dagger.tochunk(Dagger.AliasedObjectCacheStore(accel))
    end
    return Dagger.AliasedObjectCache(accel, dst_space, backing)
end

# Generate a slot for `obj` (a Chunk in src space) in dst space, like
# generate_slot! does, and return it
function make_slot(cache, src_rank, dst_rank, obj)
    src_space = space_for_rank(src_rank)
    dst_space = space_for_rank(dst_rank)
    return Dagger.remotecall_endpoint_toplevel(Dagger.move_rewrap, accel, cache,
                                               proc_for_rank(src_rank), proc_for_rank(dst_rank),
                                               src_space, dst_space, obj)
end

# An isbits element type that declines uninitialized slots, so that its
# cross-rank slots are transferred copies rather than fresh allocations.
struct XferElt
    x::Float64
end
Dagger.can_alloc_uninit(::Dagger.CPURAMMemorySpace, ::Type{<:Array{XferElt}}) = false
xfer_tile(n) = [XferElt(i) for i in 1:n]
# Readers keep the slot they were given (only to ask about it later, never to
# read it again) and report whether it was still allocated when they finished.
const XFER_SEEN = Any[]
const XFER_SEEN_LOCK = ReentrantLock()
function xfer_keep!(x)
    sleep(0.25)
    total = sum(e -> e.x, x)
    @lock XFER_SEEN_LOCK push!(XFER_SEEN, x)
    return (total, Dagger.is_libc_allocated(x))
end
function xfer_seen_freed()
    @lock XFER_SEEN_LOCK begin
        result = (length(XFER_SEEN), !any(Dagger.is_libc_allocated, XFER_SEEN))
        empty!(XFER_SEEN)
        return result
    end
end

@testset "MPI" begin

@testset "accelerate! idempotency and switch" begin
    @test Dagger.current_acceleration() isa MPIExt.MPIAcceleration
    Dagger.accelerate!(:mpi)
    @test Dagger.current_acceleration() isa MPIExt.MPIAcceleration
    Dagger.accelerate!(:distributed)
    @test Dagger.current_acceleration() isa Dagger.DistributedAcceleration
    # Diverge default RNGs across ranks; re-init must re-sync them.
    Random.seed!(UInt64(rank + 1))
    Dagger.accelerate!(:mpi)
    @test Dagger.current_acceleration() isa MPIExt.MPIAcceleration
    probe = rand(UInt64)
    @test Dagger.check_uniform(probe)
    MPI.Barrier(comm)
end

@testset "Every rank sees every thread of every rank (nothing baked in by precompilation)" begin
    mpi_procs_seen = filter(p -> p isa MPIExt.MPIProcessor, collect(Dagger.compatible_processors()))
    @test length(mpi_procs_seen) == nranks * Threads.nthreads(:default)
    @test !MPIExt.mpi_launched(Dict{String,String}())
    for key in ("PMI_SIZE", "PMIX_NAMESPACE", "OMPI_COMM_WORLD_SIZE", "MPI_LOCALNRANKS",
                "PALS_RANKID", "ALPS_APP_PE", "SLURM_PROCID", "I_MPI_HYDRA_BOOTSTRAP")
        @test MPIExt.mpi_launched(Dict(key => "1"))
    end
end

include("spawn.jl")
include("rank_local.jl")
include("noaliasing_args.jl")
include("nonconcrete_fields.jl")
include("bulk.jl")
include("rebalance.jl")
include("free_threads.jl")
include("relay.jl")
include("struct_transport.jl")
include("elide.jl")
include("skip_tasks.jl")
include("failure_tag.jl")
include("collectives.jl")
include("comm_self.jl")
include("rank_local_scope.jl")
include("groups.jl")

include("rank_gate.jl")
include("delegation.jl")

@testset "Datadeps" begin

include("threads.jl")
include("streaming.jl")
include("slot_window.jl")

@testset "Uniform chunk creation" begin
    Random.seed!(1)
    A = rand(16, 16)
    # distribute path
    DA = DArray(A, Blocks(4, 4))
    owners = Int[]
    for t in vec(DA.chunks)
        c = fetch(t; raw=true)
        h = c.handle
        @test h isa MPIExt.MPIRef
        @test Dagger.check_uniform(h)
        @test Dagger.check_uniform(c.space)
        @test Dagger.check_uniform(c.processor)
        # The owner (and only the owner) holds the payload
        @test (h.rank == rank) == (h.innerRef !== nothing)
        push!(owners, h.rank)
    end
    # Deterministic round-robin placement covers all ranks
    @test sort(unique(owners)) == collect(0:nranks-1)
    @test Dagger.check_uniform(hash(owners))

    # alloc path
    DZ = zeros(Blocks(4, 4), Float64, 16, 16)
    for t in vec(DZ.chunks)
        c = fetch(t; raw=true)
        @test c.handle isa MPIExt.MPIRef
        @test Dagger.check_uniform(c.handle)
    end

end

@testset "check_uniform" begin
    @test Dagger.check_uniform(42)
    @test Dagger.check_uniform(hash((1, :a, "x")))
    # Reused serialized payloads retain the general Integer wire format,
    # including arbitrary precision and equality across integer types.
    @test Dagger.check_uniform(big(2)^256)
    @test Dagger.check_uniform(rank == 0 ? UInt8(42) : Int64(42))
    @test MPIExt.compare_all([1, 2, 3], comm)
    # Rank-dependent values must be detected on every rank
    @test_throws ArgumentError Dagger.check_uniform(rank)
    # The compare stream stays aligned after a detected failure
    @test Dagger.check_uniform(7)
end

@testset "Processor list of an MPI space follows processor callbacks" begin
    # `processors(::MPIMemorySpace)` is cached; removing a thread's callback and
    # putting it back must show in the list both times (every rank does the same)
    if Threads.nthreads() >= 2
        space = space_for_rank(rank)
        before = @inferred Dagger.processors(space)
        # Returned vectors are private even when their contents came from cache.
        scratch = Dagger.processors(space)
        empty!(scratch)
        @test Dagger.processors(space) == before
        # Concurrent cold publication and reads must preserve every space.
        spaces = [space_for_rank(r) for r in 0:nranks-1]
        expected = Dict(target => Dagger.processors(target) for target in spaces)
        @sync for i in 1:16
            Threads.@spawn begin
                # Exercise the derived cache's generation handshake while
                # callbacks remain fixed. Their actual removal is checked below.
                if isodd(i)
                    Threads.atomic_add!(Dagger.PROCESSOR_GENERATION, UInt(1))
                end
                target = spaces[mod1(i, length(spaces))]
                @test Dagger.processors(target) == expected[target]
            end
        end
        cb_name = Symbol("__cpu_thread_$(Threads.nthreads())__")
        cb = Dagger.PROCESSOR_CALLBACKS[cb_name]
        try
            Dagger.delete_processor_callback!(cb_name)
            @test length(Dagger.processors(space)) == length(before) - 1
        finally
            Dagger.add_processor_callback!(cb, cb_name)
        end
        @test Dagger.processors(space) == before
    end
end

include("replicas.jl")

@testset "Dependency checks ignore local chunk wrapper identity" begin
    if nranks > 1
        chunk = Dagger.tochunk(zeros(4), proc_for_rank(0), space_for_rank(0))
        # Both uses name the same handle. Only rank 0 reuses the wrapper.
        second_chunk = if rank == 0
            chunk
        else
            typeof(chunk)(chunk.chunktype, chunk.domain, chunk.handle,
                          chunk.processor, chunk.scope, chunk.space)
        end
        state = Dagger.DataDepsState()
        task = Dagger.DTask(UInt(0), Dagger.ThunkFuture(), Dagger.DTaskMetadata(Nothing))
        for arg in (chunk, second_chunk)
            Dagger._populate_arg_deps!(state, state.scratch_args, state.scratch_deps,
                                       arg, Dagger.ArgPosition(), ((identity, true, false),), task)
        end
        @test Dagger.check_uniform(7)
    end
end

@testset "Non-Chunk argument wrapping" begin
    # Non-Chunk mutable arguments wrap as rank-0-owned MPIRef chunks
    x = Ref(11)
    c = Dagger.tochunk(x)
    @test c.handle isa MPIExt.MPIRef
    @test c.space isa MPIExt.MPIMemorySpace
    @test c.space.rank == 0
    @test Dagger.check_uniform(c.handle)
    @test (rank == 0) == (c.handle.innerRef !== nothing)

    # As datadeps arguments: rank 0's copy is the source of truth and is
    # written back at region end, even when the task runs on another rank
    r = Ref(0)
    A = ones(4, 4)
    exec_rank = min(1, nranks-1)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(exec_rank) sum_into!(InOut(r), In(A))
    end
    if rank == 0
        @test r[] == 16
    end
end

# Mirrors test/datadeps.jl "Aliased Object Copying", via the SPMD endpoint
@testset "Aliased Object Copying" begin
    for (src, dst) in rank_pairs
        @testset "Rank $src -> $dst" begin
            @testset "Array" begin
                Random.seed!(100 + 10*src + dst)
                A = rand(4, 4) # replicated construction; owner rank holds the chunk payload
                obj = Dagger.tochunk(A, proc_for_rank(src), space_for_rank(src))
                cache = fresh_cache(space_for_rank(dst))
                slot = make_slot(cache, src, dst, obj)
                @test Dagger.memory_space(slot) == space_for_rank(dst)
                @test Dagger.check_uniform(slot.handle)
                @test Dagger.chunktype(slot) == Matrix{Float64}

                src_ainfo = Dagger.aliasing(accel, obj, identity)
                dst_ainfo = Dagger.aliasing(accel, slot, identity)
                ss, ds = Dagger.memory_spans(src_ainfo), Dagger.memory_spans(dst_ainfo)
                @test length(ss) == length(ds)
                @test all(Dagger.span_len(a) == Dagger.span_len(b) for (a, b) in zip(ss, ds))
                if src == dst
                    # Origin slots wrap (alias) the original data
                    @test Dagger.will_alias(src_ainfo, dst_ainfo)
                else
                    # Cross-rank spans are stamped with their owner rank and
                    # must never alias, even with coinciding SPMD addresses
                    @test !Dagger.will_alias(src_ainfo, dst_ainfo)
                end
                # A same-space slot wraps (aliases) the original data. A
                # cross-rank slot is deliberately left *uninitialized*: nothing
                # is sent, and Datadeps' copy-to phase establishes the contents
                # later (see `slot_may_be_uninit`). Only shape/type is promised.
                if rank == dst
                    if src == dst
                        @test Dagger.unwrap(slot) == A
                    else
                        @test size(Dagger.unwrap(slot)) == size(A)
                    end
                end
            end

            @testset "SubArray + parent sharing" begin
                Random.seed!(200 + 10*src + dst)
                A = rand(8, 8)
                vA = view(A, 1:4, 1:8)
                vB = view(A, 5:8, 1:8)
                objA = Dagger.tochunk(vA, proc_for_rank(src), space_for_rank(src))
                objB = Dagger.tochunk(vB, proc_for_rank(src), space_for_rank(src))
                cache = fresh_cache(space_for_rank(dst))
                slotA = make_slot(cache, src, dst, objA)
                slotB = make_slot(cache, src, dst, objB)
                @test Dagger.check_uniform(slotA.handle)
                @test Dagger.check_uniform(slotB.handle)
                @test Dagger.chunktype(slotA) <: SubArray

                aA = Dagger.aliasing(accel, slotA, identity)
                aB = Dagger.aliasing(accel, slotB, identity)
                # Both views must share one parent allocation in the
                # destination space (aliased-object cache reuse)
                @test aA isa Dagger.StridedAliasing
                @test aB isa Dagger.StridedAliasing
                @test aA.base_ptr == aB.base_ptr
                # ... while the views themselves remain disjoint
                @test !Dagger.will_alias(aA, aB)
                if rank == dst
                    # Parent sharing holds regardless: both views must resolve
                    # to one destination allocation, initialized or not.
                    @test parent(Dagger.unwrap(slotA)) === parent(Dagger.unwrap(slotB))
                    if src == dst
                        @test Dagger.unwrap(slotA) == vA
                        @test Dagger.unwrap(slotB) == vB
                    else
                        @test size(Dagger.unwrap(slotA)) == size(vA)
                        @test size(Dagger.unwrap(slotB)) == size(vB)
                    end
                end
            end

            @testset "UpperTriangular wrapper" begin
                Random.seed!(300 + 10*src + dst)
                A = rand(4, 4)
                U = UpperTriangular(A)
                obj = Dagger.tochunk(U, proc_for_rank(src), space_for_rank(src))
                cache = fresh_cache(space_for_rank(dst))
                slot = make_slot(cache, src, dst, obj)
                @test Dagger.check_uniform(slot.handle)
                @test Dagger.chunktype(slot) <: UpperTriangular
                if rank == dst
                    if src == dst
                        @test Dagger.unwrap(slot) == U
                    else
                        @test size(Dagger.unwrap(slot)) == size(U)
                    end
                end
            end

            @testset "ChunkView" begin
                Random.seed!(400 + 10*src + dst)
                A = rand(8, 8)
                obj = Dagger.tochunk(A, proc_for_rank(src), space_for_rank(src))
                cvA = view(obj, 1:4, 1:8)
                cvB = view(obj, 5:8, 1:8)
                @test cvA isa Dagger.ChunkView
                cache = fresh_cache(space_for_rank(dst))
                slotA = make_slot(cache, src, dst, cvA)
                slotB = make_slot(cache, src, dst, cvB)
                @test Dagger.memory_space(slotA) == space_for_rank(dst)
                @test Dagger.check_uniform(slotA.handle)
                @test Dagger.check_uniform(slotB.handle)
                @test Dagger.chunktype(slotA) <: SubArray

                src_ainfo = Dagger.aliasing(accel, cvA, identity)
                dst_ainfo = Dagger.aliasing(accel, slotA, identity)
                ss, ds = Dagger.memory_spans(src_ainfo), Dagger.memory_spans(dst_ainfo)
                @test length(ss) == length(ds)
                @test all(Dagger.span_len(a) == Dagger.span_len(b) for (a, b) in zip(ss, ds))
                if src == dst
                    @test Dagger.will_alias(src_ainfo, dst_ainfo)
                else
                    @test !Dagger.will_alias(src_ainfo, dst_ainfo)
                end

                # Both views share one backing-chunk allocation on the
                # destination (aliased-object cache reuse), but don't overlap
                aA = Dagger.aliasing(accel, slotA, identity)
                aB = Dagger.aliasing(accel, slotB, identity)
                @test aA isa Dagger.StridedAliasing
                @test aA.base_ptr == aB.base_ptr
                @test !Dagger.will_alias(aA, aB)
                if rank == dst
                    @test parent(Dagger.unwrap(slotA)) === parent(Dagger.unwrap(slotB))
                    if src == dst
                        @test Dagger.unwrap(slotA) == view(A, 1:4, 1:8)
                        @test Dagger.unwrap(slotB) == view(A, 5:8, 1:8)
                    else
                        @test size(Dagger.unwrap(slotA)) == (4, 8)
                        @test size(Dagger.unwrap(slotB)) == (4, 8)
                    end
                end

                # Nested ChunkView flattens to the same slices as a direct view
                cv_nested = view(cvA, 2:3, 1:4)
                cv_direct = view(obj, 2:3, 1:4)
                @test cv_nested isa Dagger.ChunkView
                @test cv_nested.chunk === obj
                @test cv_nested.slices == cv_direct.slices
                slot_nested = make_slot(fresh_cache(space_for_rank(dst)), src, dst, cv_nested)
                slot_direct = make_slot(fresh_cache(space_for_rank(dst)), src, dst, cv_direct)
                @test Dagger.chunktype(slot_nested) <: SubArray
                if rank == dst
                    @test size(Dagger.unwrap(slot_nested)) == size(Dagger.unwrap(slot_direct))
                    if src == dst
                        @test Dagger.unwrap(slot_nested) == view(A, 2:3, 1:4)
                    end
                end
            end

            @testset "HaloArray" begin
                H = Dagger.HaloArray{Int,2}((4, 4), (1, 1))
                fill!(H.center, 7)
                foreach(h->fill!(h, -1), H.halos)
                obj = Dagger.tochunk(H, proc_for_rank(src), space_for_rank(src))
                cache = fresh_cache(space_for_rank(dst))
                slot = make_slot(cache, src, dst, obj)
                @test Dagger.check_uniform(slot.handle)
                @test Dagger.chunktype(slot) <: Dagger.HaloArray

                src_ainfo = Dagger.aliasing(accel, obj, identity)
                dst_ainfo = Dagger.aliasing(accel, slot, identity)
                ss, ds = Dagger.memory_spans(src_ainfo), Dagger.memory_spans(dst_ainfo)
                @test length(ss) == length(ds)
                @test all(Dagger.span_len(a) == Dagger.span_len(b) for (a, b) in zip(ss, ds))
                if src != dst
                    @test !Dagger.will_alias(src_ainfo, dst_ainfo)
                end
                if rank == dst
                    H2 = Dagger.unwrap(slot)
                    @test size(H2.center) == size(H.center)
                    @test all(size(h2) == size(h) for (h2, h) in zip(H2.halos, H.halos))
                    if src == dst
                        @test H2.center == H.center
                        @test all(h2 == h for (h2, h) in zip(H2.halos, H.halos))
                    end
                end
            end
        end
    end
end

@testset "Cross-rank aliasing isolation" begin
    # Same-shaped arrays owned by different ranks must never alias
    Random.seed!(4)
    A = rand(4, 4)
    B = rand(4, 4)
    r2 = min(1, nranks-1)
    cA = Dagger.tochunk(A, proc_for_rank(0), space_for_rank(0))
    cB = Dagger.tochunk(B, proc_for_rank(r2), space_for_rank(r2))
    aA = Dagger.aliasing(accel, cA, identity)
    aB = Dagger.aliasing(accel, cB, identity)
    @test Dagger.check_uniform(aA)
    @test Dagger.check_uniform(aB)
    @test !Dagger.will_alias(aA, aB)
end

# Numeric dataflow across ranks: full-array, view (remainder copies), and
# triangular-dep_mod (non-identity cross-rank move!) writes, with sequential
# (program-order) semantics
@testset "Cross-rank dataflow" begin
    Random.seed!(7)
    A = rand(8, 8)
    ref = copy(A)
    vA = view(A, 3:6, 3:6)

    r1 = min(1, nranks-1)
    r2 = min(2, nranks-1)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(r1) add1!(InOut(A))
        Dagger.@spawn scope=rank_scope(r2) scale2!(InOut(vA))
        Dagger.@spawn scope=rank_scope(0) upper_double!(Deps(A, InOut(UpperTriangular)))
    end

    # Serial reference, in program order
    ref .+= 1
    view(ref, 3:6, 3:6) .*= 2
    upper_double!(ref)

    # Rank 0 owns the original (non-Chunk) argument and receives the write-back
    if rank == 0
        @test A ≈ ref
    end
end

# A wrapper whose memory is its parent's (`transpose(A)` has exactly `A`'s
# aliasing) must get a slot of its own type around the *one* copy of the
# parent per rank. Mirrors the Distributed "Wrappers share their parent's
# slot" testset, through the MPIWireValue `move_rewrap` path.
wrapper_bump!(x, idx...) = (x[idx...] += 10; nothing)
wrapper_snap!(dst, x) = (dst .= x; nothing)
@testset "Cross-rank wrapper dataflow" begin
    r1 = min(1, nranks-1)
    r2 = min(2, nranks-1)
    P = A -> A
    wrappers = [
        ("Transpose", A -> transpose(A), (2, 1)),
        ("Adjoint", A -> adjoint(A), (2, 1)),
        ("PermutedDimsArray", A -> PermutedDimsArray(A, (2, 1)), (2, 1)),
        ("ReshapedArray", A -> reshape(view(A, 1:3, 1:2), 6), (4,)),
    ]
    @testset "$name" for (name, Wr, widx) in wrappers
        sequences = [
            [(Wr, :R, (), r1), (P, :W, (1, 2), r1)],
            [(P, :W, (1, 2), r1), (Wr, :R, (), r1)],
            [(Wr, :W, widx, r1), (P, :R, (), r2)],
            [(P, :W, (1, 2), r1), (Wr, :R, (), 0)],
        ]
        for ops in sequences
            A = reshape(collect(1.0:9.0), 3, 3)
            B = copy(A)
            expected = Any[]
            outs = Any[]
            for (mk, mode, idx, _) in ops
                if mode == :W
                    wrapper_bump!(mk(B), idx...)
                else
                    push!(expected, collect(mk(B)))
                    push!(outs, zeros(size(mk(B))))
                end
            end
            Dagger.spawn_datadeps() do
                i = 0
                for (mk, mode, idx, r) in ops
                    if mode == :W
                        Dagger.@spawn scope=rank_scope(r) wrapper_bump!(InOut(mk(A)), idx...)
                    else
                        i += 1
                        Dagger.@spawn scope=rank_scope(r) wrapper_snap!(Out(outs[i]), In(mk(A)))
                    end
                end
            end
            # Rank 0 owns the original arguments and receives the write-backs
            if rank == 0
                @test A == B
                @test outs == expected
            end
        end
    end
end

wrapper_sparse_update!(D::Dagger.DSparseArray) = (D.mat = 2 * D.mat; nothing)
wrapper_sparse_update!(W) = wrapper_bump!(W, 1, 2)
@testset "Cross-rank whole-object wrapper dataflow" begin
    write_scope = rank_scope(min(1, nranks-1))
    read_scope = rank_scope(min(2, nranks-1))
    wrappers = [("transpose", transpose), ("view", D -> view(D, 1:2, 1:2))]
    @testset "$name (write_parent=$write_parent, write_first=$write_first)" for
        (name, wrap) in wrappers, write_parent in (false, true), write_first in (false, true)
        D = Dagger.DSparseArray(sparse([1.0 0 2; 0 3 0; 4 0 5]))
        reference = Dagger.DSparseArray(copy(D.mat))
        writer, reader = write_parent ? (D, wrap(D)) : (wrap(D), D)
        ref_writer, ref_reader = write_parent ? (reference, wrap(reference)) : (wrap(reference), reference)
        write_first && wrapper_sparse_update!(ref_writer)
        expected = collect(ref_reader)
        write_first || wrapper_sparse_update!(ref_writer)

        result = zeros(size(reader))
        Dagger.spawn_datadeps() do
            if write_first
                Dagger.@spawn scope=write_scope wrapper_sparse_update!(InOut(writer))
            end
            Dagger.@spawn scope=read_scope wrapper_snap!(Out(result), In(reader))
            if !write_first
                Dagger.@spawn scope=write_scope wrapper_sparse_update!(InOut(writer))
            end
        end
        if rank == 0
            @test result == expected
            @test D.mat == reference.mat
        end
    end
end

@testset "ChunkView dataflow" begin
    # Views over a DArray block as datadeps arguments, mixed with whole-chunk
    # access (exercises cross-rank remainder copies through the shared backing
    # allocation), mirroring the Distributed "ChunkView -> Aliasing" testset
    Random.seed!(8)
    A = rand(8, 8)
    DA = DArray(A, Blocks(4, 4))
    c = fetch(DA.chunks[1, 1]; raw=true)
    @test c.handle.rank == 0 # deterministic placement puts block (1,1) on rank 0
    cv_top = view(c, 1:2, 1:4)
    cv_bot = view(c, 3:4, 1:4)
    @test cv_top isa Dagger.ChunkView
    whole_sum = Ref(0.0)

    r1 = min(1, nranks-1)
    r2 = min(2, nranks-1)
    Dagger.spawn_datadeps() do
        # Delay the first producer so the bottom-half copy reaches rank 0
        # first. A whole-ainfo owner for both disjoint copy tasks used to let
        # the following whole-chunk write run after only the faster copy, then
        # the late top-half copy overwrote its result.
        Dagger.@spawn scope=rank_scope(r1) delayed_add1!(InOut(cv_top))
        Dagger.@spawn scope=rank_scope(r2) scale2!(InOut(cv_bot))
        # A whole-object read must wait for both disjoint writeback copies,
        # even though neither copy covers the whole chunk by itself.
        Dagger.@spawn scope=rank_scope(0) sum_into_f!(Out(whole_sum), In(c))
        Dagger.@spawn scope=rank_scope(0) add1!(InOut(c))
    end

    ref_blk = A[1:4, 1:4]
    ref_blk[1:2, :] .+= 1
    ref_blk[3:4, :] .*= 2
    rank == 0 && @test whole_sum[] ≈ sum(ref_blk)
    ref_blk .+= 1
    # Collective uniform fetches: identical on every rank
    @test fetch(c) ≈ ref_blk
    @test fetch(cv_top) ≈ ref_blk[1:2, :]
end

@testset "Uninitialized cross-rank slots" begin
    # Cross-space slots for dense isbits payloads are allocated on the
    # destination rather than transferred (`slot_may_be_uninit`), and are
    # Libc-backed straight from the allocator so Datadeps can free them eagerly
    # without the allocate-then-copy that `libc_backed` would otherwise do.
    A = rand(4, 4)
    for (src, dst) in rank_pairs
        obj = Dagger.tochunk(A, proc_for_rank(src), space_for_rank(src))
        slot = make_slot(fresh_cache(space_for_rank(dst)), src, dst, obj)
        if rank == dst
            val = Dagger.unwrap(slot)
            if src == dst
                # No copy-to is scheduled when owner space == target space, so
                # the slot must still be the real data
                @test val == A
            else
                @test Dagger.is_libc_allocated(val)
            end
        end
    end

    # The predicate itself, including the guard that makes it safe
    s0, s1 = space_for_rank(0), space_for_rank(min(1, nranks-1))
    @test !Dagger.slot_may_be_uninit(s0, s0, Matrix{Float64})
    @test !Dagger.slot_may_be_uninit(s0, s1, Matrix{String})
    if nranks > 1
        @test Dagger.slot_may_be_uninit(s0, s1, Matrix{Float64})
    end
end

@testset "Transferred cross-rank slots" begin
    # A slot that cannot be left uninitialized is a transferred copy. As on the
    # generic path, its payload must be Libc-backed on the receiving rank, or
    # Datadeps' free at region end releases nothing and the copy lives until
    # GC. Making the returned Chunk "Libc-backed" is not enough: `libc_backed`
    # passes a Chunk through unchanged.
    A = xfer_tile(16)
    for (src, dst) in rank_pairs
        src == dst && continue
        @test !Dagger.slot_may_be_uninit(space_for_rank(src), space_for_rank(dst), typeof(A))
        obj = Dagger.tochunk(A, proc_for_rank(src), space_for_rank(src))
        slot = make_slot(fresh_cache(space_for_rank(dst)), src, dst, obj)
        if rank == dst
            val = Dagger.unwrap(slot)
            @test val == A
            @test Dagger.is_libc_allocated(val)
        end
    end

    if nranks > 1
        @testset "freed at region end, after its readers (hierarchical=$hierarchical)" for hierarchical in (false, true)
            n, nreaders = 1000, 2
            v = Dagger.@spawn scope=rank_scope(0) xfer_tile(n)
            kept = Vector{Dagger.DTask}(undef, nreaders)
            Dagger.spawn_datadeps(; hierarchical) do
                for i in 1:nreaders
                    kept[i] = Dagger.@spawn scope=rank_scope(1) xfer_keep!(In(v))
                end
            end
            # Every reader saw the whole payload, in a copy that was still
            # allocated when it finished...
            @test all(i -> fetch(kept[i]) == (n * (n + 1) / 2, true), 1:nreaders)
            # ...and which the region freed once they were done.
            @test fetch(Dagger.@spawn scope=rank_scope(1) xfer_seen_freed()) == (nreaders, true)
        end
    end
end

@testset "Partial slot currency" begin
    # The load-bearing invariant behind uninitialized slots: a task may read
    # spans that were never written in its own space, and those must be copied
    # in rather than read out of the untransferred backing buffer.
    #
    # Make *part* of a chunk current on a non-owner rank by writing through a
    # view there, then read the whole parent on that same rank. Rows 3:8 have
    # never travelled to it, so the remainder copy is the only thing standing
    # between this test and garbage.
    Random.seed!(11)
    A = rand(8, 8)

    # N.B. Snapshot the expectation *before* the region. `A` is a non-Chunk
    # argument, so rank 0 owns it and Datadeps writes the result back into it in
    # place; deriving `ref` afterwards would fold the update into the baseline
    # and then add it a second time. It would also disagree across ranks, since
    # only rank 0's copy of `A` is written back.
    ref = copy(A); ref[1:2, :] .+= 1

    c = Dagger.tochunk(A)  # rank-0 owned
    cv = view(c, 1:2, 1:8)
    r = Ref(0.0)

    exec_rank = min(1, nranks-1)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(exec_rank) add1!(InOut(cv))
        Dagger.@spawn scope=rank_scope(exec_rank) sum_into_f!(InOut(r), In(c))
    end

    # Uniform on every rank: the view's write is visible to the whole-parent
    # read, and the remainder (rows 3:8) is pulled from the owner
    @test fetch(c) ≈ ref
    if rank == 0
        @test A ≈ ref                # written back into the user's array
        @test r[] ≈ sum(ref)         # `r` is likewise rank-0 owned
    end
end

@testset "DTask arguments" begin
    # DTasks as datadeps arguments resolve to their (rank-local) result chunks
    Random.seed!(9)
    t = Dagger.@spawn rand(4, 4)
    # Collective fetch; copy since the owner's fetch aliases the stored result
    B = copy(fetch(t))
    exec_rank = min(1, nranks-1)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(exec_rank) add1!(InOut(t))
    end
    @test fetch(t) ≈ B .+ 1
end

@testset "Dep-mod coverage" begin
    # Diagonal dep_mod with cross-rank placement
    Random.seed!(10)
    A = rand(6, 6)
    ref = copy(A)
    r1 = min(1, nranks-1)
    r2 = min(2, nranks-1)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(r1) diag_inc!(Deps(A, InOut(Diagonal)))
        Dagger.@spawn scope=rank_scope(r2) add1!(InOut(A))
        Dagger.@spawn scope=rank_scope(0) diag_inc!(Deps(A, InOut(Diagonal)))
    end
    diag_inc!(ref); ref .+= 1; diag_inc!(ref)
    if rank == 0
        @test A ≈ ref
    end

    # Full triangular wrapper matrix: each dep_mod narrows the cross-rank
    # move! to its region (mirrors test/datadeps.jl's (Unit)Upper/Lower set)
    Random.seed!(11)
    B = rand(6, 6)
    refB = copy(B)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(r1) upper_double!(Deps(B, InOut(UpperTriangular)))
        Dagger.@spawn scope=rank_scope(r2) strict_lower_double!(Deps(B, InOut(UnitLowerTriangular)))
        Dagger.@spawn scope=rank_scope(0) strict_upper_double!(Deps(B, InOut(UnitUpperTriangular)))
        Dagger.@spawn scope=rank_scope(r1) lower_double!(Deps(B, InOut(LowerTriangular)))
        Dagger.@spawn scope=rank_scope(r2) diag_inc!(Deps(B, InOut(Diagonal)))
    end
    upper_double!(refB); strict_lower_double!(refB); strict_upper_double!(refB)
    lower_double!(refB); diag_inc!(refB)
    if rank == 0
        @test B ≈ refB
    end
end

@testset "Isbits field dependencies, hierarchical=$hierarchical" for hierarchical in (false, true)
    # Shared with test/datadeps.jl; see test/field_deps_defs.jl
    r1 = min(1, nranks-1)
    test_isbits_field_writes(; hierarchical, scope=rank_scope(0), writeback_visible = rank == 0)
    test_isbits_field_writes(; hierarchical, scope=rank_scope(r1), writeback_visible = rank == 0)
    test_isbits_field_writes(; hierarchical, scope=rank_scope(r1), reader_scope=rank_scope(nranks-1), writeback_visible = rank == 0)
    test_reference_field_writes(; hierarchical, scope=rank_scope(r1), reader_scope=rank_scope(0), writeback_visible = rank == 0)
    test_nested_field_writes(; hierarchical, scope=rank_scope(r1), reader_scope=rank_scope(0), writeback_visible = rank == 0)
end

@testset "Field aliasing" begin
    # Symbol dep_mods narrow the dependency (and cross-rank move!) to one
    # field of a wrapped object (mirrors test/datadeps.jl "Field aliasing")
    Random.seed!(12)
    X = Ref(rand(100))
    r1 = min(1, nranks-1)
    t = Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(r1) mut_ref!(Deps(X, InOut(:x)))
        Dagger.@spawn scope=rank_scope(0) getfield(Deps(X, In(:x)), :x)
    end
    # Collective fetch of the read task's result: program-order RAW means it
    # observed the mutation
    @test all(==(0), fetch(t))
    # Rank 0 owns the wrapped Ref and receives the write-back
    if rank == 0
        @test all(==(0), X[])
    end
end

@testset "Scope semantics" begin
    # Outer scope: get_compute_scope() restricts where datadeps tasks run
    target = min(1, nranks-1)
    ts = Dagger.with_options(;scope=rank_scope(target)) do
        Dagger.spawn_datadeps() do
            [Dagger.@spawn exec_rank() for _ in 1:4]
        end
    end
    @test all(==(target), fetch.(ts))

    # Inner scope: an unsatisfiable task scope throws uniformly on all ranks
    @test_throws Dagger.Sch.SchedulingException Dagger.spawn_datadeps() do
        Dagger.@spawn scope=Dagger.ExactScope(Dagger.ThreadProc(1, 5000)) 1+1
    end
    # The system remains usable afterwards
    A = ones(4, 4)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(target) add1!(InOut(A))
    end
    if rank == 0
        @test A == fill(2.0, 4, 4)
    end
end

# Reduced dataflow verification (mirrors test/datadeps.jl's logging-based
# test_dataflow suite): under SPMD every rank plans the same copy tasks, so
# each rank checks its own logs for the exact set of `move!` tasks inserted
function with_logs(f)
    Dagger.enable_logging!(;tasknames=true, all_task_deps=false)
    try
        f()
        return Dagger.fetch_logs!()
    finally
        Dagger.disable_logging!()
    end
end
function count_move_tasks(logs)
    n = 0
    for w in keys(logs), name in logs[w][:tasknames]
        # Datadeps spawns its copies as `move_toplevel!` (see `is_move_task`)
        if name isa String && occursin(r"\bmove(_toplevel)?!", name)
            n += 1
        end
    end
    return n
end
read_only(X) = (sum(X); nothing)

@testset "Copy planning" begin
    r1 = min(1, nranks-1)
    cross = r1 != 0 # single-rank runs degenerate to zero copies

    # Read-only cross-rank arg: one copy-in, no writeback
    A = ones(4, 4)
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=rank_scope(r1) read_only(In(A))
        end
    end
    @test count_move_tasks(logs) == (cross ? 1 : 0)
    @test Dagger.check_uniform(count_move_tasks(logs))

    # Same-rank InOut: the origin slot aliases the original, zero copies
    B = ones(4, 4)
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=rank_scope(0) add1!(InOut(B))
        end
    end
    @test count_move_tasks(logs) == 0

    # Cross-rank InOut: exactly one copy-in plus one writeback
    C = ones(4, 4)
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=rank_scope(r1) add1!(InOut(C))
        end
    end
    @test count_move_tasks(logs) == (cross ? 2 : 0)

    # RAW chain on one rank: the intermediate copy is elided (slot up-to-date)
    D = ones(4, 4)
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=rank_scope(r1) add1!(InOut(D))
            Dagger.@spawn scope=rank_scope(r1) scale2!(InOut(D))
        end
    end
    @test count_move_tasks(logs) == (cross ? 2 : 0)
    if rank == 0
        @test D == fill(4.0, 4, 4)
    end
end

@testset "Error propagation" begin
    # A throwing task poisons its result-status broadcast, so every rank
    # rethrows and SPMD control flow stays aligned
    @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) Dagger.spawn_datadeps() do
        Dagger.@spawn error("Test")
    end
    # Concrete inferred return type still needs a status broadcast when the
    # compiler does not prove :nothrow (type skip alone cannot silence errors)
    @test_throws Exception Dagger.spawn_datadeps() do
        Dagger.@spawn concrete_fail(1)
    end
    t = Dagger.@spawn concrete_fail(1)
    @test_throws Exception fetch(t)
    # Concrete + nothrow: no status/type traffic; all ranks still agree
    r = Dagger.spawn_datadeps() do
        Dagger.@spawn nothrow_add(41)
    end
    @test fetch(r) == 42
    # The system remains usable afterwards
    A = ones(4, 4)
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=rank_scope(min(1, nranks-1)) add1!(InOut(A))
    end
    if rank == 0
        @test A == fill(2.0, 4, 4)
    end
end

@testset "collect/fetch SPMD" begin
    Random.seed!(3)
    A = rand(12, 12)
    DA = DArray(A, Blocks(3, 3))
    # Datadeps tree collect: identical on every rank
    @test collect(DA) == A

    # fetch resolves chunk records locally (owners keep their payloads)
    fa = fetch(DA)
    for c in vec(fa.chunks)
        @test c isa Dagger.Chunk
        h = c.handle
        @test (h.rank == rank) == (h.innerRef !== nothing)
    end

    # Mutation round-trip through a datadeps region
    Dagger.spawn_datadeps() do
        for c in vec(DA.chunks)
            Dagger.@spawn inc!(InOut(c))
        end
    end
    @test collect(DA) == A .+ 1
end

@testset "local_only fetch" begin
    # `fetch` is collective here, so a rank cannot read just its own results with it.
    # `local_only` can: each rank gets what it holds and `nothing` for the rest, without
    # communicating -- so the ranks are free to disagree on what they ask for.
    tasks = [Dagger.@spawn scope=rank_scope(mod(i, nranks)) fill(i, 4) for i = 1:2*nranks]
    local_results = [fetch(t; local_only=true) for t in tasks]
    for (i, result) in enumerate(local_results)
        if mod(i, nranks) == rank
            @test result == fill(i, 4)
        else
            @test result === nothing
        end
    end
    @test count(!isnothing, local_results) == 2

    # Chunks answer the same way, and a value that never went through Dagger is local
    # to whoever holds it.
    chunk = Dagger.tochunk(ones(3), proc_for_rank(0), space_for_rank(0))
    @test fetch(chunk; local_only=true) == (rank == 0 ? ones(3) : nothing)
    @test Dagger.fetch_local([1, 2, 3]) == [1, 2, 3]
end

@testset "Untyped task results" begin
    # Non-concrete inferred return types rely on the owner's result-status
    # broadcast carrying the actual result type to all ranks
    t1 = Dagger.@spawn untyped_result(3.0)
    @test fetch(t1) === 3
    t2 = Dagger.@spawn untyped_result(-3.0)
    @test fetch(t2) === -3.0
end

@testset "Metrics record only the tasks a rank ran" begin
    # Every rank runs every task, but only the owner computes it. What a
    # spectator measures is not the task's cost, and rank 0 plans every rank's
    # work from its own cache -- so each rank must record only the tasks it
    # ran, clocked on the thread that ran them (the MPI runner is not pinned
    # to that thread; see `KernelTimeMetric`).
    ts = [Dagger.@spawn scope=rank_scope(r) metrics_probe() for r in 0:nranks-1]
    own = [fetch(t)[1] for t in ts]
    snap = Dagger.MT.snapshot(Dagger.MT.global_metrics_cache())
    ctx = snap.contexts[(Dagger, :execute!)]
    sigs = ctx.storages[Dagger.SignatureMetric()].data
    procs = ctx.storages[Dagger.ProcessorMetric()].data
    kernel = ctx.storages[Dagger.KernelTimeMetric()].data
    probe_keys = [k for (k, s) in sigs if s !== nothing && s[1] === typeof(metrics_probe)]
    @test length(probe_keys) == 1
    k = only(probe_keys)
    @test procs[k].rank == rank
    @test own[rank+1] <= kernel[k] < own[rank+1] + 100_000_000
end

@testset "Nothing task results" begin
    # Void results must stay typed as Nothing (not rewritten to Any)
    t = Dagger.@spawn (() -> nothing)()
    @test fetch(t) === nothing
    @test Dagger.chunktype(fetch(t; raw=true)) === Nothing
end

@testset "Production mode (uniformity checks off)" begin
    # With checks disabled, ranks run planning and execution fully
    # asynchronously: no compare_all broadcasts keep them in lockstep, so this
    # exercises tag matching and task-overlap under maximal divergence
    # (a serialized-execution regression here deadlocks in copy cycles)
    Dagger.check_uniformity!(false)
    try
        Random.seed!(40)
        N, B = 256, 64
        A = rand(N, N); A = A * A'; A[diagind(A)] .+= N
        local U
        for _ in 1:2
            DA = DArray(A, Blocks(B, B))
            # Collect the tiled parent once; generic collect of the triangular
            # wrapper fetches every scalar separately under MPI.
            U = UpperTriangular(collect(parent(cholesky(DA).U)))
        end
        @test U ≈ cholesky(A).U
    finally
        Dagger.check_uniformity!(true)
    end
end

end # @testset "Datadeps"

@testset "Cholesky" begin
    Random.seed!(42)
    A = rand(Float64, 64, 64)
    A = A * A'
    A[diagind(A)] .+= size(A, 1)
    B = copy(A)

    DA = zeros(Blocks(16, 16), Float64, 64, 64)
    copyto!(DA, A)
    LinearAlgebra._chol!(DA, UpperTriangular)
    U_dist = UpperTriangular(collect(DA))

    C = cholesky(B)
    err = norm(U_dist - C.U) / norm(C.U)
    recon = norm(U_dist' * U_dist - B) / norm(B)
    @test err < 1e-12
    @test recon < 1e-12

    # Not positive definite: every rank must report the same nonzero `info`
    # (only the owner of `info` sees the failing potrf! write it).
    Random.seed!(7)
    N = rand(Float64, 64, 64); N = N + N'
    for W in (LowerTriangular, UpperTriangular)
        DN = zeros(Blocks(16, 16), Float64, 64, 64)
        copyto!(DN, N)
        _, info = LinearAlgebra._chol!(DN, W)
        @test info > 0
        infos = MPI.Allgather(Int(info), comm)
        @test all(==(infos[1]), infos)
    end
end

include("lu.jl")

include("owner_computes.jl")
include("owner_computes_chol.jl")
include("owner_computes_regions.jl")

@testset "Stencils" begin
    # Chunks are placed round-robin across ranks (see "Uniform chunk
    # creation" above), so this exercises cross-rank halo exchange for every
    # boundary condition, including the stencil_source_chunks pre-sweep
    # snapshot used by self-referencing Wrap stencils (@stencil A[idx] =
    # f(@neighbors(A[idx]))).
    # The 4D case triggers pathological cold compilation on MPI ranks.
    test_stencil(; skip_4d=true)
end

@testset "Sparse" begin
    # Sparse tiles are moved as whole objects (`aliases_as_whole`), which under
    # MPI means the raw-bytes transport in `MPISparseExt` rather than a span
    # copy. Chunks are round-robin across ranks, so SpGEMM/SpMV and the Krylov
    # solvers here all cross rank boundaries.
    @testset "DArray" begin
        test_sparse_darray(; T=Float64)
    end
    @testset "Solvers" begin
        test_sparse_solvers(; T=Float64)
    end
    @testset "Bare arguments" begin
        # A bare container is replicated per-rank, and Datadeps writes back into
        # rank 0's copy only (as elsewhere in this file).
        test_sparse_bare_args(; writeback_visible = rank == 0)
    end
end

end # @testset "MPI"

MPI.Barrier(comm)
Core.println("[$rank] MPI suite OK")
