import Dagger: ChunkView, Chunk, AbstractAliasing, MemorySpace, ArgumentWrapper
import Dagger: aliasing, memory_space
using LinearAlgebra, Graphs, Random
using SparseArrays

@testset "Dependency memo stores a single variant without a vector" begin
    state = Dagger.DataDepsState()
    A = Dagger.tochunk(zeros(8, 8))
    task = Dagger.spawn(() -> nothing)
    fetch(task)
    deps = state.scratch_deps
    function populate_dep!(dep)
        empty!(state.scratch_args)
        empty!(deps)
        Dagger._populate_arg_deps!(state, state.scratch_args, deps, A,
                                   Dagger.ArgPosition(true, 1, :NULL), (dep,), task)
        return only(deps)
    end
    read_dep = (identity, true, false)
    first_dep = populate_dep!(read_dep)
    @test state.dep_memo[A] === first_dep
    @test populate_dep!(read_dep) === first_dep
    write_dep = populate_dep!((identity, false, true))
    @test state.dep_memo[A] == [first_dep, write_dep]
    @test populate_dep!(read_dep) === first_dep
    for n in 1:7
        dep_mod = tile -> view(tile, 1:n, :)
        dep = populate_dep!((dep_mod, true, false))
        @test dep.arg_w.dep_mod === dep_mod
    end
    @test length(state.dep_memo[A]) == Dagger.DEP_MEMO_MAX
    @test populate_dep!(read_dep) === first_dep
end

include("datadeps/launch_order.jl")
include("datadeps/chunkview_lifetime.jl")
@testset "ChunkView lifetime on worker $p" for p in workers()
    Dagger.with_options(test_chunkview_lifetime;scope=Dagger.scope(worker=p))
end

@testset "Hierarchical timing gates" begin
    # Exercise both the identity slot and the general move_rewrap path. Timing
    # must remain available when enabled, independently of scheduler logging.
    tsl = Dagger.TimespanLogging
    old_timing = Dagger.HIER_TIMING[]
    try
        # Also cover the threaded branch when the driver has multiple threads.
        # The captured result buffer must infer concretely there as well.
        Dagger.HIER_TIMING[] = false
        parallel_args = [ArgumentWrapper(Dagger.tochunk(zeros(4)), identity)
                         for _ in 1:8]
        parallel_result = @inferred Dagger._compute_aliasing_batch(parallel_args)
        @test length(parallel_result) == length(parallel_args)
        @test all(p -> p.second == Dagger.AliasingWrapper(aliasing(p.first.arg)),
                  parallel_result)
        for timing in (false, true)
            tsl.steal_typed(Dagger.LogHierAinfo)
            tsl.steal_typed(Dagger.LogHierSlot)
            Dagger.HIER_TIMING[] = timing
            A = zeros(4)
            chunk = Dagger.tochunk(A)
            arg_ws = [ArgumentWrapper(chunk, identity)]
            result = @inferred Dagger._compute_aliasing_batch(arg_ws)
            @test only(result).second == Dagger.AliasingWrapper(aliasing(chunk))
            state = Dagger.DataDepsState()
            space = memory_space(chunk)
            @test Dagger.generate_slot!(state, space, chunk) === chunk
            @test fetch(Dagger.generate_slot!(state, space, view(chunk, 1:4))) == A
            ainfo_events = tsl.steal_typed(Dagger.LogHierAinfo)
            slot_events = tsl.steal_typed(Dagger.LogHierSlot)
            if timing
                @test length(ainfo_events) == 1
                @test only(ainfo_events).data[1] > 0
                @test only(ainfo_events).data[2] == 1
                @test count(ev -> ev.id.kind === :total, slot_events) == 2
                @test count(ev -> ev.id.kind === :moved, slot_events) == 1
                @test count(ev -> ev.id.kind === :samespace, slot_events) == 1
                @test all(ev -> ev.data > 0, slot_events)
            else
                @test isempty(ainfo_events)
                @test isempty(slot_events)
            end
        end
    finally
        Dagger.HIER_TIMING[] = old_timing
    end
end

@testset "Overlapping timing scopes leave session policy unchanged" begin
    old = (Dagger.HIER_TIMING[], Dagger.HIER_TIMING_REPORT[])
    try
        Dagger.datadeps_timing!(false; report=true)
        a_started = Channel{Nothing}(1); b_started = Channel{Nothing}(1)
        a_exit = Channel{Nothing}(1); b_exit = Channel{Nothing}(1)
        a = @async Dagger.with_datadeps_timing() do
            put!(a_started, nothing)
            take!(a_exit)
        end
        take!(a_started)
        b = @async Dagger.with_datadeps_timing() do
            put!(b_started, nothing)
            take!(b_exit)
        end
        take!(b_started)
        # Exit in creation order, which breaks independent save/restore pairs.
        put!(a_exit, nothing); fetch(a)
        put!(b_exit, nothing); fetch(b)
        @test !Dagger.HIER_TIMING[]
        @test Dagger.HIER_TIMING_REPORT[]
    finally
        Dagger.datadeps_timing!(old[1]; report=old[2])
    end
end

let old=(Dagger.HIER_TIMING[], Dagger.HIER_TIMING_REPORT[]), tsl=Dagger.TimespanLogging
    Dagger.datadeps_timing!(false)
    try
@testset "Timing regions own their events" begin
 tsl.steal_typed(Dagger.LogHierSlot)
 entered=Channel{Int}(2)
 release=[Channel{Nothing}(1),Channel{Nothing}(1)]
 tasks=map(1:2) do i
  @async Dagger.with_datadeps_timing() do
   region=Dagger.HierTimingRegion(;report=false)
   Dagger.with_hier_timing_region(region) do
    Dagger.hier_log!(Dagger.LogHierSlot,0x01,Dagger.LogHierSlotId(:total),UInt64(i*17))
    Dagger.hier_log!(Dagger.LogHierSection,0x01,Dagger.LogHierSectionId(:schedule),UInt64(i*23))
    put!(entered,i);take!(release[i])
    Dagger.report_hier_stats(1,1,1;planner=:flat)
   end
  end
 end
 try
  take!(entered);take!(entered)
  @test isempty(tsl.steal_typed(Dagger.LogHierSlot))
  tsl._emit(Dagger.LogHierSlot,0x01,Dagger.LogHierSlotId(:total),UInt64(99))
  put!(release[1],nothing);a=only(fetch(tasks[1]))
  untouched=tsl.steal_typed(Dagger.LogHierSlot)
  @test length(untouched)==1
  !isempty(untouched) && @test first(untouched).data==99
  put!(release[2],nothing);b=only(fetch(tasks[2]))
  @test a.slot_count==b.slot_count==1
  @test a.slot_ns==17 && b.slot_ns==34
  @test a.section_tasks==b.section_tasks==1
  @test a.sections.schedule==23 && b.sections.schedule==46
 finally
  for i in 1:2
   istaskdone(tasks[i]) || put!(release[i],nothing)
  end
  foreach(wait,tasks)
 end
end
@testset "Concurrent phase pairs stay separate" begin
 E=tsl.event_type(Dagger.LogHierPhase)
 events=E[
  E(0x00,UInt64(10),Dagger.LogHierPhaseId(:flush,UInt(1)),nothing),
  E(0x00,UInt64(20),Dagger.LogHierPhaseId(:flush,UInt(2)),nothing),
  E(0x01,UInt64(30),Dagger.LogHierPhaseId(:flush,UInt(1)),nothing),
  E(0x01,UInt64(50),Dagger.LogHierPhaseId(:flush,UInt(2)),nothing)]
 @test Dagger._hier_phase_ns(events)[:flush]==50
end
    finally
        Dagger.datadeps_timing!(old[1]; report=old[2])
    end
end

@testset "Nested and inherited region caches restore ownership" begin
 Dagger.with_datadeps_timing() do
  a=Dagger.HierTimingRegion(;report=false);b=Dagger.HierTimingRegion(;report=false)
  log(n)=Dagger.hier_log!(Dagger.LogHierSlot,0x01,Dagger.LogHierSlotId(:total),UInt64(n))
  Dagger.with_hier_timing_region(a) do
   log(1);fetch(Threads.@spawn log(2))
   inner=Dagger.with_hier_timing_region(b) do
    log(3);Dagger.report_hier_stats(1,1,1;planner=:flat)
   end
   @test inner.slot_count==1 && inner.slot_ns==3
   log(4)
   outer=Dagger.report_hier_stats(1,1,1;planner=:flat)
   @test outer.slot_count==3 && outer.slot_ns==7
  end
  @test Dagger.hier_timing_region()===nothing
 end
end

@testset "Empty planners each publish a timing report" begin
    timings = Dagger.with_datadeps_timing() do
        for hierarchical in (false, true)
            Dagger.spawn_datadeps(;hierarchical) do
                nothing
            end
        end
    end
    @test length(timings) == 2
    @test map(s -> s.planner, timings) == [:flat, :hierarchical]
    @test all(s -> s.ntasks == 0 && s.section_tasks == 0, timings)
end

@testset "Bounded timing loss is explicit" begin
    capture = Dagger.with_datadeps_timing() do
        region = Dagger.HierTimingRegion(;event_limit=2, report=false)
        Dagger.with_hier_timing_region(region) do
            for n in 1:4
                Dagger.hier_log!(Dagger.LogHierSlot, 0x01, Dagger.LogHierSlotId(:total), UInt64(n))
            end
            @test length(region.slot) == 2
            @test_logs (:warn, r"planning timing is incomplete") begin
                Dagger.report_hier_stats(1, 1, 1; planner=:flat)
            end
        end
    end
    stats = only(capture)
    @test !stats.complete && stats.dropped_events == 2
    @test stats.slot_count == 2 && stats.slot_ns == 3
    clean = Dagger.with_datadeps_timing() do
        Dagger.spawn_datadeps(;hierarchical=false) do
            nothing
        end
    end
    @test only(clean).complete && only(clean).dropped_events == 0
end

function escaped_timing_child(unrelated)
    entered = Channel{Nothing}(1)
    release = Channel{Nothing}(1)
    child = Ref{Task}()
    captured = Dagger.with_datadeps_timing() do
        child[] = @async begin
            put!(entered,nothing)
            take!(release)
            Dagger.spawn_datadeps(;hierarchical=false) do
                nothing
            end
        end
        take!(entered)
    end
    @test isempty(captured)
    if unrelated
        other = Dagger.with_datadeps_timing() do
            put!(release,nothing)
            fetch(child[])
        end
        @test isempty(other)
    else
        put!(release,nothing)
        fetch(child[])
    end
    @test isempty(captured)
end
@testset "Escaped children cannot mutate returned captures" begin
    escaped_timing_child(false)
    escaped_timing_child(true)
end
@testset "Joined children and active outer captures still collect" begin
    captured = Dagger.with_datadeps_timing() do
        @sync @async Dagger.spawn_datadeps(;hierarchical=false) do
            nothing
        end
    end
    @test length(captured) == 1
    entered = Channel{Nothing}(1); release = Channel{Nothing}(1)
    child = Ref{Task}(); inner = Ref{Vector{NamedTuple}}()
    outer = Dagger.with_datadeps_timing() do
        inner[] = Dagger.with_datadeps_timing() do
            child[] = @async begin
                put!(entered,nothing);take!(release)
                Dagger.spawn_datadeps(;hierarchical=false) do
                    nothing
                end
            end
            take!(entered)
        end
        put!(release,nothing);fetch(child[])
    end
    @test length(outer) == 1
    @test isempty(inner[])
end

@testset "Datadeps planning timing" begin
    old = (Dagger.HIER_TIMING[], Dagger.HIER_TIMING_REPORT[])
    A = zeros(4, 4); B = ones(4, 4)
    two_copies!(; kw...) = Dagger.spawn_datadeps(; kw...) do
        Dagger.@spawn copyto!(InOut(A), In(B))
        Dagger.@spawn copyto!(InOut(B), In(A))
    end
    try
        # Off: nothing is recorded
        Dagger.datadeps_timing!(false)
        two_copies!(; hierarchical=false)
        @test isempty(Dagger.with_datadeps_timing(() -> nothing))

        # One call: every region of the call, flat and hierarchical, in order, each with its own events
        before = (Dagger.HIER_TIMING[], Dagger.HIER_TIMING_REPORT[])
        timings = Dagger.with_datadeps_timing() do
            two_copies!(; hierarchical=false)
            # Processors on several workers: the hierarchical planner partitions
            nprocs() > 1 && two_copies!(; hierarchical=true)
        end
        @test (Dagger.HIER_TIMING[], Dagger.HIER_TIMING_REPORT[]) == before
        @test length(timings) == (nprocs() > 1 ? 2 : 1)
        flat = first(timings)
        @test flat.planner === :flat
        @test flat.ntasks == 2 && flat.section_tasks == 2
        @test keys(flat.sections) == Dagger.HIER_SECTIONS
        @test sum(values(flat.sections)) > 0
        @test flat.schedule_ns > 0
        if nprocs() > 1
            hier = last(timings)
            @test hier.planner === :hierarchical
            @test hier.ntasks == 2 && hier.section_tasks == 2
            @test hier.prescan_ns > 0 && hier.schedule_ns > 0
            @test sum(values(hier.sections)) > 0
        end

        # With `report=true`, each region logs its breakdown
        @test_logs (:info, r"datadeps plan \(flat\): 2 tasks.*per task \(2 tasks\)"s) match_mode=:any begin
            Dagger.with_datadeps_timing(; report=true) do
                two_copies!(; hierarchical=false)
            end
        end

        # Session switch
        Dagger.datadeps_timing!(true; report=false)
        two_copies!(; hierarchical=false)
        @test Dagger.last_datadeps_timing().planner === :flat
        @test Dagger.last_datadeps_timing().section_tasks == 2
    finally
        Dagger.HIER_TIMING[], Dagger.HIER_TIMING_REPORT[] = old
    end
end

@testset "Distributed aliasing batch memo" begin
    chunks = Chunk[wid == myid() ? Dagger.tochunk(zeros(4,4)) :
                                  remotecall_fetch(Dagger.tochunk, wid, zeros(4,4))
                   for wid in procs()]
    # Cover the direct local batch, a single remote owner, and parallel owner
    # batches. Dependency modifiers and views must each keep their own memo key.
    groups = [[first(chunks)], [last(chunks)], chunks]
    for group in groups
        arg_ws = Dict{ArgumentWrapper,ArgumentWrapper}()
        for chunk in group
            for arg_w in (ArgumentWrapper(chunk, identity),
                          ArgumentWrapper(chunk, UpperTriangular),
                          ArgumentWrapper(view(chunk, 1:2, :), identity))
                arg_ws[arg_w] = arg_w
            end
        end
        memo = Dagger.ChunkAinfoMemo()
        Dagger.with(Dagger.CHUNK_AINFO_MEMO => memo) do
            _, _, arg_to_ainfo = Dagger.build_aliasing_parallel(arg_ws)
            for arg_w in keys(arg_ws)
                key = Dagger.ainfo_memo_key(arg_w.arg, arg_w.dep_mod)
                @test haskey(memo.entries, key)
                # A cache miss must fail, not silently recompute the same answer.
                cached = Dagger.memoized_ainfo(() -> error("aliasing batch was not memoized"), key)
                @test cached === arg_to_ainfo[arg_w].inner
                @test aliasing(Dagger.current_acceleration(), arg_w.arg, arg_w.dep_mod) === cached
            end
        end
    end
end

@testset "Flat prefetch of chunk aliasing" begin
    # Every remote chunk the tasks name, directly or as a finished DTask's
    # result, is resolved in one batch per owner and memoized under the key
    # `aliasing` itself would look up. Local chunks are left to `aliasing`, and
    # unfinished DTasks too: fetching one would block. Each remote chunk is
    # named under two dep_mods, so its owner's batch must carry its `DRef` once
    # (the same `DRef` twice in one message used to hang the owner).
    remote = Chunk[remotecall_fetch(Dagger.tochunk, wid, zeros(4, 4))
                   for wid in procs() if wid != myid()]
    done = Dagger.@spawn scope=Dagger.scope(worker=last(procs())) zeros(4, 4)
    wait(done)
    done_chunk = fetch(done; raw=true)
    local_chunk = Dagger.tochunk(zeros(4, 4))
    unlaunched = Dagger.DTask(rand(UInt), Dagger.ThunkFuture(), Dagger.DTaskMetadata(Any))
    task = Dagger.DTask(rand(UInt), Dagger.ThunkFuture(), Dagger.DTaskMetadata(Any))
    pair(fargs) = Dagger.DTaskPair(Dagger.DTaskSpec(fargs, Dagger.Options()), task)
    pairs = [pair(Dagger.Argument[Dagger.Argument(1, identity), Dagger.Argument(2, In(c)),
                                  Dagger.Argument(3, Deps(c, InOut(UpperTriangular)))])
             for c in remote]
    # A typed spec, as `@spawn` builds for concretely-typed arguments
    push!(pairs, pair((Dagger.TypedArgument(1, identity), Dagger.TypedArgument(2, InOut(done)),
                       Dagger.TypedArgument(3, In(local_chunk)), Dagger.TypedArgument(4, In(unlaunched)))))
    expected = Dict{Tuple{Chunk,Any},AbstractAliasing}((c, dep_mod) => aliasing(c, dep_mod)
                                                       for c in remote for dep_mod in (identity, UpperTriangular))
    # With no other workers (`-p 0`) the finished task ran here, so its result
    # is local and left alone, like every other chunk
    if Dagger.root_worker_id(done_chunk.processor) != myid()
        expected[(done_chunk, identity)] = aliasing(done_chunk, identity)
    end
    memo = Dagger.ChunkAinfoMemo()
    Dagger.with(Dagger.CHUNK_AINFO_MEMO => memo) do
        Dagger.prefetch_chunk_aliasing!(pairs)
        @test length(memo.entries) == length(expected)
        for ((c, dep_mod), ainfo) in expected
            key = Dagger.ainfo_memo_key(c, dep_mod)
            # A cache miss must fail, not silently recompute the same answer.
            cached = Dagger.memoized_ainfo(() -> error("prefetch did not memoize"), key)
            @test cached == ainfo
        end
    end
end

@testset "Memory Aliasing" begin
    A = rand(4)
    a = Dagger.aliasing(A)
    @test a isa Dagger.ContiguousAliasing
    @test a.span.ptr.addr == UInt(pointer(A))
    @test a.span.len == sizeof(Float64) * length(A)

    r = Ref(3)
    a = Dagger.aliasing(r)
    @test a isa Dagger.CombinedAliasing
    @test length(a.sub_ainfos) == 1
    s = only(a.sub_ainfos)
    @test s isa Dagger.ObjectAliasing
    @test s.ptr.addr == UInt(pointer_from_objref(r))
    @test s.sz == sizeof(3)
end

# A field whose declared type is not concrete can still hold mutable memory.
struct AbstractFieldBox; v::AbstractVector{Float64}; end
struct UnionFieldBox; v::Union{Nothing,Vector{Float64}}; end
struct UntypedFieldBox; v; end
struct MixedFieldBox; v::Vector{Float64}; x; end
nonconcrete_box_write!(b) = (sleep(0.5); fill!(b.v, 1.0); nothing)
nonconcrete_box_sum(b) = sum(b.v)

@testset "Non-concrete fields" begin
    @testset "type_may_alias" begin
        for B in (AbstractFieldBox, UnionFieldBox, UntypedFieldBox)
            @test Dagger.type_may_alias(B)
            @test Dagger.type_alias_depends_on_value(B)
        end
        # A concretely typed mutable field decides it for every value
        @test Dagger.type_may_alias(MixedFieldBox)
        @test !Dagger.type_alias_depends_on_value(MixedFieldBox)
        # A Union of plain data can never hold mutable memory
        @test !Dagger.type_may_alias(Union{Nothing,Int})
        @test !Dagger.type_may_alias(Union{Nothing,Int,Float64})

        @test Dagger.value_may_alias(UntypedFieldBox(zeros(2)))
        @test Dagger.value_may_alias(UnionFieldBox(zeros(2)))
        @test !Dagger.value_may_alias(UntypedFieldBox(1))
        @test !Dagger.value_may_alias(UnionFieldBox(nothing))
    end

    # Previously these types were treated as never aliasing, so the reader was
    # not ordered after the writer and saw the original zeros.
    @testset "writer is ordered before reader: $B" for B in (AbstractFieldBox, UnionFieldBox, UntypedFieldBox)
        b = B(zeros(4))
        local t
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=Dagger.scope(worker=1) nonconcrete_box_write!(InOut(b))
            t = Dagger.@spawn scope=Dagger.scope(worker=1) nonconcrete_box_sum(In(b))
        end
        @test fetch(t) == 4.0
        @test all(==(1.0), b.v)
    end
end

@testset "merge_history! keeps write order" begin
    # `compute_remainder_for_arg!` walks an argument's history newest-first.
    # Here `A` is written (write 2), then `view(A, ...)` is written (write 4),
    # which resets the view's history to that one write. The view's aliasing
    # is then populated in a new space, which merges `A`'s history into it.
    # The older write must land before the view's own write, not after it.
    # Otherwise the view's write-back is sourced from, and waits on, the
    # older writer (the MPI x CUDA "GPU SubArray + dep_mod dataflow" race).
    A = zeros(8, 8)
    vA = view(A, 3:6, 3:6)
    space = memory_space(A)
    A_w = ArgumentWrapper(A, identity)
    vA_w = ArgumentWrapper(vA, identity)
    A_ainfo = Dagger.AliasingWrapper(aliasing(A))
    vA_ainfo = Dagger.AliasingWrapper(aliasing(vA))
    t_A = Dagger.@spawn identity(1)
    t_vA = Dagger.@spawn identity(2)
    t_up = Dagger.@spawn identity(3)
    wait(t_A); wait(t_vA); wait(t_up)

    state = Dagger.DataDepsState()
    state.arg_history[A_w] = [Dagger.HistoryEntry(A_ainfo, space, 2, t_A),
                              Dagger.HistoryEntry(vA_ainfo, space, 4, t_vA)]
    state.arg_history[vA_w] = [Dagger.HistoryEntry(vA_ainfo, space, 4, t_vA)]
    Dagger.merge_history!(state, vA_w, A_w)
    history = state.arg_history[vA_w]
    @test [entry.write_num for entry in history] == [2, 4]
    @test last(history).task === t_vA

    # Merging the same history again adds nothing
    Dagger.merge_history!(state, vA_w, A_w)
    @test [entry.write_num for entry in state.arg_history[vA_w]] == [2, 4]

    # A newer entry still goes at the end, and an entry sharing a write
    # number goes before the existing ones with that number
    insert!(state.arg_history[A_w], 3, Dagger.HistoryEntry(A_ainfo, space, 4, t_up))
    push!(state.arg_history[A_w], Dagger.HistoryEntry(A_ainfo, space, 6, t_up))
    Dagger.merge_history!(state, vA_w, A_w)
    history = state.arg_history[vA_w]
    @test [entry.write_num for entry in history] == [2, 4, 4, 6]
    @test history[2].task === t_up
    @test history[3].task === t_vA
end

@testset "ChunkView" begin
    DA = rand(Blocks(8, 8), 64, 64)
    task1 = DA.chunks[1,1]::DTask
    chunk1 = fetch(task1; raw=true)::Chunk
    v1 = view(chunk1, :, :)
    task2 = DA.chunks[1,2]::DTask
    chunk2 = fetch(task2; raw=true)::Chunk
    v2 = view(chunk2, :, :)

    for obj in (chunk1, task1)
        @testset "Valid Slices" begin
            @test view(obj, :, :)     isa ChunkView && view(obj, 1:8, 1:8)   isa ChunkView
            @test view(obj, 1:2:7, :) isa ChunkView && view(obj, :, 2:2:8)   isa ChunkView
            @test view(obj, 1, :)     isa ChunkView && view(obj, :, 1)       isa ChunkView
            @test view(obj, 3:3, 5:5) isa ChunkView && view(obj, 5:7, 1:2:4) isa ChunkView
            @test view(obj, 8, 8)     isa ChunkView
            @test view(obj, 1:0, :)   isa ChunkView
        end

        @testset "Dimension Mismatch" begin
            @test_throws DimensionMismatch view(obj, :)
            @test_throws DimensionMismatch view(obj, :, :, :)
        end

        @testset "Int Slice Out of Bounds" begin
            @test_throws ArgumentError view(obj, 0, :)
            @test_throws ArgumentError view(obj, :, 9)
            @test_throws ArgumentError view(obj, 9, 1)
        end

        @testset "Range Slice Out of Bounds" begin
            @test_throws ArgumentError view(obj, 0:5, :)
            @test_throws ArgumentError view(obj, 1:8, 5:10)
            @test_throws ArgumentError view(obj, 2:2:10, :)
        end

        @testset "Invalid Slice Types" begin
            @test_throws DimensionMismatch view(obj, (1:2, :))
            @test_throws ArgumentError view(obj, :, [1, 2])
        end
    end

    @testset "View of View" begin
        outer = view(chunk1, 2:5, 3:6)
        nested = view(outer, 1:2, 2:3)
        direct = view(chunk1, 2:3, 4:5)
        @test nested isa ChunkView
        @test nested.chunk === chunk1
        @test nested.slices == direct.slices
        @test fetch(nested) == fetch(direct)

        # Colon parent dims pass sub-slices through
        outer_colon = view(chunk1, :, 2:5)
        nested_colon = view(outer_colon, 3:4, 1:2)
        @test nested_colon.slices == view(chunk1, 3:4, 2:3).slices

        # Int parent dim is dropped; nested view indexes remaining dims only
        outer_drop = view(chunk1, 3, 1:8)
        nested_drop = view(outer_drop, 2:5)
        @test nested_drop.slices == view(chunk1, 3, 2:5).slices
        @test fetch(nested_drop) == fetch(view(chunk1, 3, 2:5))

        @test_throws DimensionMismatch view(outer, :)
        @test_throws DimensionMismatch view(outer, :, :, :)
        @test_throws ArgumentError view(outer, 1:5, 1:2)  # out of outer range → composed OOB
        @test_throws ArgumentError view(outer_drop, 0)
        @test_throws ArgumentError view(outer_drop, 9)
    end

    @test fetch(v1) == fetch(chunk1)

    @test Dagger.memory_space(v1) == Dagger.memory_space(chunk1)
    @test Dagger.aliasing(v1) isa Dagger.StridedAliasing
    ptr = remotecall_fetch(chunk1.handle.owner, chunk1) do chunk
        UInt(pointer(Dagger.unwrap(chunk)))
    end
    @test Dagger.aliasing(v1).base_ptr.addr == ptr

    @testset "Aliasing" begin
        f! = v1 -> begin
            v1 .= 0
            return
        end
        Dagger.spawn_datadeps() do
            Dagger.@spawn f!(InOut(v1))
        end
        @test collect(DA)[1:8, 1:8] == zeros(8, 8)
    end
end

@testset "DArray" begin
    A = rand(Blocks(2), 4)
    @test_throws ConcurrencyViolationError Dagger.spawn_datadeps() do
        Dagger.@spawn sum(A)
    end
end

function test_move_rewrap_aliasing(obj, dest_space)
    accel = Dagger.current_acceleration()
    src_space = Dagger.memory_space(obj)
    from_proc = first(Dagger.processors(src_space))
    to_proc = first(Dagger.processors(dest_space))

    # move_rewrap like generate_slot!
    dummy_backing = Dagger.tochunk(Dagger.AliasedObjectCacheStore(accel))
    cache = Dagger.AliasedObjectCache(accel, dest_space, dummy_backing)

    dest_obj_chunk = Dagger.remotecall_endpoint_toplevel(Dagger.move_rewrap, accel, cache, from_proc, to_proc, src_space, dest_space, obj)

    # VERIFICATION: Check that source and destination have compatible memory spans
    # Use the chunk directly for aliasing so it handles remote workers correctly
    src_ainfo = Dagger.aliasing(obj, identity)
    dst_ainfo = Dagger.aliasing(dest_obj_chunk, identity)
    src_spans = Dagger.memory_spans(src_ainfo)
    dst_spans = Dagger.memory_spans(dst_ainfo)

    # Verify that the source and destination memory spans are the same length and do not overlap
    @test length(src_spans) == length(dst_spans)
    for (ss, ds) in zip(src_spans, dst_spans)
        @test Dagger.span_len(ss) == Dagger.span_len(ds)
        @test !Dagger.spans_overlap(ss, ds)
    end

    # Verify that no span is contained in another within the same space
    for (i, ss_i) in enumerate(src_spans)
        for (j, ss_j) in enumerate(src_spans)
            if i != j
                @test !Dagger.spans_overlap(ss_i, ss_j)
            end
        end
    end
    for (i, ds_i) in enumerate(dst_spans)
        for (j, ds_j) in enumerate(dst_spans)
            if i != j
                @test !Dagger.spans_overlap(ds_i, ds_j)
            end
        end
    end

    # Constructs an IntervalTree{ManyMemorySpan} using the source obj memory spans
    # Subtracts all of the memory spans of dest_obj from the IntervalTree
    # Verifies that the IntervalTree is now empty

    # N.B. We need ManyMemorySpan to track both spaces simultaneously
    # to catch misalignment between them.
    N = 2
    tree = Dagger.IntervalTree{Dagger.ManyMemorySpan{N}}()
    @test isempty(tree)
    for (ss, ds) in zip(src_spans, dst_spans)
        # Test that insert is fully reversible
        insert!(tree, Dagger.ManyMemorySpan{N}((Dagger.LocalMemorySpan(ss), Dagger.LocalMemorySpan(ds))))
        Dagger.subtract_spans!(tree, [Dagger.ManyMemorySpan{N}((Dagger.LocalMemorySpan(ss), Dagger.LocalMemorySpan(ds)))])
        @test isempty(tree)
    end
    for (ss, ds) in zip(src_spans, dst_spans)
        # Insert the same spans again
        insert!(tree, Dagger.ManyMemorySpan{N}((Dagger.LocalMemorySpan(ss), Dagger.LocalMemorySpan(ds))))
    end

    # Now subtract using the same pairs from dest_obj
    Dagger.subtract_spans!(tree, [Dagger.ManyMemorySpan{N}((Dagger.LocalMemorySpan(ss), Dagger.LocalMemorySpan(ds))) for (ss, ds) in zip(src_spans, dst_spans)])

    @test isempty(tree)

    # Every Datadeps-allocated buffer must carry its destination-space aliasing.
    # `gather_free_syncdeps!` needs it to find the tasks still using a buffer
    # that is not itself a tracked slot (the parent of a `view`, say), and it
    # cannot recompute it: `aliasing` is a collective under SPMD execution. A
    # buffer that lost this entry would be freed with an empty syncdep set,
    # racing its readers.
    store = Dagger.unwrap(dummy_backing)
    dest_buffers = get(store.values, dest_space, nothing)
    @test dest_buffers !== nothing
    if dest_buffers !== nothing
        for (key, buf) in dest_buffers
            Dagger.is_original(store, dest_space, key) && continue
            buf_ainfo = Dagger.stored_value_ainfo(store, dest_space, key)
            @test buf_ainfo !== nothing
            buf_ainfo === nothing && continue
            # It must describe the buffer itself, not the source object it was
            # copied from -- that is the distinction the free path turns on.
            recorded = Dagger.memory_spans(buf_ainfo)
            actual = Dagger.memory_spans(Dagger.aliasing(buf, identity))
            @test length(recorded) == length(actual)
            for (r, a) in zip(recorded, actual)
                @test Dagger.span_start(r) == Dagger.span_start(a)
                @test Dagger.span_len(r) == Dagger.span_len(a)
            end
        end
    end
end
@testset "Repeated aliased argument restores its original mapping" begin
    array = zeros(4, 4)
    original = Dagger.tochunk(array)
    other = Dagger.tochunk(transpose(array))
    state = Dagger.DataDepsState()
    task = Dagger.DTask(UInt(0), Dagger.ThunkFuture(), Dagger.DTaskMetadata(Nothing))
    function track!(arg, modifier)
        Dagger._populate_arg_deps!(state, state.scratch_args, state.scratch_deps,
                                   arg, Dagger.ArgPosition(), ((modifier, true, false),), task)
    end

    track!(original, identity)
    track!(other, identity)
    # Transpose rebuilds a wrapper around its shared parent; it no longer acts
    # as a leaf that replaces the parent's reverse mapping.
    @test state.remote_arg_to_original[original] === original
    @test state.remote_arg_to_original[other] === other

    # A shared leaf slot can last have belonged to another argument. Set up
    # that stale-map precondition explicitly, independently of wrapper layout.
    # Repeating identity must refresh it even on a dependency-memo hit.
    memo = state.dep_memo[original]
    state.remote_arg_to_original[original] = other
    track!(original, identity)
    @test state.dep_memo[original] === memo
    @test state.remote_arg_to_original[original] === original

    state.remote_arg_to_original[original] = other
    track!(original, UpperTriangular)
    @test state.remote_arg_to_original[original] === original
end

@testset "Aliased Object Copying" begin
    nw = nprocs()
    spaces = [Dagger.CPURAMMemorySpace(w) for w in 1:nw]
    test_pairs = filter(((ws, wd),) -> ws <= nw && wd <= nw,
                        [(1, 2), (2, 1), (2, 3)])

    for (w_src, w_dst) in test_pairs
        @testset "Worker $w_src -> $w_dst" begin
            # Array
            @testset "Array" begin
                obj = remotecall_fetch(w_src) do
                    Dagger.tochunk(zeros(Int, 4, 4))
                end
                test_move_rewrap_aliasing(obj, spaces[w_dst])
            end

            # SubArray
            @testset "SubArray" begin
                obj = remotecall_fetch(w_src) do
                    A = zeros(Int, 4, 4)
                    Dagger.tochunk(view(A, 1:2, 1:2))
                end
                test_move_rewrap_aliasing(obj, spaces[w_dst])
            end

            # ChunkView
            @testset "ChunkView" begin
                obj = remotecall_fetch(w_src) do
                    A = zeros(Int, 4, 4)
                    A_chunk = Dagger.tochunk(A)
                    view(A_chunk, 1:2, 1:2)
                end
                test_move_rewrap_aliasing(obj, spaces[w_dst])
            end

            # HaloArray
            @testset "HaloArray" begin
                obj = remotecall_fetch(w_src) do
                    H = Dagger.HaloArray{Int, 2}((4, 4), (1, 1))
                    Dagger.tochunk(H)
                end
                test_move_rewrap_aliasing(obj, spaces[w_dst])
            end
        end
    end
end

function with_logs(f)
    Dagger.enable_logging!(;taskdeps=true, taskargs=true, timeline=true)
    try
        f()
        return Dagger.fetch_logs!()
    finally
        Dagger.disable_logging!()
    end
end
task_id(t::Dagger.DTask) = Int(t.uid)
function taskdeps_for_task(logs::Dict{Int,<:Dict}, tid::Int)
    for w in keys(logs)
        _logs = logs[w]
        for idx in 1:length(_logs[:core])
            core_log = _logs[:core][idx]
            if core_log.category == :add_thunk && core_log.kind == :finish
                taskdeps = _logs[:taskdeps][idx]::Pair{Int,Vector{Int}}
                if taskdeps[1] == tid
                    return taskdeps[2]
                end
            end
        end
    end
    error("Task $tid not found in logs")
end
function all_tasks_in_logs(logs::Dict)
    all_tids = Int[]
    for w in keys(logs)
        _logs = logs[w]
        for idx in 1:length(_logs[:core])
            core_log = _logs[:core][idx]
            id_log = _logs[:id][idx]
            if core_log.category == :add_thunk && core_log.kind == :finish
                tid = id_log.thunk_id::Int
                push!(all_tids, tid)
            end
        end
    end
    return all_tids
end
mutable struct FlowEntry
    kind::Symbol
    tid::Int
    ainfo::AbstractAliasing
    to_ainfo::AbstractAliasing
    from_space::MemorySpace
    to_space::MemorySpace
    read::Bool
    write::Bool
end
struct FlowCheck
    read::Bool
    write::Bool
    arg_w::ArgumentWrapper
    orig_ainfo::AbstractAliasing
    orig_space::MemorySpace
    function FlowCheck(kind, arg, dep_mod=identity)
        if kind == :read
            read = true
            write = false
        elseif kind == :write
            read = false
            write = true
        elseif kind == :readwrite
            read = true
            write = true
        else
            error("Invalid kind: $kind")
        end
        arg_w = maybe_rewrap_arg_w(ArgumentWrapper(arg, dep_mod))
        return new(read, write, arg_w, aliasing(arg, dep_mod), memory_space(arg))
    end
end
struct FlowGraph
    g::SimpleDiGraph
    tid_to_v::Dict{Int,Int}
    FlowGraph() = new(SimpleDiGraph(), Dict{Int,Int}())
end
struct FlowState
    flows::Dict{ArgumentWrapper,Vector{FlowEntry}}
    graph::FlowGraph
    FlowState() = new(Dict{ArgumentWrapper,Vector{FlowEntry}}(), FlowGraph())
end
function maybe_rewrap_arg_w(arg_w::ArgumentWrapper)
    arg = arg_w.arg
    if arg isa DTask
        arg = fetch(arg; raw=true)
    end
    if arg isa Chunk && Dagger.root_worker_id(arg) == myid()
        arg = Dagger.unwrap(arg)
    end
    return ArgumentWrapper(arg, arg_w.dep_mod)
end
function build_dataflow(logs::Dict; verbose::Bool=false)
    state = FlowState()
    orig_ainfos = Dict{AbstractAliasing,AbstractAliasing}()
    ainfo_arg_w = Dict{AbstractAliasing,ArgumentWrapper}()

    function add_execute!(arg_w, orig_ainfo, ainfo, tid, space, read, write)
        ainfo_flows = get!(Vector{FlowEntry}, state.flows, arg_w)
        # Skip duplicates (same arg 2+ times to same task)
        dup_idx = findfirst(flow->flow.tid == tid, ainfo_flows)
        if dup_idx === nothing
            if !haskey(orig_ainfos, ainfo)
                orig_ainfos[ainfo] = orig_ainfo
            end
            if !haskey(ainfo_arg_w, ainfo)
                ainfo_arg_w[ainfo] = arg_w
            end
            verbose && println("Adding execute flow (tid $tid, space $space, read $read, write $write):\n  $orig_ainfo ->\n  $ainfo")
            verbose && println("  $(arg_w.dep_mod), $(arg_w.arg)")
            push!(ainfo_flows, FlowEntry(:execute, tid, ainfo, ainfo, space, space, read, write))
        else
            # Union read and write fields
            ainfo_flows[dup_idx].read |= read
            ainfo_flows[dup_idx].write |= write
        end
    end
    function add_copy!(arg_w, from_arg, to_arg, tid, from_space, to_space)
        dep_mod = arg_w.dep_mod
        from_ainfo = aliasing(from_arg, dep_mod)
        to_ainfo = aliasing(to_arg, dep_mod)
        if !haskey(orig_ainfos, from_ainfo)
            orig_ainfos[from_ainfo] = from_ainfo
        end
        if !haskey(ainfo_arg_w, from_ainfo)
            ainfo_arg_w[from_ainfo] = arg_w
        end
        if !haskey(ainfo_arg_w, to_ainfo)
            ainfo_arg_w[to_ainfo] = arg_w
        end
        orig_ainfo = orig_ainfos[from_ainfo]
        orig_ainfos[to_ainfo] = orig_ainfo
        arg_flows = get!(Vector{FlowEntry}, state.flows, arg_w)
        verbose && println("Adding copy flow (tid $tid, from_space $from_space, to_space $to_space):\n  $orig_ainfo ->\n  $to_ainfo")
        verbose && println("  $(arg_w.dep_mod), $(arg_w.arg)")
        push!(arg_flows, FlowEntry(:copy, tid, from_ainfo, to_ainfo, from_space, to_space, true, true))
    end

    # Populate graph from syncdeps
    seen = Set{Int}()
    to_visit = all_tasks_in_logs(logs)
    while !isempty(to_visit)
        this_tid = popfirst!(to_visit)
        this_tid in seen && continue
        push!(seen, this_tid)
        if !(this_tid in keys(state.graph.tid_to_v))
            add_vertex!(state.graph.g); state.graph.tid_to_v[this_tid] = nv(state.graph.g)
        end

        # Add syncdeps
        deps = taskdeps_for_task(logs, this_tid)
        for dep in deps
            if !(dep in keys(state.graph.tid_to_v))
                add_vertex!(state.graph.g); state.graph.tid_to_v[dep] = nv(state.graph.g)
            end
            add_edge!(state.graph.g, state.graph.tid_to_v[this_tid], state.graph.tid_to_v[dep])
            push!(to_visit, dep)
        end
    end

    # Populate flows and graphs from datadeps logs
    for w in keys(logs)
        _logs = logs[w]
        for idx in 1:length(_logs[:core])
            core_log = _logs[:core][idx]
            id_log = _logs[:id][idx]
            tl_log = _logs[:timeline][idx]
            if core_log.category == :datadeps_execute && core_log.kind == :finish
                tid = id_log.thunk_id
                for (remote_arg, depset) in zip(tl_log.args, tl_log.deps)
                    for dep in depset.deps
                        arg_w = maybe_rewrap_arg_w(dep.arg_w)
                        orig_ainfo = aliasing(arg_w.arg, arg_w.dep_mod)
                        remote_ainfo = aliasing(remote_arg, arg_w.dep_mod)
                        space = memory_space(remote_arg)
                        add_execute!(arg_w, orig_ainfo, remote_ainfo, tid, space, dep.readdep, dep.writedep)
                    end
                end
            elseif (core_log.category == :datadeps_copy || core_log.category == :datadeps_copy_skip) && core_log.kind == :finish
                tid = tl_log.thunk_id
                from_space = tl_log.from_space
                to_space = tl_log.to_space
                from_arg = tl_log.from_arg
                to_arg = tl_log.to_arg
                arg_w = maybe_rewrap_arg_w(tl_log.arg_w)
                add_copy!(arg_w, from_arg, to_arg, tid, from_space, to_space)
            end
        end
    end

    return state
end
function test_dataflow(state::FlowState, checks...; verbose::Bool=true)
    # Check that each ainfo starts and ends in the same space
    for arg_w in keys(state.flows)
        ainfo = aliasing(arg_w.arg, arg_w.dep_mod)
        arg_flows = state.flows[arg_w]
        orig_space = memory_space(arg_w.arg) #arg_flows[1].from_space
        #=if ainfo != arg_flows[1].ainfo
            verbose && println("Ainfo key $(ainfo) is not the same as the first flow's ainfo $(ainfo_flows[1].ainfo)")
            return false
        end=#
        final_space = arg_flows[end].to_space
        # FIXME: will_alias doesn't check across spaces
        any_writes = any(flows->Dagger.will_alias(flows[1], ainfo) && any(flow->flow.write, flows[2]), state.flows)
        if orig_space != final_space
            if verbose
                println("Arg ($(arg_w.dep_mod), $(arg_w.arg)) starts in $(orig_space) but ends in $(final_space)")
                for flow in arg_flows
                    println("  $(flow.kind) $(flow.tid) $(flow.from_space) -> $(flow.to_space)")
                end
            end
            return false
        end
    end

    # Check each flow against the previous flow, ensuring that the previous flow is a dominator of the current flow
    # FIXME: Validate non-dominance when unnecessary?
    for arg_w in keys(state.flows)
        arg_flows = state.flows[arg_w]
        for (idx, flow) in enumerate(arg_flows)
            if idx > 1
                prev_flow = arg_flows[idx-1]
                if !prev_flow.write && !flow.write
                    # R->R don't depend on each other
                    continue
                end
                if !prev_flow.write && flow.write && prev_flow.kind == :execute && flow.kind == :copy && prev_flow.ainfo != flow.to_ainfo
                    # Copy only writes to a different ainfo, so don't depend on each other
                    continue
                end
                if flow.tid == 0
                    # Ignore copy skip flows
                    continue
                end
                v = state.graph.tid_to_v[flow.tid]
                prev_v = state.graph.tid_to_v[prev_flow.tid]
                path_state = dijkstra_shortest_paths(state.graph.g, v; allpaths=true)
                if path_state.pathcounts[prev_v] == 0
                    if verbose
                        println("Flow $(idx-1) (tid $(prev_flow.tid), $(prev_flow.kind), R:$(prev_flow.read), W:$(prev_flow.write)) is not a dominator of flow $(idx) (tid $(flow.tid), $(flow.kind), R:$(flow.read), W:$(flow.write))")
                        @show length(state.flows[arg_w])
                        for flow in state.flows[arg_w]
                            println("  $(flow.kind) $(flow.tid) $(flow.from_space) -> $(flow.to_space) (R:$(flow.read), W:$(flow.write))")
                        end
                        for flow in state.flows[arg_w]
                            println("  May write to: $(flow.to_ainfo)")
                        end
                        e_vs = collect(edges(state.graph.g))
                        e_tids = map(e->Edge(only(filter(tv->tv[2]==src(e), state.graph.tid_to_v))[1],
                                            only(filter(tv->tv[2]==dst(e), state.graph.tid_to_v))[1]),
                                    e_vs)
                        sort!(e_tids)
                        for e in e_tids
                            s_tid, d_tid = src(e), dst(e)
                            println("Edge: $s_tid -(up)> $d_tid")
                        end
                    end
                    return false
                end
            end
        end
    end

    # Walk through each check, ensuring that the current state of the flow matches the check
    arg_locations = Dict{ArgumentWrapper,MemorySpace}()
    flow_idxs = Dict{ArgumentWrapper,Int}(arg_w=>1 for arg_w in keys(state.flows))
    for (idx, check) in enumerate(checks)
        # Record the original location of the ainfo
        if !haskey(arg_locations, check.arg_w)
            arg_locations[check.arg_w] = check.orig_space
        end

        # Try to advance a flow
        if !haskey(flow_idxs, check.arg_w)
            if verbose
                @warn "Didn't encounter argument ($(check.arg_w.dep_mod), $(check.arg_w.arg))"
                println("Seen arguments:")
                for arg_w in keys(state.flows)
                    println("  ($(arg_w.dep_mod), $(arg_w.arg))")
                end
                return false
            end
        end
        flow_idx = flow_idxs[check.arg_w]
        while true
            if flow_idx > length(state.flows[check.arg_w])
                verbose && println("Exhausted all tasks while trying to find $(check.arg_w)")
                return false
            end
            flow = state.flows[check.arg_w][flow_idx]
            if flow.kind == :execute
                # The current flow state must match the check
                if flow.read == check.read && flow.write == check.write
                    # Match, move on to next check
                    flow_idx += 1
                    break
                else
                    verbose && println("Expected ($(check.read), $(check.write)), got ($(flow.read), $(flow.write))")
                    return false
                end
            elseif flow.kind == :copy
                # We need to advance our ainfo location
                # FIXME: Assert proper data progression (requires more complex tracking of other arguments)
                #@assert flow.from_space == arg_locations[check.arg_w]
                arg_locations[check.arg_w] = flow.to_space
                flow_idx += 1
            end
        end

        flow_idxs[check.arg_w] = flow_idx
    end

    return true
end

@everywhere do_nothing(Xs...) = nothing
@everywhere mut_ref!(R) = (R[] .= 0;)
@everywhere mut_V!(V) = (V .= 1;)

@testset "Region body return values" for hierarchical in (false, true), launch_wait in (false, true)
    @test Dagger.spawn_datadeps(() -> :body_result; hierarchical, launch_wait) === :body_result
    result = Dagger.spawn_datadeps(; hierarchical, launch_wait) do
        Dagger.@spawn do_nothing()
        :body_result
    end
    @test result === :body_result
end

function test_datadeps(;args_chunks::Bool,
                        args_thunks::Bool,
                        args_loc::Int)
    # Returns last value
    @test Dagger.spawn_datadeps() do
        42
    end == 42

    # Tasks are started and finished as spawn_datadeps returns
    ts = []
    Dagger.spawn_datadeps() do
        for i in 1:5
            t = Dagger.@spawn sleep(0.1)
            @test !istaskstarted(t)
        end
    end
    @test all(istaskdone, ts)

    # Rethrows any task exceptions
    @test_throws Exception Dagger.spawn_datadeps() do
        Dagger.@spawn error("Test")
    end

    A = rand(1)
    if args_chunks
        A = remotecall_fetch(Dagger.tochunk, args_loc, A)
    elseif args_thunks
        A = Dagger.@spawn scope=Dagger.scope(worker=args_loc) copy(A)
    end

    @warn "Negative-test the test_dataflow helper"

    # Task return values can be tracked
    ts = []
    local t1
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            t1 = Dagger.@spawn fill(42, 1)
            push!(ts, t1)
            push!(ts, Dagger.@spawn copyto!(Out(A), In(t1)))
        end
    end
    tid_1, tid_2 = task_id.(ts)
    @test fetch(A)[1] == 42.0
    state = build_dataflow(logs)

    # FIXME: We don't record the task as a syncdep, but instead internally `fetch` the chunk
    # We don't see the :readwrite because we don't see the use of t1
    #@test test_dataflow(state, FlowCheck(:readwrite, t1))
    @test test_dataflow(state, FlowCheck(:read, t1), FlowCheck(:write, A))

    # R->R Non-Aliasing
    ts = []
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            push!(ts, Dagger.@spawn do_nothing(In(A)))
            push!(ts, Dagger.@spawn do_nothing(In(A)))
        end
    end
    tid_1, tid_2 = task_id.(ts)
    state = build_dataflow(logs)
    test_dataflow(state, FlowCheck(:read, A), FlowCheck(:read, A))

    # R->W Aliasing
    ts = []
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            push!(ts, Dagger.@spawn do_nothing(In(A)))
            push!(ts, Dagger.@spawn do_nothing(Out(A)))
        end
    end
    tid_1, tid_2 = task_id.(ts)
    state = build_dataflow(logs)
    @test test_dataflow(state, FlowCheck(:read, A), FlowCheck(:write, A))

    # W->W Aliasing
    ts = []
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            push!(ts, Dagger.@spawn do_nothing(Out(A)))
            push!(ts, Dagger.@spawn do_nothing(Out(A)))
        end
    end
    tid_1, tid_2 = task_id.(ts)
    state = build_dataflow(logs)
    @test test_dataflow(state, FlowCheck(:write, A), FlowCheck(:write, A))

    # R->R Non-Self-Aliasing
    ts = []
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            push!(ts, Dagger.@spawn do_nothing(In(A), In(A)))
            push!(ts, Dagger.@spawn do_nothing(In(A), In(A)))
        end
    end
    tid_1, tid_2 = task_id.(ts)
    state = build_dataflow(logs)
    @test test_dataflow(state, FlowCheck(:read, A), FlowCheck(:read, A))

    # R->W Self-Aliasing
    ts = []
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            push!(ts, Dagger.@spawn do_nothing(In(A), In(A)))
            push!(ts, Dagger.@spawn do_nothing(Out(A), Out(A)))
        end
    end
    tid_1, tid_2 = task_id.(ts)
    state = build_dataflow(logs)
    @test test_dataflow(state, FlowCheck(:read, A), FlowCheck(:write, A))

    # W->W Self-Aliasing
    ts = []
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            push!(ts, Dagger.@spawn do_nothing(Out(A), Out(A)))
            push!(ts, Dagger.@spawn do_nothing(Out(A), Out(A)))
        end
    end
    tid_1, tid_2 = task_id.(ts)
    state = build_dataflow(logs)
    @test test_dataflow(state, FlowCheck(:write, A), FlowCheck(:write, A))

    function wrap_chunk_thunk(f, args...)
        if args_thunks || args_chunks
            result = Dagger.@spawn scope=Dagger.scope(worker=args_loc) f(args...)
            if args_thunks
                return result
            elseif args_chunks
                return fetch(result; raw=true)
            end
        else
            # N.B. We don't allocate remotely for raw data
            return f(args...)
        end
    end
    B = wrap_chunk_thunk(rand, 4, 4)

    # Views
    B_ul = wrap_chunk_thunk(view, B, 1:2, 1:2)
    B_ur = wrap_chunk_thunk(view, B, 1:2, 3:4)
    B_ll = wrap_chunk_thunk(view, B, 3:4, 1:2)
    B_lr = wrap_chunk_thunk(view, B, 3:4, 3:4)
    B_mid = wrap_chunk_thunk(view, B, 2:3, 2:3)
    for (B_name, B_view) in (
                                (:B_ul, B_ul),
                                (:B_ur, B_ur),
                                (:B_ll, B_ll),
                                (:B_lr, B_lr),
                                (:B_mid, B_mid))
        @test Dagger.will_alias(Dagger.aliasing(B), Dagger.aliasing(B_view))
        B_view === B_mid && continue
        @test Dagger.will_alias(Dagger.aliasing(B_mid), Dagger.aliasing(B_view))
    end
    local t_A, t_B, t_ul, t_ur, t_ll, t_lr, t_mid
    local t_ul2, t_ur2, t_ll2, t_lr2
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            t_A = Dagger.@spawn do_nothing(InOut(A))
            t_B = Dagger.@spawn do_nothing(InOut(B))
            t_ul = Dagger.@spawn do_nothing(InOut(B_ul))
            t_ur = Dagger.@spawn do_nothing(InOut(B_ur))
            t_ll = Dagger.@spawn do_nothing(InOut(B_ll))
            t_lr = Dagger.@spawn do_nothing(InOut(B_lr))
            t_mid = Dagger.@spawn do_nothing(InOut(B_mid))
            t_ul2 = Dagger.@spawn do_nothing(InOut(B_ul))
            t_ur2 = Dagger.@spawn do_nothing(InOut(B_ur))
            t_ll2 = Dagger.@spawn do_nothing(InOut(B_ll))
            t_lr2 = Dagger.@spawn do_nothing(InOut(B_lr))
        end
    end
    tid_A, tid_B, tid_ul, tid_ur, tid_ll, tid_lr, tid_mid =
        task_id.([t_A, t_B, t_ul, t_ur, t_ll, t_lr, t_mid])
    tid_ul2, tid_ur2, tid_ll2, tid_lr2 =
        task_id.([t_ul2, t_ur2, t_ll2, t_lr2])
    tids_all = [tid_A, tid_B, tid_ul, tid_ur, tid_ll, tid_lr, tid_mid,
                tid_ul2, tid_ur2, tid_ll2, tid_lr2]
    state = build_dataflow(logs)
    @test test_dataflow(state, FlowCheck(:readwrite, A))
    @test test_dataflow(state, FlowCheck(:readwrite, B))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_ul))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_ur))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_ll))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_lr))
    for arg in [B_ul, B_ur, B_ll, B_lr]
        @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, arg), FlowCheck(:readwrite, B_mid), FlowCheck(:readwrite, arg))
    end

    # (Unit)Upper/LowerTriangular and Diagonal
    B_upper = wrap_chunk_thunk(UpperTriangular, B)
    B_unitupper = wrap_chunk_thunk(UnitUpperTriangular, B)
    B_lower = wrap_chunk_thunk(LowerTriangular, B)
    B_unitlower = wrap_chunk_thunk(UnitLowerTriangular, B)
    for (B_name, B_view) in (
                                (:B_upper, B_upper),
                                (:B_unitupper, B_unitupper),
                                (:B_lower, B_lower),
                                (:B_unitlower, B_unitlower))
        @test Dagger.will_alias(Dagger.aliasing(B), Dagger.aliasing(B_view))
    end
    @test Dagger.will_alias(Dagger.aliasing(B_upper), Dagger.aliasing(B_lower))
    @test !Dagger.will_alias(Dagger.aliasing(B_unitupper), Dagger.aliasing(B_unitlower))
    @test Dagger.will_alias(Dagger.aliasing(B_upper), Dagger.aliasing(B_unitupper))
    @test Dagger.will_alias(Dagger.aliasing(B_lower), Dagger.aliasing(B_unitlower))

    @test Dagger.will_alias(Dagger.aliasing(B_upper), Dagger.aliasing(B, Diagonal))
    @test Dagger.will_alias(Dagger.aliasing(B_lower), Dagger.aliasing(B, Diagonal))
    @test !Dagger.will_alias(Dagger.aliasing(B_unitupper), Dagger.aliasing(B, Diagonal))
    @test !Dagger.will_alias(Dagger.aliasing(B_unitlower), Dagger.aliasing(B, Diagonal))

    local t_A, t_B, t_upper, t_unitupper, t_lower, t_unitlower, t_diag
    local t_upper2, t_unitupper2, t_lower2, t_unitlower2
    logs = with_logs() do
        Dagger.spawn_datadeps() do
            t_A = Dagger.@spawn do_nothing(InOut(A))
            t_B = Dagger.@spawn do_nothing(InOut(B))
            t_upper = Dagger.@spawn do_nothing(InOut(B_upper))
            t_unitupper = Dagger.@spawn do_nothing(InOut(B_unitupper))
            t_lower = Dagger.@spawn do_nothing(InOut(B_lower))
            t_unitlower = Dagger.@spawn do_nothing(InOut(B_unitlower))
            t_diag = Dagger.@spawn do_nothing(Deps(B, InOut(Diagonal)))
            t_unitlower2 = Dagger.@spawn do_nothing(InOut(B_unitlower))
            t_lower2 = Dagger.@spawn do_nothing(InOut(B_lower))
            t_unitupper2 = Dagger.@spawn do_nothing(InOut(B_unitupper))
            t_upper2 = Dagger.@spawn do_nothing(InOut(B_upper))
        end
    end
    tid_A, tid_B, tid_upper, tid_unitupper, tid_lower, tid_unitlower, tid_diag =
        task_id.([t_A, t_B, t_upper, t_unitupper, t_lower, t_unitlower, t_diag])
    tid_upper2, tid_unitupper2, tid_lower2, tid_unitlower2 =
        task_id.([t_upper2, t_unitupper2, t_lower2, t_unitlower2])
    tids_all = [tid_A, tid_B, tid_upper, tid_unitupper, tid_lower, tid_unitlower, tid_diag,
                tid_upper2, tid_unitupper2, tid_lower2, tid_unitlower2]
    state = build_dataflow(logs)
    @test test_dataflow(state, FlowCheck(:readwrite, A))
    @test test_dataflow(state, FlowCheck(:readwrite, B))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_upper), FlowCheck(:readwrite, B_unitupper))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_upper), FlowCheck(:readwrite, B_lower))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_lower), FlowCheck(:readwrite, B_unitlower))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_upper), FlowCheck(:readwrite, B_lower),
                               FlowCheck(:readwrite, B, Diagonal))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_lower), FlowCheck(:readwrite, B_unitlower),
                               FlowCheck(:readwrite, B, Diagonal), FlowCheck(:readwrite, B_unitlower))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_lower), FlowCheck(:readwrite, B_unitlower),
                               FlowCheck(:readwrite, B, Diagonal), FlowCheck(:readwrite, B_unitlower), FlowCheck(:readwrite, B_lower))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_upper), FlowCheck(:readwrite, B_unitupper),
                               FlowCheck(:readwrite, B_unitupper))
    @test test_dataflow(state, FlowCheck(:readwrite, B), FlowCheck(:readwrite, B_upper), FlowCheck(:readwrite, B_unitupper),
                               FlowCheck(:readwrite, B, Diagonal), FlowCheck(:readwrite, B_unitupper), FlowCheck(:readwrite, B_upper))

    # Additional aliasing tests
    views_overlap(x, y) = Dagger.will_alias(Dagger.aliasing(x), Dagger.aliasing(y))

    A = wrap_chunk_thunk(identity, B)

    A_r1 = wrap_chunk_thunk(view, A, 1:1, 1:4)
    A_r2 = wrap_chunk_thunk(view, A, 2:2, 1:4)
    B_r1 = wrap_chunk_thunk(view, B, 1:1, 1:4)
    B_r2 = wrap_chunk_thunk(view, B, 2:2, 1:4)

    A_c1 = wrap_chunk_thunk(view, A, 1:4, 1:1)
    A_c2 = wrap_chunk_thunk(view, A, 1:4, 2:2)
    B_c1 = wrap_chunk_thunk(view, B, 1:4, 1:1)
    B_c2 = wrap_chunk_thunk(view, B, 1:4, 2:2)

    A_mid = wrap_chunk_thunk(view, A, 2:3, 2:3)
    B_mid = wrap_chunk_thunk(view, B, 2:3, 2:3)

    @test views_overlap(A_r1, A_r1)
    @test views_overlap(B_r1, B_r1)
    @test views_overlap(A_c1, A_c1)
    @test views_overlap(B_c1, B_c1)

    @test views_overlap(A_r1, B_r1)
    @test views_overlap(A_r2, B_r2)
    @test views_overlap(A_c1, B_c1)
    @test views_overlap(A_c2, B_c2)

    @test !views_overlap(A_r1, A_r2)
    @test !views_overlap(B_r1, B_r2)
    @test !views_overlap(A_c1, A_c2)
    @test !views_overlap(B_c1, B_c2)

    @test views_overlap(A_r1, A_c1)
    @test views_overlap(A_r1, B_c1)
    @test views_overlap(A_r2, A_c2)
    @test views_overlap(A_r2, B_c2)

    for (name, mid) in ((:A_mid, A_mid), (:B_mid, B_mid))
        @test !views_overlap(A_r1, mid)
        @test !views_overlap(B_r1, mid)
        @test !views_overlap(A_c1, mid)
        @test !views_overlap(B_c1, mid)

        @test views_overlap(A_r2, mid)
        @test views_overlap(B_r2, mid)
        @test views_overlap(A_c2, mid)
        @test views_overlap(B_c2, mid)
    end

    @test views_overlap(A_mid, A_mid)
    @test views_overlap(A_mid, B_mid)

    # SubArray hashing
    V = zeros(3)
    Dagger.spawn_datadeps() do
        Dagger.@spawn mut_V!(InOut(view(V, 1:2)))
        Dagger.@spawn mut_V!(InOut(view(V, 2:3)))
    end
    @test fetch(V) == [1, 1, 1]

    # FIXME: Deps

    # Outer Scope
    exec_procs = fetch.(Dagger.spawn_datadeps() do
        [Dagger.@spawn Dagger.task_processor() for i in 1:10]
    end)
    unique!(exec_procs)
    scope = Dagger.get_compute_scope()
    all_procs = vcat([collect(Dagger.get_processors(OSProc(w))) for w in procs()]...)
    scope_procs = filter(proc->!isa(Dagger.constrain(scope, ExactScope(proc)), Dagger.InvalidScope), all_procs)
    for proc in exec_procs
        @test proc in scope_procs
    end
    # The unpinned tasks may all finish on one eligible processor. Exercise
    # each processor in the outer scope with an explicitly placed task.
    scoped_procs = fetch.(Dagger.spawn_datadeps() do
        [Dagger.@spawn scope=ExactScope(proc) Dagger.task_processor() for proc in scope_procs]
    end)
    @test scoped_procs == scope_procs

    # Inner Scope
    @test_throws Dagger.Sch.SchedulingException Dagger.spawn_datadeps() do
        Dagger.@spawn scope=Dagger.ExactScope(Dagger.ThreadProc(1, 5000)) 1+1
    end

    # Field aliasing
    X = Ref(rand(1000))
    @test all(x->x==0, fetch(Dagger.spawn_datadeps() do
        Dagger.@spawn mut_ref!(Deps(X, InOut(:x)))
        Dagger.@spawn getfield(Deps(X, In(:x)), :x)
    end))

    # Add-to-copy
    A = rand(1000)
    B = rand(1000)
    C = rand(1000)
    D = zeros(1000)
    add!(X, Y) = (X .+= Y;)
    expected = (A .+ B) .+ (A .+ C)
    if args_chunks
        A = remotecall_fetch(Dagger.tochunk, args_loc, A)
        B = remotecall_fetch(Dagger.tochunk, args_loc, B)
        C = remotecall_fetch(Dagger.tochunk, args_loc, C)
        D = remotecall_fetch(Dagger.tochunk, args_loc, D)
    elseif args_thunks
        A = Dagger.@spawn scope=Dagger.scope(worker=args_loc) copy(A)
        B = Dagger.@spawn scope=Dagger.scope(worker=args_loc) copy(B)
        C = Dagger.@spawn scope=Dagger.scope(worker=args_loc) copy(C)
        D = Dagger.@spawn scope=Dagger.scope(worker=args_loc) copy(D)
    end
    Dagger.spawn_datadeps() do
        Dagger.@spawn add!(InOut(B), In(A))
        Dagger.@spawn add!(InOut(C), In(A))
        Dagger.@spawn add!(InOut(C), In(B))
        Dagger.@spawn copyto!(Out(D), In(C))
    end
    @test isapprox(fetch(C), expected)
    @test isapprox(fetch(D), expected)

    # Tree reduce
    As = [rand(1000) for _ in 1:1000]
    expected = reduce((x,y)->x .+ y, As)
    if args_chunks
        As = map(A->remotecall_fetch(Dagger.tochunk, args_loc, A), As)
    elseif args_thunks
        As = map(A->(Dagger.@spawn scope=Dagger.scope(worker=args_loc) copy(A)), As)
    end
    Dagger.spawn_datadeps() do
        to_reduce = Vector[]
        push!(to_reduce, As)
        while !isempty(to_reduce)
            As = pop!(to_reduce)
            n = length(As)
            if n == 2
                Dagger.@spawn Base.mapreducedim!(identity, +, InOut(As[1]), In(As[2]))
            elseif n > 2
                push!(to_reduce, [As[1], As[div(n,2)+1]])
                push!(to_reduce, As[1:div(n,2)])
                push!(to_reduce, As[div(n,2)+1:end])
            end
        end
    end
    @test isapprox(fetch(As[1]), expected)

    # Cholesky
    m, n = 1000, 1000
    nb = 100
    mt, nt = fld(m+nb-1, nb), fld(n+nb-1, nb)
    M_dense = rand(m, n)
    # Make M positive definite
    M_dense = M_dense * M_dense'
    expected = copy(M_dense); LAPACK.potrf!('L', expected)
    M = [M_dense[i:(i+nb-1), j:(j+nb-1)] for i in 1:nb:m, j in 1:nb:n]
    if args_chunks
        M = map(m->remotecall_fetch(Dagger.tochunk, args_loc, m), M)
    elseif args_thunks
        M = map(m->(Dagger.@spawn scope=Dagger.scope(worker=args_loc) copy(m)), M)
    end
    Dagger.spawn_datadeps() do
        for k in range(1, mt)
            Dagger.@spawn LAPACK.potrf!('L', InOut(M[k, k]))
            for _m in range(k+1, mt)
                Dagger.@spawn BLAS.trsm!('R', 'L', 'T', 'N', 1.0, In(M[k, k]), InOut(M[_m, k]))
            end
            for _n in range(k+1, nt)
                Dagger.@spawn BLAS.syrk!('L', 'N', -1.0, In(M[_n, k]), 1.0, InOut(M[_n, _n]))
                for _m in range(_n+1, mt)
                    Dagger.@spawn BLAS.gemm!('N', 'T', -1.0, In(M[_m, k]), In(M[_n, k]), 1.0, InOut(M[_m, _n]))
                end
            end
        end
    end
    for i in 1:nb:m, j in 1:nb:n
        M_dense[i:(i+nb-1), j:(j+nb-1)] .= fetch(M[div(i,nb)+1, div(j,nb)+1])
    end
    @test isapprox(M_dense, expected)
end

@testset "Read-only data is copied once per space" begin
    # A copy only adds a replica; only a write makes other replicas stale.
    # Copies used to be decided from the write history alone, which records a
    # copy as a write in its destination space, so a tile read on workers
    # 3, 4, 3, 4 bounced between them: four copies for the two it needed.
    if nprocs() >= 4
        @testset "hierarchical=$hier" for hier in (false, true)
            A = Dagger.@spawn scope=Dagger.scope(worker=2) rand(4, 4)
            wait(A)
            logs = with_logs() do
                Dagger.with(Dagger.DATADEPS_HIERARCHICAL => hier) do
                    Dagger.spawn_datadeps() do
                        for w in (3, 4, 3, 4)
                            Dagger.@spawn scope=Dagger.scope(worker=w) sum(Dagger.In(A))
                        end
                    end
                end
            end
            ncopies = 0
            for w in keys(logs), ev in logs[w][:core]
                ev.category == :datadeps_copy && ev.kind == :finish && (ncopies += 1)
            end
            @test ncopies == 2
        end
    end
end

@testset "$args_mode Data" for args_mode in (:Raw, :Chunk, :Thunk)
    args_chunks = args_mode == :Chunk
    args_thunks = args_mode == :Thunk
    for nw in (1, 2)
        args_loc = nw == 2 ? 2 : 1
        for nt in (1, 2)
            if nprocs() >= nw && Threads.nthreads() >= nt
                @testset "$nw Workers, $nt Threads" begin
                    Dagger.with_options(;scope=Dagger.scope(workers=1:nw, threads=Dagger.default_pool_tids()[1:nt])) do
                        test_datadeps(;args_chunks, args_thunks, args_loc)
                    end
                end
            end
        end
    end
end

# Bare sparse arguments
#
# A `SparseMatrixCSC` (or Finch tensor, or GPU CSC) passed straight to a
# Datadeps task is not something Datadeps can track: it is an immutable struct
# whose storage is reallocated on write, so it has neither a stable identity for
# whole-object aliasing nor a usable data pointer for the span machinery.
# Datadeps adopts read-only ones into a `DSparseArray` and rejects writes.

include(joinpath(@__DIR__, "array", "sparse_defs.jl"))

@testset "Bare Sparse Arguments" begin
    @testset "wraps_as_sparse_tile trait" begin
        @test Dagger.wraps_as_sparse_tile(sprand(4, 4, 0.5))
        @test Dagger.wraps_as_sparse_tile(sprand(4, 0.5))
        @test !Dagger.wraps_as_sparse_tile(rand(4, 4))
        # Already-wrapped containers are tracked directly, not re-wrapped.
        @test !Dagger.wraps_as_sparse_tile(Dagger.DSparseArray(sprand(4, 4, 0.5)))
    end

    @testset "maybe_wrap_tile takes a private copy" begin
        S = sprand(6, 6, 0.4)
        W = Dagger.maybe_wrap_tile(S)
        @test W isa Dagger.DSparseMatrix
        @test W.mat == S

        # The wrapper must share no storage with `S`. A `DSparseArray`'s
        # aliasing identity is the wrapper's own `objectid`, so two wrappers
        # over shared storage look disjoint to Datadeps -- which frees its
        # region-internal slots eagerly, making this a use-after-free rather
        # than merely a stale read.
        @test W.mat !== S
        @test W.mat.colptr !== S.colptr
        @test W.mat.rowval !== S.rowval
        @test W.mat.nzval !== S.nzval

        # Dense tiles keep the plain-copy behavior.
        A = rand(4, 4)
        @test Dagger.maybe_wrap_tile(A) == A
        @test Dagger.maybe_wrap_tile(A) !== A
    end

    # The task sees the adopted wrapper, exactly as it would for a tile of a
    # sparse `DArray`. Run across one and two workers so the cross-worker move
    # of the adopted container is exercised too. (The same body runs under MPI
    # in `test/mpi/cpu.jl`.)
    @testset "adoption, $nw worker(s)" for nw in (1, 2)
        nprocs() >= nw || continue
        test_sparse_bare_args(; scope=Dagger.scope(workers=1:nw))
    end

    @testset "read-only sparse vector" begin
        sv = sprand(16, 0.5)
        total = nothing
        Dagger.spawn_datadeps() do
            total = Dagger.@spawn sparse_defs_nzsum(In(sv))
        end
        @test fetch(total) ≈ sum(sv)
    end
end

include("field_deps_defs.jl")
@testset "Nested field remainder payload" test_nested_field_remainders()

# The same body runs under MPI from test/mpi/cpu.jl.
@testset "Isbits Field Dependencies" begin
    on(w) = Dagger.scope(worker=w)
    @testset "hierarchical=$hierarchical" for hierarchical in (false, true)
        @testset "in place" test_isbits_field_writes(; hierarchical, scope=on(1))
        @testset "reference fields in place" test_reference_field_writes(; hierarchical, scope=on(1))
        @testset "nested fields in place" test_nested_field_writes(; hierarchical, scope=on(1))
        if nprocs() >= 3
            w1, w2 = workers()[1], workers()[2]
            @testset "on another worker" test_isbits_field_writes(; hierarchical, scope=on(w1))
            @testset "read on a third worker" test_isbits_field_writes(; hierarchical, scope=on(w1), reader_scope=on(w2))
            @testset "reference fields across workers" test_reference_field_writes(; hierarchical, scope=on(w1), reader_scope=on(w2))
            @testset "nested fields across workers" test_nested_field_writes(; hierarchical, scope=on(w1), reader_scope=on(w2))
        end
    end
end

include("noaliasing_defs.jl")
@testset "Private by-value slots cannot be reused" begin
    private = Dagger.ArgumentWrapper(Dagger.tochunk(noalias_tiles(8)), identity)
    ordinary = Dagger.ArgumentWrapper(Dagger.tochunk(zeros(8)), identity)
    infos = Dict(private => Dagger.AliasingWrapper(Dagger.NoAliasing()),
                 ordinary => Dagger.AliasingWrapper(Dagger.aliasing(ordinary.arg)))
    @test isempty(Dagger.slot_reuse_eligible_args((private,)))
    eligible = Dagger.slot_reuse_eligible_args((private, ordinary), infos)
    @test !(Dagger._identity_hash(private.arg) in eligible)
    @test Dagger._identity_hash(ordinary.arg) in eligible
end
@testset "Bounded escaped-storage inspection" test_noaliasing_retention_budget()
@testset "Pending handles retain escaped storage" test_noaliasing_pending_handles()

# The same bodies run under MPI from test/mpi/noaliasing_args.jl.
@testset "NoAliasing Arguments" begin
    on(w) = Dagger.scope(worker=w)
    @testset "$(nameof(mk)), hierarchical=$hierarchical" for mk in (noalias_val, noalias_wrap), hierarchical in (false, true)
        @testset "write access is rejected" begin
            test_noaliasing_write_rejected(; mk, hierarchical, scope=on(1))
        end
        mk === noalias_val && @testset "write access to an immutable isbits field is rejected" begin
            test_immutable_field_write_rejected(; hierarchical, scope=on(1))
        end
        @testset "in place" begin
            test_noaliasing_args(; mk, hierarchical, src_scope=_->on(1), dst_scope=_->on(1))
        end
        if nprocs() >= 3
            w1, w2 = workers()[1], workers()[2]
            @testset "in place, on a worker" begin
                test_noaliasing_args(; mk, hierarchical, src_scope=_->on(w1), dst_scope=_->on(w1))
            end
            # Every value lands in the same destination space, each needing a
            # slot of its own there.
            @testset "across memory spaces" begin
                test_noaliasing_args(; mk, hierarchical, src_scope=_->on(w1), dst_scope=_->on(w2))
            end
            @testset "across memory spaces, mixed" begin
                test_noaliasing_args(; mk, hierarchical, nvals=6,
                                     src_scope=i->on(isodd(i) ? 1 : w1),
                                     dst_scope=i->on(isodd(i) ? w2 : 1))
            end
        end
    end

    if nprocs() >= 3
        @testset "passed by value across memory spaces, hierarchical=$hierarchical" for hierarchical in (false, true)
            w1, w2 = workers()[1], workers()[2]
            test_noaliasing_by_value(; hierarchical, src_scope=on(w1), dst_scope=on(w2))
            test_noaliasing_by_value(; hierarchical, src_scope=on(w1), dst_scope=on(1))
        end
        @testset "unkeyed copies are freed, hierarchical=$hierarchical" for hierarchical in (false, true)
            w1, w2 = workers()[1], workers()[2]
            test_noaliasing_copy_freed(; hierarchical, src_scope=on(w1), dst_scope=on(w2))
            test_noaliasing_copy_freed(; hierarchical, src_scope=on(w1), dst_scope=on(1))
            test_noaliasing_copy_freed(; hierarchical, src_scope=on(w1), dst_scope=on(w2),
                                      mk=noalias_view_tiles, reader=noalias_view_keep!)
            test_noaliasing_returns(; hierarchical, src_scope=on(w1), dst_scope=on(w2))
            test_noaliasing_returns(; hierarchical, src_scope=on(w1), dst_scope=on(1))
        end
    end

    @testset "unkeyed slot construction" begin
        accel = Dagger.current_acceleration()
        backing = Dagger.tochunk(Dagger.AliasedObjectCacheStore(accel))
        x = Dagger.tochunk(noalias_val(1))
        space = Dagger.memory_space(x)
        # In its own space the value is its own slot, never a copy: a copy
        # there would not be copied back after a write.
        cache = Dagger.AliasedObjectCache(accel, space, backing)
        @test Dagger.aliased_object!(_->error("copied an in-place value"), cache, x) === x
        # Elsewhere, a copy made in the wrong space is caught, as on the
        # cached path.
        if nprocs() >= 2
            other = Dagger.CPURAMMemorySpace(workers()[1])
            other_cache = Dagger.AliasedObjectCache(accel, other, backing)
            @test_throws AssertionError Dagger.aliased_object!(
                _->Dagger.tochunk(noalias_val(2)), other_cache, x)

            # A copy is recorded for freeing at region end; the argument's own
            # payload, should a move ever hand it back, never is.
            store = Dagger.unwrap(backing)
            proc = first(Dagger.processors(other))
            y = Dagger.aliased_object!(_->Dagger.tochunk(Dagger.unwrap(x), proc, other), other_cache, x)
            @test Dagger.unwrap(y) === Dagger.unwrap(x)
            @test isempty(store.keys)
            y = Dagger.aliased_object!(_->Dagger.tochunk(noalias_val(1), proc, other), other_cache, x)
            @test only(store.keys) isa Dagger.CopyKey
            @test store.values[other][only(store.keys)] === y
        end
    end
end

# Custom scheduler tests

struct DummyErrorScheduler <: Dagger.DataDepsScheduler end
struct DummySchedulerError <: Exception end
function Dagger.datadeps_schedule_task(::DummyErrorScheduler, state, all_procs, all_scope, task_scope, spec, task)
    throw(DummySchedulerError())
end

# Shared workload for the per-scheduler tests below. Kernels are `@everywhere`
# because a scheduler is free to place any of them on any worker -- which is
# the entire point of the exercise.
@everywhere sched_fill_tile!(y, v) = (fill!(y, v); nothing)
@everywhere sched_axpy_tile!(y, x, a) = (y .+= a .* x; nothing)
@everywhere sched_scale_tile!(y, a) = (y .*= a; nothing)
@everywhere sched_accum_tile!(acc, x) = (acc[1] += sum(x); nothing)
@everywhere sched_where(_) = Dagger.task_processor()

const SCHED_NT = 4      # tiles
const SCHED_TILE = 32   # elements per tile

sched_region_args() = ([zeros(SCHED_TILE) for _ in 1:SCHED_NT], zeros(1))

"""
    sched_region!(C, acc; spawn::Bool)

One region's worth of work, or -- with `spawn=false` -- the plain sequential
Julia that must produce the identical answer.

Shaped to be hostile to a broken scheduler rather than merely non-trivial:

- every `C[j]` is written by four separate tasks in sequence (`Out`, then
  three `InOut`s), so a lost or reordered write-after-write shows up in the
  result rather than being masked;
- `acc` is `InOut` in every tile's last task, which serializes across tiles
  and therefore forces the copy-back/copy-to path whenever consecutive tiles
  land in different memory spaces;
- the constants depend on both `j` and `k`, so a task placed correctly but
  fed a stale replica of `C[j]` produces a wrong number rather than a
  coincidentally-equal one.

`spawn_datadeps` guarantees results equivalent to sequential execution in
submission order, so `spawn=false` is a genuine oracle, not an approximation.
"""
function sched_region!(C, acc; spawn::Bool)
    for j in 1:SCHED_NT
        if spawn
            Dagger.@spawn sched_fill_tile!(Out(C[j]), Float64(j))
        else
            sched_fill_tile!(C[j], Float64(j))
        end
        for k in 1:3
            a = 1 / (j + k)
            if spawn
                Dagger.@spawn sched_axpy_tile!(InOut(C[j]), In(C[mod1(j + k, SCHED_NT)]), a)
            else
                sched_axpy_tile!(C[j], C[mod1(j + k, SCHED_NT)], a)
            end
        end
        if spawn
            Dagger.@spawn sched_scale_tile!(InOut(C[j]), 0.5)
            Dagger.@spawn sched_accum_tile!(InOut(acc), In(C[j]))
        else
            sched_scale_tile!(C[j], 0.5)
            sched_accum_tile!(acc, C[j])
        end
    end
    return
end

@testset "Custom Schedulers" begin
    @testset "DummyErrorScheduler" begin
        # Test that our custom scheduler is actually called by Datadeps
        @test_throws DummySchedulerError Dagger.spawn_datadeps(; scheduler=DummyErrorScheduler()) do
            Dagger.@spawn 1 + 1
        end
    end

    @testset "$sched_name" for (sched_name, make_sched) in
            ("RoundRobinScheduler" => Dagger.RoundRobinScheduler,
             "NaiveScheduler"      => Dagger.NaiveScheduler,
             "UltraScheduler"      => Dagger.UltraScheduler)
        @testset "Smoke" begin
            A = rand(10)
            result = Dagger.spawn_datadeps(; scheduler=make_sched()) do
                Dagger.@spawn sum(In(A))
            end
            @test fetch(result) ≈ sum(A)
        end

        # The real test. A single read-only `sum(In(A))` cannot distinguish a
        # scheduler that works from one that returns an arbitrary processor:
        # there is nothing to order and nothing to copy back, so *any*
        # placement produces the right answer. `sched_region!` below is
        # write-heavy and cross-tile-serialized, so it is only correct if the
        # scheduler's placement, the resulting copies, and the dependency
        # ordering all hold together.
        @testset "Multi-task, mixed read/write" begin
            for hierarchical in (true, false)
                @testset "hierarchical=$hierarchical" begin
                    C, acc = sched_region_args()
                    C_ref, acc_ref = sched_region_args()
                    sched_region!(C_ref, acc_ref; spawn=false)
                    Dagger.spawn_datadeps(; scheduler=make_sched(), hierarchical) do
                        sched_region!(C, acc; spawn=true)
                    end
                    @test C ≈ C_ref
                    @test acc ≈ acc_ref
                end
            end
        end

        # A scheduler that always returned the same processor would still pass
        # the correctness tests above, so assert placement actually spreads.
        #
        # `hierarchical=false` deliberately. Under the default hierarchical
        # partitioner this measures the *partitioner*, not the scheduler:
        # `partition_dag` assigns each task to the owner holding the most of
        # its argument data before any scheduler runs, and these tiles are all
        # freshly allocated on worker 1, so every task is (correctly, for a
        # locality heuristic) partitioned onto worker 1 and every scheduler --
        # including plain round robin -- returns one processor. Measured with
        # 4 workers x 1 thread: all three schedulers place all 16 tasks on
        # `ThreadProc(1, 1)` with `hierarchical=true`. See the report in the
        # commit message for why that is the partitioner's call to make.
        #
        # Skipped when there is only one processor to spread *over*, which is
        # a property of how the suite was invoked, not of the scheduler.
        #
        # What counts as "spread" depends on the invocation, and getting this
        # wrong makes the test lie about `NaiveScheduler`. With more than one
        # memory space present, the meaningful question is whether tasks reach
        # more than one *space*: `NaiveScheduler` never sends one across (see
        # below), but `estimate_task_costs` shuffles equally-costly processors
        # with `randperm!`, so it does scatter over the threads of whichever
        # single worker it picked -- which looks like spreading and isn't. With
        # only one space, that shuffle is the only spreading available to
        # anyone and processor identity is the right measure.
        @testset "Uses more than one processor (flat path)" begin
            all_procs = collect(Dagger.all_processors())
            spaces = unique(only(Dagger.memory_spaces(p)) for p in all_procs)
            multi_space = length(spaces) > 1
            if length(all_procs) < 2
                @test_skip "Needs >1 processor (more workers, or -t 2+)"
            else
                tiles = [rand(64) for _ in 1:16]
                tasks = Dagger.spawn_datadeps(; scheduler=make_sched(), hierarchical=false) do
                    map(t->Dagger.@spawn(sched_where(In(t))), tiles)
                end
                placed = fetch.(tasks)
                spread = if multi_space
                    length(unique(only(Dagger.memory_spaces(p)) for p in placed)) > 1
                else
                    length(unique(placed)) > 1
                end
                if make_sched === Dagger.NaiveScheduler && multi_space
                    # Known and inherent, not a regression: `NaiveScheduler`
                    # costs every task against the *live* scheduler's pressure,
                    # which planning does not move -- only tasks that have
                    # actually run do. With every tile resident on worker 1,
                    # `estimate_task_costs` charges every other worker a
                    # cross-worker transfer plus the fixed 1ms task-transfer
                    # cost, for every task, so worker 1 wins all 16 times.
                    # `@test_broken` rather than a skip so this flags if the
                    # scheduler ever grows a memory of its own decisions.
                    @test_broken spread
                else
                    @test spread
                end
            end
        end

        # Placement must respect a per-task scope, not just the region-wide
        # one: `all_procs` is pre-filtered by the region scope, but a
        # `scope=`/`compute_scope=` on an individual `@spawn` is handed to the
        # scheduler as `task_scope`, and honoring it is the scheduler's job.
        # Both `NaiveScheduler` and `UltraScheduler` used to ignore it
        # entirely and hand back whatever their cost model ranked first, which
        # `distribute_task!` then rejected with an `InvalidScope` -- a region
        # failing on a constraint that was perfectly satisfiable.
        #
        # Pinned to the *last* processor rather than the first, and run on the
        # flat path, so the answer can't be right by accident: the data all
        # starts on worker 1, so "wherever the data is" and "whatever comes
        # first in `all_procs`" are both the wrong answer here.
        @testset "Respects a per-task scope" begin
            if length(Dagger.all_processors()) < 2
                @test_skip "Needs >1 processor (more workers, or -t 2+)"
            else
                pinned = last(sort!(collect(Dagger.all_processors()); by=repr))
                tiles = [rand(64) for _ in 1:8]
                tasks = Dagger.spawn_datadeps(; scheduler=make_sched(), hierarchical=false) do
                    map(tiles) do t
                        Dagger.@spawn scope=Dagger.ExactScope(pinned) sched_where(In(t))
                    end
                end
                @test all(==(pinned), fetch.(tasks))
            end
        end
    end

    # `UltraScheduler` is the only one of the three that simulates the region
    # it is planning, so it is the only one whose decisions are worth
    # inspecting directly. These are white-box assertions about the model, run
    # against the same synthetic setup `datadeps_locality.jl` uses.
    @testset "UltraScheduler placement model" begin
        if length(Dagger.all_processors()) < 2
            @test_skip "Needs >1 processor (more workers, or -t 2+)"
        else
            all_procs = sort!(collect(Dagger.all_processors()); by=repr)
            all_scope = Dagger.UnionScope(map(Dagger.ExactScope, all_procs))
            state = Dagger.DataDepsState()
            probe = Dagger.@spawn 1 + 1
            fetch(probe)
            spec = Dagger.DTaskSpec(Dagger.Argument[Dagger.Argument(1, sched_where),
                                                     Dagger.Argument(2, In(rand(8)))],
                                    Dagger.Options())

            # Every task costs the same (nothing has been measured, so they
            # all get the placeholder) and nothing is resident anywhere, so
            # earliest-finish-time reduces to strict round robin over
            # `all_procs` -- the same load-spreading round robin does, but
            # arrived at by simulation rather than by rotation.
            sched = Dagger.UltraScheduler()
            n = length(all_procs)
            placed = map(1:(2n)) do _
                Dagger.datadeps_schedule_task(sched, state, all_procs, all_scope,
                                              all_scope, spec, probe)
            end
            @test placed == vcat(all_procs, all_procs)

            # Placement is a pure function of the scheduler's state, so a
            # fresh shard (what `similar` hands each hierarchical partition)
            # must replay identically rather than continuing the first one.
            sched2 = Base.similar(sched)
            @test sched2 !== sched
            replayed = map(1:n) do _
                Dagger.datadeps_schedule_task(sched2, state, all_procs, all_scope,
                                              all_scope, spec, probe)
            end
            @test replayed == all_procs

            # Pinning every task to one processor must not silently spill onto
            # another just because that one now looks less loaded.
            pinned = all_procs[end]
            sched3 = Dagger.UltraScheduler()
            pinned_scope = Dagger.ExactScope(pinned)
            @test all(1:(2n)) do _
                Dagger.datadeps_schedule_task(sched3, state, all_procs, all_scope,
                                              pinned_scope, spec, probe) === pinned
            end
        end
    end
end

@everywhere read_only_sum(X) = (sum(X); nothing)
@testset "A copied replica is not copied again, hierarchical=$hierarchical" for hierarchical in (false, true)
    # A copy leaves the history holding only the copy into its destination, so
    # a reader in the *other* space used to see "the owner is over there" and
    # copy the unchanged data back, and again forward for the next reader.
    if nprocs() >= 2
        w_home = myid()
        w_other = first(workers())
        @test w_home != w_other
        A = rand(4, 4)
        logs = with_logs() do
            Dagger.spawn_datadeps(; hierarchical) do
                for i in 1:6
                    w = isodd(i) ? w_other : w_home
                    Dagger.@spawn scope=Dagger.scope(worker=w) read_only_sum(In(A))
                end
            end
        end
        ncopies = 0
        for wl in keys(logs)
            _logs = logs[wl]
            for idx in 1:length(_logs[:core])
                core_log = _logs[:core][idx]
                if core_log.category == :datadeps_copy && core_log.kind == :finish
                    ncopies += 1
                end
            end
        end
        @test ncopies == 1

        # A write invalidates the other replica: the next reader there copies again.
        B = zeros(4, 4)
        logs = with_logs() do
            Dagger.spawn_datadeps(; hierarchical) do
                Dagger.@spawn scope=Dagger.scope(worker=w_other) read_only_sum(In(B))
                Dagger.@spawn scope=Dagger.scope(worker=w_home) mut_V!(InOut(B))
                Dagger.@spawn scope=Dagger.scope(worker=w_other) read_only_sum(In(B))
                Dagger.@spawn scope=Dagger.scope(worker=w_home) read_only_sum(In(B))
            end
        end
        ncopies = 0
        for wl in keys(logs)
            _logs = logs[wl]
            for idx in 1:length(_logs[:core])
                core_log = _logs[:core][idx]
                if core_log.category == :datadeps_copy && core_log.kind == :finish
                    ncopies += 1
                end
            end
        end
        # copy out, (write at home), copy out again after the write
        @test ncopies == 2
        @test all(==(1), B)
    end
end

@testset "Current replicas still prune obsolete history" begin
    state = Dagger.DataDepsState()
    A, B = zeros(8), zeros(8)
    arg, replica = Dagger.tochunk(A), Dagger.tochunk(B)
    origin = Dagger.memory_space(arg)
    # Seed a second space's metadata directly: this fixture tests the history
    # walk without doing any remote copies or accessing these pointer spans.
    remote = Dagger.CPURAMMemorySpace(myid() + 1)
    arg_w = Dagger.ArgumentWrapper(arg, identity)
    state.arg_origin[arg] = origin
    state.remote_arg_to_original[arg] = arg
    local_ainfo = Dagger.populate_argument_info!(state, arg_w, origin)
    replica_w = Dagger.ArgumentWrapper(replica, identity)
    remote_ainfo = Dagger.AliasingWrapper(Dagger.ObjectAliasing(
        Dagger.RemotePtr{Cvoid}(UInt(pointer(B)), remote), sizeof(B)))
    state.remote_arg_w[arg_w][remote] = replica_w
    state.ainfo_cache[replica_w] = remote_ainfo
    state.ainfo_arg[remote_ainfo] = Set((replica_w,))
    state.remote_arg_to_original[replica] = arg
    task = Dagger.@spawn identity(1)
    fetch(task)
    older = Dagger.HistoryEntry(remote_ainfo, remote, 1, task)
    # The latest event is a copy into the replica; the origin remains current.
    latest = Dagger.HistoryEntry(remote_ainfo, remote, 2, task)
    state.arg_history[arg_w] = fill(older, 100000)
    push!(state.arg_history[arg_w], latest)
    state.arg_current[arg_w] = Set{Dagger.MemorySpace}((origin,))
    remainder, cutoff = Dagger.compute_remainder_for_arg!(state, origin, arg_w, 3)
    @test remainder isa Dagger.NoAliasing && cutoff == 0
    Dagger.truncate_history!(state, arg_w)
    @test state.arg_history[arg_w] == [latest]
    @test state.arg_current[arg_w] == Set((origin,))
end

@everywhere set_to!(Y, v) = (Y .= v; nothing)
@everywhere collect_view(V) = collect(V)
@testset "First seen after an overlapping write elsewhere: not current at the origin" begin
    # An argument has no `arg_current` entry until something writes or copies
    # it, but an overlapping write made before it was first seen is already in
    # its history. Its origin must not be taken as current then: copies are
    # skipped on the strength of `arg_current`, so the reader would see stale data.
    if nprocs() >= 2
        w_home = myid()
        w_b = first(workers())
        # Task-write path: W (inside V) is written at V's origin, which used to
        # mark V current there although M's write on `w_b` overlaps V.
        X = zeros(10)
        M = view(X, 1:5); V = view(X, 2:4); W = view(X, 3:3)
        r = Ref{Any}()
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=Dagger.scope(worker=w_b) set_to!(InOut(M), 1.0)
            Dagger.@spawn scope=Dagger.scope(worker=w_b) collect_view(In(V))  # V first seen; no copy needed on w_b
            Dagger.@spawn scope=Dagger.scope(worker=w_home) set_to!(InOut(W), 2.0)
            r[] = Dagger.@spawn scope=Dagger.scope(worker=w_home) collect_view(In(V))
        end
        @test fetch(r[]) == [1.0, 2.0, 1.0]
        @test X[1:6] == [1.0, 1.0, 2.0, 1.0, 1.0, 0.0]
    end
    if nprocs() >= 3
        w_home = myid()
        w_b, w_c = workers()[1], workers()[2]
        # Copy path: V is first seen when it is copied to `w_c`, which used to
        # list V's origin as current alongside `w_c`.
        X = zeros(10)
        M = view(X, 1:5); V = view(X, 2:4)
        r = Ref{Any}()
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=Dagger.scope(worker=w_b) set_to!(InOut(M), 1.0)
            Dagger.@spawn scope=Dagger.scope(worker=w_c) collect_view(In(V))  # V first seen; copied to w_c
            r[] = Dagger.@spawn scope=Dagger.scope(worker=w_home) collect_view(In(V))
        end
        @test fetch(r[]) == [1.0, 1.0, 1.0]
        @test X[1:6] == [1.0, 1.0, 1.0, 1.0, 1.0, 0.0]
    end
end

# Regression tests for the free-syncdeps hole: `gather_free_syncdeps!`
# (src/datadeps/aliasing.jl) must never hand back an empty syncdep set while
# some task could still be reading or writing the buffer about to be freed.
# Previously, the region barrier at the end of `spawn_datadeps` hid this --
# every task had already retired by the time the free loop ran -- but that
# cover disappears once frees can be deferred, so it needs to be correct on
# its own merits.
@testset "gather_free_syncdeps!" begin
    @testset "overlap search finds a live writer" begin
        # A buffer that is not itself a tracked slot (the shared parent behind
        # a view, say) is not in `chunk_to_ainfos`, and its object-cache *key*
        # ainfo describes the source object in the source space, so it can
        # never overlap a destination-space ainfo. Driving the lookup from the
        # buffer's own recorded aliasing must find the overlapping writer.
        state = Dagger.DataDepsState()

        # A directly-tracked ainfo (as if some task took `In`/`Out` of a view
        # over part of `A`) with a live writer recorded against it.
        A = zeros(8)
        view_ainfo = Dagger.AliasingWrapper(Dagger.aliasing(view(A, 1:4)))
        push!(state.ainfos_lookup, view_ainfo)
        state.ainfos_readers[view_ainfo] = Pair{Dagger.DTask,Int}[]
        writer_task = Dagger.@spawn 1 + 1
        fetch(writer_task)
        state.ainfos_owner[view_ainfo] = writer_task => 1

        # The buffer being freed represents *all* of `A` (as the shared parent
        # backing a view would), so it overlaps `view_ainfo` but is not
        # content-identical to it -- `state.ainfos_overlaps` has no entry for
        # it, matching the case that was silently mishandled.
        buf_ainfo = Dagger.AliasingWrapper(Dagger.aliasing(A))
        @test !haskey(state.ainfos_overlaps, buf_ainfo)

        remote_arg = Dagger.tochunk(A)
        space = Dagger.memory_space(remote_arg)
        chunk_to_ainfos = IdDict{Any,Vector{Dagger.AliasingWrapper}}()
        syncdeps = Set{Dagger.ThunkSyncdep}()
        Dagger.gather_free_syncdeps!(state, space, buf_ainfo, remote_arg, 2,
                                     chunk_to_ainfos, syncdeps)

        @test !isempty(syncdeps)
        @test Dagger.ThunkSyncdep(writer_task) in syncdeps
    end

    @testset "a buffer with no recorded aliasing is an error, not a silent free" begin
        # Losing the recorded aliasing must not degrade to an empty syncdep
        # set: that is exactly the use-after-free this path exists to prevent.
        state = Dagger.DataDepsState()
        remote_arg = Dagger.tochunk(zeros(4))
        space = Dagger.memory_space(remote_arg)
        chunk_to_ainfos = IdDict{Any,Vector{Dagger.AliasingWrapper}}()
        @test_throws ErrorException Dagger.gather_free_syncdeps!(
            state, space, nothing, remote_arg, 2, chunk_to_ainfos,
            Set{Dagger.ThunkSyncdep}())
    end

    @testset "buffer underlying shared views" begin
        # End-to-end version of the same hole: two views into disjoint slices
        # of one parent array, each written by a task on the same remote
        # worker. The parent array is moved there exactly once (`move_rewrap`
        # dedups children of both views onto the same object-cache entry), and
        # that shared parent buffer is never itself a direct task argument --
        # it only "underlies" the two view arguments -- so its free syncdeps
        # must be computed via the aliasing-overlap search, not a direct
        # `chunk_to_ainfos` hit. Confirm every `unsafe_free!` task the region
        # emits has a non-empty syncdep set.
        if nprocs() >= 2
            w = workers()[1]
            A = rand(4, 4)
            v1 = view(A, 1:2, :)
            v2 = view(A, 3:4, :)
            old_assert = Dagger.DATADEPS_ASSERT_FREE_SYNCDEPS[]
            Dagger.DATADEPS_ASSERT_FREE_SYNCDEPS[] = true
            logs = try
                with_logs() do
                    Dagger.spawn_datadeps() do
                        Dagger.@spawn scope=Dagger.scope(worker=w) mut_V!(Out(v1))
                        Dagger.@spawn scope=Dagger.scope(worker=w) mut_V!(Out(v2))
                    end
                end
            finally
                Dagger.DATADEPS_ASSERT_FREE_SYNCDEPS[] = old_assert
            end
            @test all(==(1), A)

            free_tids = Int[]
            for wl in keys(logs)
                _logs = logs[wl]
                for idx in 1:length(_logs[:core])
                    core_log = _logs[:core][idx]
                    if core_log.category == :add_thunk && core_log.kind == :start &&
                       _logs[:taskfuncnames][idx] in ("unsafe_free!", "free_unkeyed_copy!")
                        push!(free_tids, _logs[:id][idx].thunk_id::Int)
                    end
                end
            end
            @test !isempty(free_tids)
            for tid in free_tids
                @test !isempty(taskdeps_for_task(logs, tid))
            end
        end
    end
end

@testset "Dagger.synchronize" begin
    # These scenarios select the flat path explicitly. Hierarchical and MPI
    # deferred execution have additional coverage in their own test suites.

    @testset "Empty regions preserve barriers" for hierarchical in (false, true), launch_wait in (false, true)
        source = rand(16)
        destination = zeros(16)
        try
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                Dagger.@spawn copyto!(Out(destination), In(source))
            end
            @test !Dagger.issynchronized()
            result = Dagger.spawn_datadeps(; hierarchical, launch_wait) do
                :empty
            end
            @test result === :empty
            @test Dagger.issynchronized()
            @test destination == source
        finally
            Dagger.synchronize()
        end
    end

    @testset "Empty regions report preceding failures" for hierarchical in (false, true), launch_wait in (false, true)
        try
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                Dagger.@spawn error("empty region failure")
            end
            failure = try
                Dagger.spawn_datadeps(() -> :empty; hierarchical, launch_wait)
            catch err
                err
            end
            @test failure isa Exception
            if failure isa Exception
                @test occursin("empty region failure", sprint(showerror, failure))
            end
            @test Dagger.issynchronized()
        finally
            try
                Dagger.synchronize()
            catch
            end
        end
    end

    @testset "Pipelining across regions" begin
        # Three consecutive regions, none synchronized in between: region N+1's
        # planning must see region N's writes without an intervening flush,
        # and a single trailing `synchronize()` must produce the same result
        # as three fully-synchronous regions would.
        A = rand(64)
        B = zeros(64)
        C = zeros(64)
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn copyto!(Out(B), In(A))
        end
        @test !Dagger.issynchronized()
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn (x -> x .+= 1)(InOut(B))
        end
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn copyto!(Out(C), In(B))
        end
        @test !Dagger.issynchronized()
        Dagger.synchronize()
        @test Dagger.issynchronized()
        @test C == A .+ 1
    end

    @testset "Error locality" begin
        # A throwing task in region 1, with regions 2 and 3 already queued
        # before anyone observes region 1's failure: the eventual report
        # names region 1 specifically (not region 2 or 3, which are perfectly
        # healthy), its backtrace contains region 1's `spawn_datadeps` call
        # site, and -- once the failure has been discovered but deliberately
        # not "handled" (`check_errors=false`) -- the context refuses to plan
        # further work.
        good1 = rand(4)
        good2 = zeros(4)
        region1_line = (@__LINE__) + 1
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn error("region 1 boom")
        end
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn identity(In(good1))
        end
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn copyto!(Out(good2), In(good1))
        end

        # Force discovery without "handling" it (`check_errors=false`): the
        # drain completes (nothing is left in flight, buffers are freed), but
        # the poison stays in place because nobody has actually been shown
        # the error yet -- see `_do_synchronize!`'s docstring.
        Dagger.synchronize(; check_errors=false)
        # Still considered "not synchronized": the drain itself completed
        # (nothing is left in flight, buffers are freed), but `issynchronized`
        # also requires no *unreported* error, and this one deliberately
        # wasn't reported (`check_errors=false`).
        @test !Dagger.issynchronized()

        # A *new* region must now be refused outright.
        threw_poisoned = false
        local poisoned_err
        try
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                Dagger.@spawn identity(In(good1))
            end
        catch err
            threw_poisoned = true
            poisoned_err = err
        end
        @test threw_poisoned
        @test poisoned_err isa Dagger.DataDepsPoisonedError
        @test poisoned_err.region == 1
        @test poisoned_err.bt !== nothing
        @test any(frame -> frame.line == region1_line, poisoned_err.bt)

        # Now actually observe it: the region-1 failure is reported, named,
        # and the poison clears so work can proceed again.
        threw_reported = false
        local reported_err
        try
            Dagger.synchronize()
        catch err
            threw_reported = true
            reported_err = err
        end
        @test threw_reported
        @test reported_err isa Dagger.DataDepsRegionError
        @test reported_err.region == 1
        @test occursin("region 1 boom", sprint(showerror, Dagger.Sch.unwrap_nested_exception(reported_err)))
        @test reported_err.bt !== nothing
        @test any(frame -> frame.line == region1_line, reported_err.bt)

        # Poison cleared: planning works again.
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn identity(In(good1))
        end
        Dagger.synchronize()
        @test Dagger.issynchronized()
    end

    @testset "Task-exit drain" begin
        # A task runs a failing async region and returns without
        # synchronizing -- the error must surface (loudly, via `@error`,
        # since there's nobody left to rethrow into) rather than vanish.
        mktemp() do path, io
            t = redirect_stderr(io) do
                inner = Threads.@spawn begin
                    D = rand(4)
                    Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                        Dagger.@spawn error("task-exit-drain boom")
                    end
                    nothing
                end
                wait(inner)
                # Give the watcher a chance to notice `inner` is done and drain.
                for _ in 1:200
                    sleep(0.02)
                end
                inner
            end
            flush(io)
            captured = read(path, String)
            @test occursin("task-exit-drain boom", captured)
        end
    end

    @testset "Finalizer backstop" begin
        # Drop the task (and its context) reference entirely without ever
        # waiting on it, force GC, and confirm the finalizer reports loudly
        # rather than the process hanging or the failure vanishing silently.
        function make_orphan()
            t = Threads.@spawn begin
                D = rand(4)
                Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                    Dagger.@spawn error("finalizer boom")
                end
                nothing
            end
            wait(t)
            return nothing
        end
        mktemp() do path, io
            redirect_stderr(io) do
                make_orphan()
                GC.gc(true)
                GC.gc(true)
                sleep(0.5)
            end
            flush(io)
            captured = read(path, String)
            # Either the task-exit watcher or the finalizer backstop (whichever
            # gets there first) reports; both are acceptable, the point is that
            # *something* reports and the process doesn't hang.
            @test occursin("finalizer boom", captured) ||
                  occursin("garbage-collected with unresolved work", captured)
        end
    end

    @testset "Multi-task isolation" begin
        # Two tasks, independent async pipelines, disjoint data:
        # `synchronize_task!(t)` on one must not disturb the other.
        A1, B1 = rand(16), zeros(16)
        A2, B2 = rand(16), zeros(16)
        queued1 = Base.Event()
        release1 = Base.Event()
        t1 = Threads.@spawn begin
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                Dagger.@spawn copyto!(Out(B1), In(A1))
            end
            notify(queued1)
            wait(release1)
        end
        wait(queued1)
        @test !istaskdone(t1)

        # A completely independent pipeline on *this* task must not be
        # affected by, or drain, t1's context.
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn copyto!(Out(B2), In(A2))
        end
        Dagger.synchronize()
        @test B2 == A2
        @test !istaskdone(t1) # t1 untouched by our own bare `synchronize`

        Dagger.synchronize_task!(t1)
        notify(release1)
        wait(t1)
        @test B1 == A1

        # Shared argument: `synchronize(A)` must not drain a *different*
        # task's context even when they happen to reference the same data;
        # `synchronize_all!(A)` must drain every registered context.
        Ashared = rand(16)
        Bshared_other = zeros(16)
        Bshared_here = zeros(16)
        queued2 = Base.Event()
        release2 = Base.Event()
        t2 = Threads.@spawn begin
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                Dagger.@spawn copyto!(Out(Bshared_other), In(Ashared))
            end
            notify(queued2)
            wait(release2)
        end
        wait(queued2)
        @test !istaskdone(t2)

        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn copyto!(Out(Bshared_here), In(Ashared))
        end
        Dagger.synchronize(Ashared)
        @test Bshared_here == Ashared
        @test !istaskdone(t2) # a same-named-argument sync on *our* task doesn't touch t2

        Dagger.synchronize_all!(Ashared)
        notify(release2)
        wait(t2)
        @test Bshared_other == Ashared
    end

    @testset "inflight_limit backpressure" begin
        # A tiny watermark forces `apply_inflight_backpressure!` to actually
        # wait mid-planning; correctness (not just that it doesn't hang)
        # is what's being checked here.
        old_limit = Dagger.DATADEPS_INFLIGHT_LIMIT[]
        Dagger.DATADEPS_INFLIGHT_LIMIT[] = 2
        try
            arrs = [zeros(8) for _ in 1:8]
            src = rand(8)
            for arr in arrs
                Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                    Dagger.@spawn copyto!(Out(arr), In(src))
                end
            end
            Dagger.synchronize()
            @test all(arr -> arr == src, arrs)
        finally
            Dagger.DATADEPS_INFLIGHT_LIMIT[] = old_limit
        end
    end

    @testset "Cross-region per-tile syncdeps" begin
        # Two disjoint tiles, each written by region A and read by region B
        # (a *separate*, unsynchronized `spawn_datadeps` call). Since `state`
        # persists across the region boundary, region B's syncdeps must be
        # per-tile: the reader of tile 1 depends on the writer of tile 1
        # only, not on the writer of tile 2 as well. A whole-region barrier
        # could not distinguish this -- it would simply make *everything* in
        # B depend on *everything* in A, and a bug that regressed to
        # per-region granularity would still produce the right answer (the
        # ordering would just be needlessly serialized), so this checks the
        # logged dependency edges directly rather than only the result.
        T1 = zeros(4)
        T2 = zeros(4)
        local tA1, tA2, tB1, tB2
        logs = with_logs() do
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                tA1 = Dagger.@spawn do_nothing(Out(T1))
                tA2 = Dagger.@spawn do_nothing(Out(T2))
            end
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                tB1 = Dagger.@spawn do_nothing(In(T1))
                tB2 = Dagger.@spawn do_nothing(In(T2))
            end
            Dagger.synchronize() # flush both regions before logs are fetched
        end
        tid_A1, tid_A2, tid_B1, tid_B2 = task_id.([tA1, tA2, tB1, tB2])
        deps_B1 = taskdeps_for_task(logs, tid_B1)
        deps_B2 = taskdeps_for_task(logs, tid_B2)
        @test tid_A1 in deps_B1
        @test !(tid_A2 in deps_B1)
        @test tid_A2 in deps_B2
        @test !(tid_A1 in deps_B2)
    end

    @testset "Write-back elision across regions" begin
        # Same argument, used by two consecutive regions on a remote worker.
        # Synchronous (`sync=true`) regions write back to origin at the end
        # of *each* region and then copy to the worker again at the start of
        # the next, so this touches `move!` twice. Deferred (`sync=false`)
        # regions share one persisted `state`: region 2 sees the worker
        # already holds the current replica (`arg_current`) and never emits
        # a copy-to at all, so this exercises `move!` only *once* for the
        # (deferred) final write-back. A correct final result doesn't prove
        # this happened -- either path produces the same numbers -- so this
        # asserts the move-task *count* dropped, which is the mechanism that
        # actually makes cross-region pipelining cheaper.
        if nprocs() >= 2
            count_moves(logs) = count(
                logs[w][:core][idx].category == :add_thunk &&
                logs[w][:core][idx].kind == :start &&
                logs[w][:taskfuncnames][idx] in ("move!", "move_toplevel!")
                for w in keys(logs) for idx in 1:length(logs[w][:core])
            )

            w = workers()[1]
            A_sync = rand(8)
            logs_sync = with_logs() do
                Dagger.spawn_datadeps(; hierarchical=false) do
                    Dagger.@spawn scope=Dagger.scope(worker=w) do_nothing(InOut(A_sync))
                end
                Dagger.spawn_datadeps(; hierarchical=false) do
                    Dagger.@spawn scope=Dagger.scope(worker=w) do_nothing(InOut(A_sync))
                end
            end
            moves_sync = count_moves(logs_sync)

            A_async = rand(8)
            logs_async = with_logs() do
                Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                    Dagger.@spawn scope=Dagger.scope(worker=w) do_nothing(InOut(A_async))
                end
                Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                    Dagger.@spawn scope=Dagger.scope(worker=w) do_nothing(InOut(A_async))
                end
                Dagger.synchronize()
            end
            moves_async = count_moves(logs_async)

            @test moves_async < moves_sync
        end
    end

    @testset "Deferred free racing an in-flight reader" begin
        # The Phase 1 free-syncdeps hole (`gather_free_syncdeps!` emitting an
        # empty syncdep set for a buffer still in use) was masked by the old
        # region barrier: every task had already retired by the time the
        # free loop ran. Under deferral the free for a buffer region 1
        # touched can be computed (and submitted, with syncdeps) *before*
        # region 1's own reader task has necessarily finished -- a real race
        # the barrier used to hide. Run with the debug-mode invariant
        # (`DATADEPS_ASSERT_FREE_SYNCDEPS`) on, which independently re-derives
        # each free's required syncdeps via a linear scan + `will_alias` and
        # `@assert`s the fast path didn't omit one; this would fail loudly
        # (as a task exception surfaced through `synchronize()`) if the hole
        # were still reachable here.
        old_assert = Dagger.DATADEPS_ASSERT_FREE_SYNCDEPS[]
        Dagger.DATADEPS_ASSERT_FREE_SYNCDEPS[] = true
        try
            if nprocs() >= 2
                w = workers()[1]
                A = rand(4, 4)
                v1 = view(A, 1:2, :)
                v2 = view(A, 3:4, :)
                # Two views sharing one parent buffer (per the existing
                # "buffer underlying shared views" test above), but now each
                # view's writer is in its *own*, separately-synchronized
                # region -- so the shared parent's free (computed once both
                # regions' writes are known, via `flush_pending_frees!`) must
                # still find both writers' syncdeps correctly, even though
                # they were queued by two different `spawn_datadeps` calls.
                Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                    Dagger.@spawn scope=Dagger.scope(worker=w) mut_V!(Out(v1))
                end
                Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                    Dagger.@spawn scope=Dagger.scope(worker=w) mut_V!(Out(v2))
                end
                Dagger.synchronize()
                @test all(==(1), A)
            end
        finally
            Dagger.DATADEPS_ASSERT_FREE_SYNCDEPS[] = old_assert
        end
    end

    @testset "Slot reuse plumbing under deferred release" begin
        # `retiring_slots` (context.jl) exists because a region's
        # `SlotReuseRegion` can no longer be released the moment its
        # *planning* finishes: the copy/free tasks that actually touch a
        # checked-out slot can now outlive the region under `sync=false`,
        # and releasing early would let a concurrently-planning later region
        # take a slot those tasks are still writing into. This exercises
        # that plumbing directly against the slot cache.
        #
        # N.B. End-to-end slot reuse (`retain_reusable_slots!`/`reusable_slot`)
        # is currently wired into the *hierarchical* scheduling path only --
        # the flat path this phase's deferral lives on has never called it,
        # independent of this phase -- and hierarchical forces `sync=true`
        # here. So there is not yet a full user-level async program where
        # slot reuse and deferred frees interact; this test covers the
        # mechanism (`retiring_slots` + `release_slot_reuse_region!`) that
        # will matter the moment either gap closes (slot reuse reaching the
        # flat path, or hierarchical planning outliving a region in a later
        # phase).
        data = Dagger.tochunk(rand(4))
        slot = Dagger.tochunk(rand(4))
        space = Dagger.memory_space(data)
        key = (Dagger._identity_hash(data), space)
        try
            region = Dagger.SlotReuseRegion(Set{UInt}([Dagger._identity_hash(data)]))
            Dagger.retain_slot!(region, data, space, slot)

            # Checked out: a fresh region asking for the same key is refused.
            probe() = Dagger.SlotReuseRegion(Set{UInt}([Dagger._identity_hash(data)]))
            @test Dagger.slot_cache_take!(probe(), data, space) === nothing

            ddctx = Dagger.get_context!()
            push!(ddctx.retiring_slots, region)
            # Still not released: nothing has drained it yet.
            @test Dagger.slot_cache_take!(probe(), data, space) === nothing

            Dagger.synchronize()

            # A full drain must have released it: `slot_cache_take!` now
            # succeeds (and immediately re-checks it out).
            @test Dagger.slot_cache_take!(probe(), data, space) === slot
        finally
            Dagger.empty_slot_cache!()
        end
    end

    @testset "Plain @spawn interleaved between async regions" begin
        # A plain (non-Datadeps) `Dagger.@spawn` between two async regions,
        # over the *same* argument. Interop boundary hooks (making a plain
        # task automatically sync against tracked data) are future work
        # (Phase 6); today this only works because the plain task is on the
        # *same* underlying array object and Dagger's normal scheduler
        # dependency tracking (via the shared `DTask`/value handle) still
        # applies -- this documents that today's behavior is correct for
        # that case, not that interop hooks exist yet.
        A = zeros(4)
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn (x -> x .+= 1)(InOut(A))
        end
        Dagger.synchronize() # `A`'s write-back must land before the plain task below touches it directly
        t = Dagger.@spawn (x -> x .+= 1)(A)
        fetch(t)
        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
            Dagger.@spawn (x -> x .+= 1)(InOut(A))
        end
        Dagger.synchronize()
        @test A == fill(3.0, 4)
    end
end
# A memory space and processor defined outside Dagger, as the processor docs
# invite. It relies on the default `move`, which is the identity, so a slot made
# in this space for an argument from host memory is the argument itself.
@everywhere begin
    struct IdentityMoveSpace <: Dagger.MemorySpace
        owner::Int
    end
    struct IdentityMoveProc <: Dagger.Processor
        owner::Int
    end
    Dagger.get_parent(proc::IdentityMoveProc) = Dagger.OSProc(proc.owner)
    Dagger.root_worker_id(space::IdentityMoveSpace) = space.owner
    Dagger.memory_spaces(proc::IdentityMoveProc) = Set([IdentityMoveSpace(proc.owner)])
    Dagger.processors(space::IdentityMoveSpace) = Set([IdentityMoveProc(space.owner)])
    Dagger.iscompatible_func(::IdentityMoveProc, opts, f) = true
    Dagger.iscompatible_arg(::IdentityMoveProc, opts, x) = true
    Dagger.default_enabled(::IdentityMoveProc) = true
    Dagger.execute!(::IdentityMoveProc, f, args...) = f(args...)
end

@testset "Datadeps never frees the user's own object" begin
    # Datadeps frees only slots it allocated itself. Each case below makes a
    # slot that is the user's object (or holds its payload), in a space other
    # than the one its aliasing was first registered in, and checks that the
    # cache records it as an original -- which the region-end free loop skips --
    # rather than as a Datadeps-allocated copy.
    accel = Dagger.current_acceleration()
    here = Dagger.CPURAMMemorySpace(myid())
    there = IdentityMoveSpace(myid())
    proc = IdentityMoveProc(myid())
    new_cache(space) = (backing = Dagger.tochunk(Dagger.AliasedObjectCacheStore(accel));
                        (Dagger.AliasedObjectCache(accel, space, backing), Dagger.unwrap(backing)))

    @testset "a move that hands back the argument's payload" begin
        x = rand(4)
        key = Dagger.aliasing(accel, x, identity)
        cache, store = new_cache(there)
        y = Dagger.aliased_object!(_->Dagger.tochunk(x, proc, there), cache, x)
        @test Dagger.unwrap(y) === x
        @test Dagger.is_original(store, there, key)

        # A real copy is still Datadeps' to free
        cache, store = new_cache(there)
        Dagger.aliased_object!(_->Dagger.tochunk(copy(x), proc, there), cache, x)
        @test !Dagger.is_original(store, there, key)
    end

    @testset "a slot that is the argument itself" begin
        # Two arguments with the same aliasing, labelled in different spaces of
        # one process (as `transpose(X)`, which defaults to the host space, and
        # a device array `X` are). The second one's in-place slot is itself.
        x = rand(4)
        x_there = Dagger.tochunk(x, proc, there)
        x_here = Dagger.tochunk(x)
        key = Dagger.aliasing(accel, x_here, identity)
        backing = Dagger.tochunk(Dagger.AliasedObjectCacheStore(accel))
        store = Dagger.unwrap(backing)
        Dagger.aliased_object!(Returns(x_there), Dagger.AliasedObjectCache(accel, there, backing), x_there)
        y = Dagger.aliased_object!(Returns(x_here), Dagger.AliasedObjectCache(accel, here, backing), x_here)
        @test y === x_here
        @test Dagger.is_original(store, here, key)
    end

    @testset "end to end, with a user-defined processor" begin
        # A Libc-backed array is the one host array `unsafe_free!` releases, and
        # `libc_backed` passes it through `move_rewrap` unchanged.
        Dagger.add_processor_callback!(()->IdentityMoveProc(myid()), :identity_move_proc)
        try
            A = Dagger.alloc_libc_array(Float64, 4)
            fill!(A, 1.0)
            Dagger.spawn_datadeps() do
                Dagger.@spawn scope=Dagger.ExactScope(proc) (x->(x[1] = 2.0; nothing))(InOut(A))
            end
            @test Dagger.is_libc_allocated(A)
            @test A == [2.0, 1.0, 1.0, 1.0]
            Dagger.unsafe_free!(A)
        finally
            Dagger.delete_processor_callback!(:identity_move_proc)
        end
    end
end

# Values whose aliasing carries no identity must get a slot of their own per
# value, and the copies made for another worker must be freed at region end.
@everywhere begin
import Dagger
struct IdlessBuf; part::Int; v::Vector{Float64}; end
Dagger.aliasing(::IdlessBuf) = Dagger.NoAliasing()
Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace, to::IdlessBuf, from::IdlessBuf) = (copyto!(to.v, from.v); nothing)
struct IdlessOuter; x::IdlessBuf; end
Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace, to::IdlessOuter, from::IdlessOuter) = (copyto!(to.x.v, from.x.v); nothing)
idless_check!(out::Vector{Float64}, x::IdlessBuf, expect::Int) = (out[1] = x.part == expect ? 0.0 : 1.0; out[2] = x.part; nothing)
idless_check!(out::Vector{Float64}, x::IdlessOuter, expect::Int) = idless_check!(out, x.x, expect)
end
function count_free_tasks(logs)
    n = 0
    for wl in keys(logs)
        _logs = logs[wl]
        for idx in 1:length(_logs[:core])
            core_log = _logs[:core][idx]
            if core_log.category == :add_thunk && core_log.kind == :start &&
               _logs[:taskfuncnames][idx] in ("unsafe_free!", "free_unkeyed_copy!")
                n += 1
            end
        end
    end
    return n
end
@testset "Identity-less aliasing: own slot per value, copies freed" begin
    @test !Dagger.aliasing_has_identity(Dagger.NoAliasing())
    @test !Dagger.aliasing_has_identity(Dagger.AliasingWrapper(Dagger.NoAliasing()))
    @test !Dagger.aliasing_has_identity(Dagger.aliasing(IdlessOuter(IdlessBuf(1, zeros(1)))))
    @test Dagger.aliasing_has_identity(Dagger.aliasing(zeros(2)))
    if nprocs() >= 2
        w = workers()[1]
        for mk in (IdlessBuf, p -> IdlessOuter(IdlessBuf(p, fill(Float64(p), 4))))
            mkv = mk === IdlessBuf ? (p -> IdlessBuf(p, fill(Float64(p), 4))) : mk
            P = 3
            # Built on the driver so every value has to cross to the worker.
            vals = [Dagger.@spawn(scope=Dagger.scope(worker=1), mkv(i)) for i in 1:P]
            outs = [zeros(2) for _ in 1:P]
            old_reuse = Dagger.DATADEPS_SLOT_REUSE[]
            Dagger.DATADEPS_SLOT_REUSE[] = false
            logs = try
                with_logs() do
                    Dagger.spawn_datadeps() do
                        for i in 1:P
                            Dagger.@spawn scope=Dagger.scope(worker=w) idless_check!(Dagger.InOut(outs[i]), vals[i], i)
                        end
                    end
                end
            finally
                Dagger.DATADEPS_SLOT_REUSE[] = old_reuse
            end
            @test all(o -> o[1] == 0.0, outs)
            @test [Int(o[2]) for o in outs] == collect(1:P)
            # One free per distinct argument copy, plus one per `outs` copy.
            @test count_free_tasks(logs) == 2P
        end
    end
end

# The payloads above have a do-nothing `unsafe_free!`, so counting free tasks
# cannot tell whether a free waited for the tasks reading the copy. An isbits
# `Vector` declared `NoAliasing` gets a Libc-backed copy on another worker, which
# `unsafe_free!` really frees, so a slow reader sees an early free.
@everywhere begin
struct IdlessTile; a::Float64; b::Int; end
Dagger.aliasing(::Vector{IdlessTile}) = Dagger.NoAliasing()
idless_tiles(n::Int) = [IdlessTile(i, i) for i in 1:n]
# Slots the readers were given, to check after the region that they were freed.
const IDLESS_SEEN = Vector{Any}()
const IDLESS_SEEN_LOCK = ReentrantLock()
# Whether the slot was still allocated after a deliberately slow read.
function idless_slow_read(x::Vector{IdlessTile})
    @lock IDLESS_SEEN_LOCK push!(IDLESS_SEEN, x)
    Dagger.is_libc_allocated(x) || return false
    sleep(0.5)
    return Dagger.is_libc_allocated(x)
end
function idless_seen_freed()
    @lock IDLESS_SEEN_LOCK begin
        freed = !isempty(IDLESS_SEEN) && !any(Dagger.is_libc_allocated, IDLESS_SEEN)
        empty!(IDLESS_SEEN)
        return freed
    end
end
end
@testset "Identity-less copies are freed after their readers, hierarchical=$hierarchical" for hierarchical in (false, true)
    if nprocs() >= 2
        w = workers()[1]
        dst = Dagger.scope(worker=w)
        for rep in 1:3
            # Built on the driver so the value has to cross to the worker.
            v = Dagger.@spawn scope=Dagger.scope(worker=1) idless_tiles(8)
            readers = Vector{Dagger.DTask}(undef, 2)
            Dagger.spawn_datadeps(; hierarchical) do
                for i in 1:2
                    readers[i] = Dagger.@spawn scope=dst idless_slow_read(Dagger.In(v))
                end
            end
            # Each reader's copy was still allocated when it finished...
            @test all(fetch, readers)
            # ...and freed once the region ended.
            @test fetch(Dagger.@spawn scope=dst idless_seen_freed())
        end
    end
end

@testset "Identity-less slots only record their own copies" begin
    accel = Dagger.current_acceleration()
    there = IdentityMoveSpace(myid())
    proc = IdentityMoveProc(myid())
    x = IdlessBuf(1, rand(4))
    backing = Dagger.tochunk(Dagger.AliasedObjectCacheStore(accel))
    store = Dagger.unwrap(backing)
    cache = Dagger.AliasedObjectCache(accel, there, backing)

    y = Dagger.aliased_object!(_ -> Dagger.tochunk(x, proc, there), cache, x)
    @test Dagger.unwrap(y) === x
    @test isempty(store.keys)

    copy_x = IdlessBuf(x.part, copy(x.v))
    copied = Dagger.aliased_object!(_ -> Dagger.tochunk(copy_x, proc, there), cache, x)
    @test Dagger.unwrap(copied) === copy_x
    @test only(store.keys) isa Dagger.CopyKey
end

@everywhere wrapper_bump!(x, idx...) = (x[idx...] += 10; nothing)
@everywhere wrapper_snapshot(x) = (typeof(x), collect(x))
@everywhere wrapper_sparse_update!(D::Dagger.DSparseArray) = (D.mat = 2 * D.mat; nothing)
@everywhere wrapper_sparse_update!(W) = wrapper_bump!(W, 1, 2)
@testset "Wrappers share their parent's slot" begin
    # `transpose(A)` has exactly `A`'s aliasing, and a `PermutedDimsArray` or
    # `ReshapedArray` is described by its parent's memory. Datadeps must give
    # each such argument a slot of its own type, built around the *same* copy
    # of the parent's memory as every other argument touching it, so a write
    # through one is seen through the other. Each case runs a sequence of
    # reads and writes, through the wrapper and its parent, and compares every
    # read and the final array against running the same sequence serially.
    # (On master, a remote `InOut(A)` after `In(transpose(A))` wrote `A[2,1]`.)
    if nprocs() >= 2
        w = workers()[1]
        P = A -> A
        Vs = A -> view(A, 1:2, 1:2)
        wrappers = [
            ("Transpose", A -> transpose(A), (2, 1), Float64),
            ("Adjoint", A -> adjoint(A), (2, 1), Float64),
            ("Adjoint (complex)", A -> adjoint(A), (2, 1), ComplexF64),
            ("PermutedDimsArray", A -> PermutedDimsArray(A, (2, 1)), (2, 1), Float64),
            ("ReshapedArray", A -> reshape(view(A, 1:3, 1:2), 6), (4,), Float64),
            ("Transpose of a SubArray", A -> transpose(view(A, 1:3, 1:3)), (2, 1), Float64),
            ("SubArray", A -> view(A, 1:2, 1:3), (1, 2), Float64),
        ]
        for hierarchical in (true, false)
            @testset "$name (hierarchical=$hierarchical)" for (name, Wr, widx, T) in wrappers
                sequences = [
                    "read wrapper, write parent" => [(Wr, :R, (), w), (P, :W, (1, 2), w)],
                    "write parent, read wrapper" => [(P, :W, (1, 2), w), (Wr, :R, (), w)],
                    "write wrapper, read parent" => [(Wr, :W, widx, w), (P, :R, (), w)],
                    "read parent, write wrapper" => [(P, :R, (), w), (Wr, :W, widx, w)],
                    "write parent remotely, read wrapper locally" => [(P, :W, (1, 2), w), (Wr, :R, (), 1)],
                    "write part remotely, read wrapper" => [(Vs, :W, (1, 2), w), (Wr, :R, (), w)],
                ]
                @testset "$seq_name" for (seq_name, ops) in sequences
                    A = reshape(T <: Complex ? T.(1:9, 1:9) : T.(1:9), 3, 3)
                    B = copy(A)
                    expected = Any[]
                    for (mk, mode, idx, _) in ops
                        mode == :W ? wrapper_bump!(mk(B), idx...) : push!(expected, wrapper_snapshot(mk(B)))
                    end
                    reads = DTask[]
                    Dagger.spawn_datadeps(; hierarchical) do
                        for (mk, mode, idx, wid) in ops
                            scope = Dagger.scope(worker=wid)
                            if mode == :W
                                Dagger.@spawn scope=scope wrapper_bump!(InOut(mk(A)), idx...)
                            else
                                push!(reads, Dagger.@spawn scope=scope wrapper_snapshot(In(mk(A))))
                            end
                        end
                    end
                    for (r, e) in zip(map(fetch, reads), expected)
                        @test r[1] == e[1]
                        @test r[2] == e[2]
                    end
                    @test A == B
                end
            end
        end
    end
end

@testset "Wrappers share the complete sparse container" begin
    if nprocs() >= 2
        write_scope = Dagger.scope(worker=first(workers()))
        read_scope = Dagger.scope(worker=last(workers()))
        wrappers = [("transpose", transpose), ("view", D -> view(D, 1:2, 1:2))]
        @testset "$name (hierarchical=$hierarchical, write_parent=$write_parent, write_first=$write_first)" for
            (name, wrap) in wrappers, hierarchical in (false, true),
            write_parent in (false, true), write_first in (false, true)
            D = Dagger.DSparseArray(sparse([1.0 0 2; 0 3 0; 4 0 5]))
            reference = Dagger.DSparseArray(copy(D.mat))
            writer, reader = write_parent ? (D, wrap(D)) : (wrap(D), D)
            ref_writer, ref_reader = write_parent ? (reference, wrap(reference)) : (wrap(reference), reference)
            write_first && wrapper_sparse_update!(ref_writer)
            expected = collect(ref_reader)
            write_first || wrapper_sparse_update!(ref_writer)

            local result
            Dagger.spawn_datadeps(; hierarchical) do
                if write_first
                    Dagger.@spawn scope=write_scope wrapper_sparse_update!(InOut(writer))
                end
                result = Dagger.@spawn scope=read_scope collect(In(reader))
                if !write_first
                    Dagger.@spawn scope=write_scope wrapper_sparse_update!(InOut(writer))
                end
            end
            @test fetch(result) == expected
            @test D.mat == reference.mat
        end
    end
end

include("datadeps/slot_metadata.jl")
# Queues for the async-submission tests
struct FlatFailingQueue <: Dagger.AbstractTaskQueue end
Dagger.enqueue!(::FlatFailingQueue, ::Vector{Dagger.DTaskPair}) = error("submit failure")
Dagger.enqueue!(::FlatFailingQueue, ::Dagger.DTaskPair) = error("submit failure")
struct FlatCaptureQueue <: Dagger.AbstractTaskQueue
    pairs::Vector{Dagger.DTaskPair}
end
Dagger.enqueue!(q::FlatCaptureQueue, p::Dagger.DTaskPair) = (push!(q.pairs, p); nothing)
Dagger.enqueue!(q::FlatCaptureQueue, ps::Vector{Dagger.DTaskPair}) = (append!(q.pairs, ps); nothing)
# Counts submissions made on the planning task and on other tasks, then forwards them
struct FlatQueueRecorder <: Dagger.AbstractTaskQueue
    caller::Task
    lock::ReentrantLock
    on_caller::Base.RefValue{Int}
    off_caller::Base.RefValue{Int}
end
function _flat_record!(q::FlatQueueRecorder, n)
    @lock q.lock (current_task() === q.caller ? (q.on_caller[] += n) : (q.off_caller[] += n))
end
Dagger.enqueue!(q::FlatQueueRecorder, p::Dagger.DTaskPair) = (_flat_record!(q, 1); Dagger.enqueue!(Dagger.DefaultTaskQueue(), p))
Dagger.enqueue!(q::FlatQueueRecorder, ps::Vector{Dagger.DTaskPair}) = (_flat_record!(q, length(ps)); Dagger.enqueue!(Dagger.DefaultTaskQueue(), ps))

struct FlatSingleOnlyQueue <: Dagger.AbstractTaskQueue
    pairs::Vector{Dagger.DTaskPair}
end
Dagger.enqueue!(q::FlatSingleOnlyQueue, p::Dagger.DTaskPair) = (push!(q.pairs, p); nothing)

@testset "Async submission preserves enclosing queue semantics" begin
    cap = FlatSingleOnlyQueue(Dagger.DTaskPair[])
    Dagger.with_options(; task_queue=cap) do
        for i in 1:3
            Dagger.spawn(identity, i)
        end
    end
    pairs = copy(cap.pairs)
    empty!(cap.pairs)
    ordered = Dagger.InOrderTaskQueue(cap)
    waited = Dagger.WaitAllQueue(ordered, Dagger.DTask[])
    aeq = Dagger.AsyncEnqueueQueue(waited, ReentrantLock(); limit=2)
    try
        foreach(p -> Dagger.enqueue!(aeq, p), pairs)
    finally
        Dagger.close_submitter!(aeq)
    end
    @test cap.pairs == pairs
    @test waited.tasks == [pair.task for pair in pairs]
    @test Dagger.ThunkSyncdep(pairs[1].task) in pairs[2].spec.options.syncdeps
    @test Dagger.ThunkSyncdep(pairs[2].task) in pairs[3].spec.options.syncdeps
end

@testset "Flat regions submitted asynchronously" begin
    # Regions of DATADEPS_FLAT_ASYNC_MIN tasks and more go through the async submitter (when there
    # is more than one thread). The FORCE switch makes the same path run for small regions and on
    # one thread, so that it is exercised everywhere.
    addone!(x, k) = (x .+= k; nothing)
    function run_region(ntasks, narr; force)
        arrs = [Dagger.tochunk(zeros(4)) for _ in 1:narr]
        Dagger.with(Dagger.DATADEPS_FLAT_ASYNC_FORCE=>force) do
            Dagger.spawn_datadeps(; hierarchical=false) do
                for i in 1:ntasks
                    Dagger.spawn(addone!, Dagger.InOut(arrs[mod1(i, narr)]), i)
                end
            end
        end
        return [fetch(a) for a in arrs]
    end
    expected(ntasks, narr) = [fill(float(sum(i for i in 1:ntasks if mod1(i, narr) == j; init=0)), 4) for j in 1:narr]

    @testset "the async path is taken from DATADEPS_FLAT_ASYNC_MIN tasks, and only then" begin
        @test Dagger.DATADEPS_FLAT_ASYNC_MIN == 256
        regions(f) = (r0 = Dagger.DATADEPS_FLAT_ASYNC_REGIONS[]; f(); Dagger.DATADEPS_FLAT_ASYNC_REGIONS[] - r0)
        multi = Threads.nthreads() > 1
        @test regions(()->run_region(255, 5; force=false)) == 0
        @test regions(()->run_region(256, 5; force=false)) == (multi ? 1 : 0)
        @test regions(()->run_region(257, 5; force=false)) == (multi ? 1 : 0)
        @test regions(()->run_region(3, 5; force=true)) == 1
        @test regions(()->run_region(3, 5; force=false)) == 0
        # The default planner sends a single-owner region to the flat planner, so it takes the same path
        if nprocs() == 1
            big = Dagger.tochunk(zeros(4))
            @test regions() do
                Dagger.spawn_datadeps() do
                    for i in 1:256
                        Dagger.spawn(addone!, Dagger.InOut(big), 1)
                    end
                end
            end == (multi ? 1 : 0)
        end
        # Results are unchanged on both sides of the limit
        @test run_region(255, 5; force=false) == expected(255, 5)
        @test run_region(256, 5; force=false) == expected(256, 5)
    end
    @testset "planning copies use the async queue before the deferred epilogue" begin
        # Without a second worker no copy or free task exists
        if nprocs() > 1
            for force in (false, true)
                rec = FlatQueueRecorder(current_task(), ReentrantLock(), Ref(0), Ref(0))
                A = Dagger.tochunk(zeros(4), Dagger.OSProc(1))
                planned_counts = Ref{Tuple{Int,Int}}()
                Dagger.with(Dagger.DATADEPS_FLAT_ASYNC_FORCE=>force) do
                    Dagger.with_options(; task_queue=rec) do
                        Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                            for i in 1:8
                                Dagger.with_options(; scope=Dagger.scope(worker=workers()[mod1(i, nworkers())])) do
                                    Dagger.spawn(addone!, Dagger.InOut(A), 1)
                                end
                            end
                        end
                        # Planning and its submitter have finished. The
                        # persistent context emits writeback/free at its drain.
                        planned_counts[] = (rec.on_caller[], rec.off_caller[])
                        Dagger.synchronize()
                    end
                end
                @test fetch(A) == fill(8.0, 4)
                # more submissions than compute tasks: copies and frees were among them
                @test rec.on_caller[] + rec.off_caller[] > 8
                # Compute and required planning copies use the submitter when
                # forced. Deferred epilogue submissions may come from the caller.
                on_caller, off_caller = planned_counts[]
                @test on_caller + off_caller > 8
                @test (force ? on_caller : off_caller) == 0
            end
        end
    end
    @testset "a submitter failure reaches the planner and does not hang" begin
        cap = FlatCaptureQueue(Dagger.DTaskPair[])
        Dagger.with_options(; task_queue=cap) do
            Dagger.spawn(identity, 1)
        end
        pair = only(cap.pairs)
        for op in (Dagger.flush_batch!, Dagger.close_submitter!)
            aeq = Dagger.AsyncEnqueueQueue(FlatFailingQueue(), ReentrantLock())
            Dagger.enqueue!(aeq, pair)
            t = Threads.@spawn try; op(aeq); :returned; catch err; err; end
            @test timedwait(()->istaskdone(t), 30) == :ok
            if istaskdone(t)
                r = fetch(t)
                @test r isa ErrorException && occursin("submit failure", r.msg)
            end
            try; Dagger.close_submitter!(aeq); catch; end
        end
    end
    @testset "region above the threshold matches the sequential result" begin
        n = Dagger.DATADEPS_FLAT_ASYNC_MIN + 44
        @test run_region(n, 5; force=false) == expected(n, 5)
        @test run_region(n, 5; force=true) == expected(n, 5)
    end
    @testset "forced small region matches the synchronous one" begin
        @test run_region(12, 3; force=true) == run_region(12, 3; force=false)
        @test run_region(12, 3; force=true) == expected(12, 3)
    end
    @testset "task consuming an earlier task's result" begin
        A = Dagger.tochunk(zeros(4))
        B = Dagger.tochunk(zeros(4))
        t = nothing
        Dagger.with(Dagger.DATADEPS_FLAT_ASYNC_FORCE=>true) do
            Dagger.spawn_datadeps(; hierarchical=false) do
                for i in 1:20
                    Dagger.spawn(addone!, Dagger.InOut(A), 1)
                end
                t = Dagger.spawn(x->sum(x), Dagger.In(A))
                Dagger.spawn((x, s)->(x .+= s; nothing), Dagger.InOut(B), t)
            end
        end
        @test fetch(A) == fill(20.0, 4)
        @test fetch(B) == fill(80.0, 4)
    end
    @testset "random regions match the sequential result" begin
        # Mixed in-place updates (InOut/In on several arrays), tasks that consume an earlier task's value,
        # and tasks with a scope of their own, at sizes around the threshold, with and without forcing.
        rng = Random.MersenneTwister(2024)
        mix!(dst, src, k) = (dst .= dst .* 0.5 .+ src .+ k; nothing)
        bump!(dst, s) = (dst .+= s; nothing)
        for ntasks in (3, Dagger.DATADEPS_FLAT_ASYNC_MIN - 1, Dagger.DATADEPS_FLAT_ASYNC_MIN,
                       Dagger.DATADEPS_FLAT_ASYNC_MIN + 1, Dagger.DATADEPS_FLAT_ASYNC_MIN + 40),
            force in (false, true)
            narr = 6
            arrs = [Dagger.tochunk(zeros(4)) for _ in 1:narr]
            ref = [zeros(4) for _ in 1:narr]
            plan = [(rand(rng, 1:3), rand(rng, 1:narr), rand(rng, 1:narr), rand(rng, 1:3), rand(rng, Bool)) for _ in 1:ntasks]
            Dagger.with(Dagger.DATADEPS_FLAT_ASYNC_FORCE=>force) do
                Dagger.spawn_datadeps(; hierarchical=false) do
                    for (kind, a, b, k, scoped) in plan
                        Dagger.with_options(; scope=(scoped ? Dagger.scope(worker=1) : nothing)) do
                            if kind == 1 || a == b
                                Dagger.spawn(bump!, Dagger.InOut(arrs[a]), k)
                            elseif kind == 2
                                Dagger.spawn(mix!, Dagger.InOut(arrs[a]), Dagger.In(arrs[b]), k)
                            else
                                v = Dagger.spawn(sum, Dagger.In(arrs[b]))
                                Dagger.spawn(bump!, Dagger.InOut(arrs[a]), v)
                            end
                        end
                    end
                end
            end
            for (kind, a, b, k, _) in plan
                if kind == 1 || a == b
                    ref[a] .+= k
                elseif kind == 2
                    ref[a] .= ref[a] .* 0.5 .+ ref[b] .+ k
                else
                    ref[a] .+= sum(ref[b])
                end
            end
            @test [fetch(a) for a in arrs] == ref
        end
    end
    @testset "a planning error in the middle of a region reaches the caller" begin
        # The failure is raised by the planner (no processor matches the scope), with earlier tasks
        # already handed to the submitter
        for force in (false, true)
            A = Dagger.tochunk(zeros(4))
            threw = false
            try
                Dagger.with(Dagger.DATADEPS_FLAT_ASYNC_FORCE=>force) do
                    Dagger.spawn_datadeps(; hierarchical=false) do
                        for i in 1:Dagger.DATADEPS_FLAT_ASYNC_MIN
                            Dagger.spawn(addone!, Dagger.InOut(A), 1)
                        end
                        Dagger.with_options(scope=Dagger.ProcessScope(1000)) do
                            Dagger.spawn(addone!, Dagger.InOut(A), 1)
                        end
                    end
                end
            catch err
                threw = true
            end
            @test threw
        end
        @test run_region(10, 2; force=true) == expected(10, 2)
    end
    @testset "a failing task reaches the caller" begin
        boom!(x) = error("boom in async region")
        n = Dagger.DATADEPS_FLAT_ASYNC_MIN + 44
        for force in (false, true)
            A = Dagger.tochunk(zeros(4))
            B = Dagger.tochunk(zeros(4))
            threw = false
            try
                Dagger.with(Dagger.DATADEPS_FLAT_ASYNC_FORCE=>force) do
                    Dagger.spawn_datadeps(; hierarchical=false) do
                        for i in 1:n
                            Dagger.spawn(addone!, Dagger.InOut(A), 1)
                            i == n ÷ 2 && Dagger.spawn(boom!, Dagger.InOut(B))
                        end
                    end
                end
            catch err
                threw = true
                @test occursin("boom in async region", sprint(showerror, err))
            end
            @test threw
        end
        # The scheduler and the async submitter are still usable afterwards
        @test run_region(10, 2; force=true) == expected(10, 2)
    end
end

@testset "Collective alias arguments follow first encounter order" begin
    A = ones(2, 2)
    B = Float32[1, 2]
    C = ComplexF64[1 + im 2; 3 4 - im]
    a, b, c = Dagger.tochunk(A), Dagger.tochunk(B), Dagger.tochunk(C)
    wrappers = Dagger.ArgumentWrapper[
        Dagger.ArgumentWrapper(a, identity),
        Dagger.ArgumentWrapper(a, UpperTriangular),
        Dagger.ArgumentWrapper(a, LowerTriangular),
        Dagger.ArgumentWrapper(b, identity),
        Dagger.ArgumentWrapper(c, identity),
    ]
    unique_args = Dict(w => w for w in wrappers)
    # Deliberately choose a task walk different from this Dict's iteration.
    expected = reverse(collect(values(unique_args)))
    task = Dagger.DTask(rand(UInt), Dagger.ThunkFuture(), Dagger.DTaskMetadata(Nothing))
    pair = Dagger.DTaskPair(
        Dagger.DTaskSpec((Dagger.TypedArgument(1, identity),), Dagger.Options()), task)
    dependencies(ws) = [Dagger.HierarchicalTaskInfo(w, true, false) for w in ws]
    metas = Dagger.HierarchicalTaskMeta[
        Dagger.HierarchicalTaskMeta(pair, nothing, true, true, dependencies(expected[1:3]), Int[], false, false),
        Dagger.HierarchicalTaskMeta(pair, nothing, true, true, dependencies(expected[[1, 4, 2, 5]]), Int[], false, false),
    ]
    ordered = @inferred Dagger.ordered_aliasing_args(unique_args, metas)
    @test ordered == expected
    @test length(ordered) == length(unique_args)
    @test ordered != collect(values(unique_args))
end

struct FailingFinalFlushQueue <: Dagger.AbstractTaskQueue end
Dagger.enqueue!(::FailingFinalFlushQueue, ::Vector{Dagger.DTaskPair}) = error("intentional submission failure")
Dagger.enqueue!(::FailingFinalFlushQueue, ::Dagger.DTaskPair) = error("intentional submission failure")
@testset "Failed asynchronous flush still closes and drains" begin
    queue = Dagger.AsyncEnqueueQueue(FailingFinalFlushQueue(),ReentrantLock();limit=1)
    task = Dagger.DTask(rand(UInt),Dagger.ThunkFuture(),Dagger.DTaskMetadata(Nothing))
    pair = Dagger.DTaskPair(Dagger.DTaskSpec((Dagger.TypedArgument(1,identity),),Dagger.Options()),task)
    try
        Dagger.enqueue!(queue,pair)
        @test timedwait(()->queue.failure!==nothing,10) == :ok
        @test_throws ErrorException Dagger.finish_submitter!(queue)
        @test !isopen(queue.chan)
        @test istaskdone(queue.submitter)
    finally
        isopen(queue.chan) && close(queue.chan)
        wait(queue.submitter)
    end
end
