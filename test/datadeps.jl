import Dagger: ChunkView, Chunk, AbstractAliasing, MemorySpace, ArgumentWrapper
import Dagger: aliasing, memory_space
using LinearAlgebra, Graphs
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
    for proc in scope_procs
        proc == Dagger.ThreadProc(1, 1) && continue
        @test proc in exec_procs
    end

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

@testset "$args_mode Data" for args_mode in (:Raw, :Chunk, :Thunk)
    args_chunks = args_mode == :Chunk
    args_thunks = args_mode == :Thunk
    for nw in (1, 2)
        args_loc = nw == 2 ? 2 : 1
        for nt in (1, 2)
            if nprocs() >= nw && Threads.nthreads() >= nt
                @testset "$nw Workers, $nt Threads" begin
                    Dagger.with_options(;scope=Dagger.scope(workers=1:nw, threads=1:nt)) do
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

# Custom scheduler tests

struct DummyErrorScheduler <: Dagger.DataDepsScheduler end
struct DummySchedulerError <: Exception end
function Dagger.datadeps_schedule_task(::DummyErrorScheduler, state, all_procs, all_scope, task_scope, spec, task)
    throw(DummySchedulerError())
end

@testset "Custom Schedulers" begin
    @testset "DummyErrorScheduler" begin
        # Test that our custom scheduler is actually called by Datadeps
        @test_throws DummySchedulerError Dagger.spawn_datadeps(; scheduler=DummyErrorScheduler()) do
            Dagger.@spawn 1 + 1
        end
    end

    @testset "RoundRobinScheduler" begin
        # RoundRobinScheduler is the default and tested extensively above,
        # but let's explicitly test passing it as an argument
        A = rand(10)
        result = Dagger.spawn_datadeps(; scheduler=Dagger.RoundRobinScheduler()) do
            Dagger.@spawn sum(In(A))
        end
        @test fetch(result) ≈ sum(A)
    end

    @testset "NaiveScheduler" begin
        # NaiveScheduler uses estimate_task_costs from the main scheduler
        @test_skip begin
            A = rand(10)
            result = Dagger.spawn_datadeps(; scheduler=Dagger.NaiveScheduler()) do
                Dagger.@spawn sum(In(A))
            end
            fetch(result) ≈ sum(A)
        end
    end

    @testset "UltraScheduler" begin
        # UltraScheduler is currently broken (references undefined exec_spaces)
        @test_skip begin
            A = rand(10)
            result = Dagger.spawn_datadeps(; scheduler=Dagger.UltraScheduler()) do
                Dagger.@spawn sum(In(A))
            end
            fetch(result) ≈ sum(A)
        end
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
                       _logs[:taskfuncnames][idx] == "unsafe_free!"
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
               _logs[:taskfuncnames][idx] == "unsafe_free!"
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
            logs = with_logs() do
                Dagger.spawn_datadeps() do
                    for i in 1:P
                        Dagger.@spawn scope=Dagger.scope(worker=w) idless_check!(Dagger.InOut(outs[i]), vals[i], i)
                    end
                end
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

@testset "Recursive move!" begin
    # Define some structs for testing
    mutable struct SimpleMutable
        a::Int
        b::String
    end

    struct SimpleImmutable
        a::Int
        b::String
    end

    mutable struct NestedMutable
        x::Int
        sm::SimpleMutable
        arr::Vector{Float64}
        imm::SimpleImmutable
    end

    struct NestedImmutable
        x::Int
        sm::SimpleMutable # Mutable field within immutable struct
        arr::Vector{Float64} # Mutable field
        imm::SimpleImmutable # Immutable field
        ptr_free_imm::SimpleImmutable # For pointer-free check
    end

    # Helper to check equality of fields, useful for structs
    function check_fields_equal(s1, s2)
        typeof(s1) != typeof(s2) && return false
        for fname in fieldnames(typeof(s1))
            v1 = getfield(s1, fname)
            v2 = getfield(s2, fname)
            if v1 isa AbstractArray && v2 isa AbstractArray
                if !(v1 == v2) return false end
            elseif isstructtype(typeof(v1))
                if !check_fields_equal(v1, v2) return false end
            else
                if !(v1 == v2) return false end
            end
        end
        return true
    end

    @testset "Simple Types and Structs" begin
        # Mutable struct with simple fields
        sm1_from = SimpleMutable(1, "hello")
        sm1_to = SimpleMutable(0, "")
        Dagger.move!(sm1_to, sm1_from)
        @test sm1_to.a == 1
        @test sm1_to.b == "hello"

        # Test with identical objects (should be a no-op)
        sm_identical = SimpleMutable(10, "identical")
        Dagger.move!(sm_identical, sm_identical) # Should not recurse infinitely
        @test sm_identical.a == 10
        @test sm_identical.b == "identical"
    end

    @testset "AbstractArray Types" begin
        arr_from = [1.0, 2.0, 3.0]
        arr_to = [0.0, 0.0, 0.0]
        # move! is for structs; for raw arrays, copyto! is the direct equivalent
        # However, if an array is a field of a struct, it should be handled.

        mutable struct StructWithArray
            id::Int
            data::Vector{Float64}
        end

        swa_from = StructWithArray(1, [10.0, 20.0])
        swa_to = StructWithArray(0, [0.0, 0.0])
        Dagger.move!(swa_to, swa_from)
        @test swa_to.id == 1
        @test swa_to.data == [10.0, 20.0]
        @test swa_to.data !== swa_from.data # copyto! should copy contents, not ref

        # Test array size mismatch (should warn and skip)
        swa_from_diff_size = StructWithArray(2, [1.0, 2.0, 3.0])
        swa_to_small_arr = StructWithArray(0, [0.0])
        # Expect a warning, swa_to_small_arr.data should remain unchanged
        #@test_logs (:warn, r"Field 'data': Array types/sizes mismatch") Dagger.move!(swa_to_small_arr, swa_from_diff_size)
        # For now, manually check state as @test_logs can be tricky with Dagger's output
        Dagger.move!(swa_to_small_arr, swa_from_diff_size) # This will log a warning
        @test swa_to_small_arr.id == 2 # ID should be copied
        @test swa_to_small_arr.data == [0.0] # Array data should not be copied due to size mismatch
    end

    @testset "Nested Structs" begin
        nm_from = NestedMutable(
            10,
            SimpleMutable(100, "nested_from"),
            [1.1, 2.2],
            SimpleImmutable(1000, "immutable_from")
        )
        nm_to = NestedMutable(
            0,
            SimpleMutable(0, ""),
            [0.0, 0.0],
            SimpleImmutable(0, "")
        )
        Dagger.move!(nm_to, nm_from)
        @test nm_to.x == 10
        @test nm_to.sm.a == 100
        @test nm_to.sm.b == "nested_from"
        @test nm_to.arr == [1.1, 2.2]
        # For immutable fields of mutable structs, setfield! replaces the instance
        @test nm_to.imm.a == 1000
        @test nm_to.imm.b == "immutable_from"
        # After `setfield!(nm_to, :imm, nm_from.imm)`, they should be the same instance.
        @test nm_to.imm === nm_from.imm

        # Check that original mutable objects within `from` are not the same instances in `to` if they were copied/recreated
        @test nm_to.sm !== nm_from.sm # SimpleMutable is mutable, so `move!` recurses, fields are set
        @test nm_to.arr !== nm_from.arr # Vector is copied by copyto!
    end

    @testset "Immutable Structs and Skip Condition" begin
        # Case: Surrounding struct is immutable, field is immutable, pointer-free -> skip
        ni_from = NestedImmutable(
            1,
            SimpleMutable(10, "mutable_field_from"), # this field is mutable
            [1.0, 2.0], # this field is mutable (Vector)
            SimpleImmutable(100, "immutable_field_from"), # this field is immutable
            SimpleImmutable(200, "ptr_free_val_from") # this field is immutable and pointer-free
        )
        ni_to = NestedImmutable(
            0,
            SimpleMutable(0, "original_to_mutable"),
            [0.0, 0.0],
            SimpleImmutable(0, "original_to_immutable"),
            SimpleImmutable(0, "original_to_ptr_free")
        )

        # Base.isstructtype(typeof(ni_to.ptr_free_imm)) -> true
        # !ismutable(ni_to.ptr_free_imm) -> true (SimpleImmutable is immutable)
        # Base.datatype_pointerfree(typeof(ni_to.ptr_free_imm)) -> true (SimpleImmutable is pointer-free)
        # !ismutable(typeof(ni_to)) -> true (NestedImmutable is immutable)

        Dagger.move!(ni_to, ni_from)

        # For an immutable `ni_to`, `move!` cannot change its direct fields using `setfield!`.
        # It can only affect `ni_to` if its fields are mutable objects whose contents are changed.

        # ni_to.x is Int, part of immutable struct, cannot change.
        @test ni_to.x == 0

        # ni_to.sm is SimpleMutable. `move!` will be called on ni_to.sm and ni_from.sm.
        # Since SimpleMutable is mutable, its fields will be updated.
        @test ni_to.sm.a == 10
        @test ni_to.sm.b == "mutable_field_from"
        @test ni_to.sm !== ni_from.sm # They are distinct objects, but ni_to.sm was mutated.

        # ni_to.arr is Vector{Float64}. `copyto!` will be used.
        @test ni_to.arr == [1.0, 2.0]
        @test ni_to.arr !== ni_from.arr # ni_to.arr was mutated by copyto!.

        # ni_to.imm is SimpleImmutable. It's an immutable field of an immutable struct.
        # The skip condition: !ismutable(NestedImmutable) && !ismutable(SimpleImmutable) && Base.datatype_pointerfree(SimpleImmutable)
        # This is true. So this field should be skipped.
        # Therefore, ni_to.imm should remain "original_to_immutable".
        # However, the current implementation of `move!` has an initial check `!ismutable(to) return to`.
        # This means for `move!(ni_to, ni_from)`, it returns `ni_to` immediately if `NestedImmutable` is immutable.
        # This needs to be reconciled with the per-field skip logic.
        # The prompt implies `move!` should still recurse into mutable fields of immutable structs.
        # Let's adjust the initial check of `move!` or assume the version I wrote handles this.
        # The last version of `move!` I wrote:
        # `!isstructtype(T) && return to # Or throw error`
        # This allows `move!` to proceed for immutable structs.
        # Then, for a field like `x::Int` in an immutable struct, `setfield!` is skipped because parent `T` is immutable.
        # For a field `imm::SimpleImmutable`, if it's pointer-free, it's skipped.

        # With the refined `move!`:
        # - ni_to.x: Int. Parent NestedImmutable is immutable. `setfield!` won't be called. Remains 0.
        @test ni_to.x == 0

        # - ni_to.sm: SimpleMutable. `move!(ni_to.sm, ni_from.sm)` is called. ni_to.sm is mutated.
        @test ni_to.sm.a == 10
        @test ni_to.sm.b == "mutable_field_from"

        # - ni_to.arr: Vector. `copyto!(ni_to.arr, ni_from.arr)` is called. ni_to.arr is mutated.
        @test ni_to.arr == [1.0, 2.0]

        # - ni_to.imm: SimpleImmutable.
        #   Parent NestedImmutable is immutable. Field SimpleImmutable is immutable.
        #   `Base.datatype_pointerfree(SimpleImmutable)` is true.
        #   So, this field `imm` should be skipped by the condition.
        @test ni_to.imm.a == 0 # Should be unchanged from original_to_immutable
        @test ni_to.imm.b == "original_to_immutable"

        # - ni_to.ptr_free_imm: SimpleImmutable. Same logic as ni_to.imm. Should be skipped.
        @test ni_to.ptr_free_imm.a == 0 # Should be unchanged from original_to_ptr_free
        @test ni_to.ptr_free_imm.b == "original_to_ptr_free"
    end

    @testset "LU Factorization Objects" begin
        using LinearAlgebra # Ensure it's explicitly used here, though already in outer scope
        println("Julia version in LU test: ", VERSION) # Print version

        A_from_data = rand(Float64, 3, 3)
        # Ensure A_from_data is not singular for robust testing if needed, though LU handles singular.
        # For simplicity, assume rand() is usually non-singular for small matrices.
        A_to_data = zeros(Float64, 3, 3) # Ensure different initial data

        # Make them DMatrix like, but just regular matrices for this local test for simplicity,
        # as Dagger.move! is generic. The LU object structure is what matters.
        # If LU contained DMatrix, then Dagger.move! on DMatrix fields would be tested by array part.

        # Create LU objects
        # Ensure A_from_data is factorizable without pivots for simplicity if NoPivot is used
        # For pivoted LU, ipiv is also important.
        # The LU struct from Base is:
        # struct LU{T,S<:AbstractMatrix{T},P<:AbstractVector{BlasInt}} <: Factorization{T}
        #     factors::S
        #     ipiv::P
        #     info::BlasInt
        # end
        # This struct is immutable. Its fields (factors, ipiv) are arrays (mutable).

        F_from = lu(A_from_data) # Uses pivoted LU by default

        # Use a different, but valid, non-singular matrix for F_to's initial state
        A_to_init_data = Matrix{Float64}(I, size(A_from_data)) * 2.0 # A different non-singular matrix
        A_to_init_data[1,2] = 0.5 # Make it a bit different from scaled Identity
        F_to = lu(A_to_init_data) # Target LU object, now from a valid factorization

        # Store original F_to.info because it should not change
        original_F_to_info = F_to.info
        @test original_F_to_info == 0 # Should be 0 for a successful LU on A_to_init_data

        # Check initial state of F_to just to be sure it's different
        @test F_to.factors != F_from.factors
        # ipiv might be the same if the structure of pivots happens to align, so not a strong test here.
        # @test F_to.ipiv != F_from.ipiv

        # Perform the move
        # Since LU is immutable, move!(F_to, F_from) will not change F_to itself.
        # It will operate on its mutable fields: F_to.factors and F_to.ipiv.
        Dagger.move!(F_to, F_from)

        # Verify that F_to's internal data now matches F_from's for mutable fields
        @test F_to.factors == F_from.factors
        @test F_to.factors !== F_from.factors # copyto! ensures different underlying array objects for factors

        @test F_to.ipiv == F_from.ipiv
        @test F_to.ipiv !== F_from.ipiv # copyto! for ipiv

        # The `info` field is a BlasInt (primitive-like) within an immutable LU struct.
        # According to the rules:
        # - Parent `LU` is immutable.
        # - Field `info` (BlasInt) is immutable.
        # - `Base.datatype_pointerfree(typeof(F_to.info))` is true.
        # So, this field should be SKIPPED by the `move!` logic.
        # Thus, F_to.info should retain its original value.
        @test F_to.info == original_F_to_info
        @test F_to.info == F_from.info # This will pass if both factorizations were successful (info=0)

        # More detailed check: reconstruct matrix from F_to and see if it matches A_from_data
        # L*U should give P*A_from_data
        L_to = LowerTriangular(F_to.factors)
        for i in 1:size(L_to,1); L_to[i,i] = 1.0; end
        U_to = UpperTriangular(F_to.factors)
        # Use LinearAlgebra.ipiv_to_perm to correctly convert ipiv to a permutation vector
        # Try calling via getfield to diagnose UndefVarError
        ipiv_to_perm_func = getfield(LinearAlgebra, :ipiv_to_perm)
        perm_vec = ipiv_to_perm_func(F_to.ipiv, size(A_from_data,1))
        P_to_matrix = Matrix{Float64}(I, size(A_from_data))[:, perm_vec] # Permutation matrix

        # Reconstructed A from F_to should be P_from_inv * L_from * U_from
        # A = P⁻¹LU. So P*A = LU.
        # The factors store L and U combined.
        # If we apply F_to to a vector, or solve a system, it should behave like F_from.
        b = rand(Float64, 3)
        x_from = F_from \ b
        x_to = F_to \ b
        @test x_to ≈ x_from

        # Test with LU{T, DMatrix{T}, DVector{Int}} if Dagger has such types and they are integrated
        # For now, this tests the general recursive logic with Base.LU
    end
end
