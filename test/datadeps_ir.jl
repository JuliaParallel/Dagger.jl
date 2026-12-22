using Dagger
using Graphs: has_edge, ne, nv
using Test

mutable struct IRUnknownTile end
Dagger.aliasing(::IRUnknownTile) = Dagger.UnknownAliasing()

struct IRDynamicTaskWrapper
    task::Any
end

@testset "Datadeps IR capture and effects" begin
    tile = Dagger.tochunk(zeros(8))
    left, right, overlap = view(tile, 1:4), view(tile, 5:8), view(tile, 3:4)
    handles = Dagger.DTask[]
    write_arg = InOut(overlap)
    ir = Dagger.datadeps_ir(; name="inspection") do
        push!(handles, Dagger.spawn(identity, In(left)))
        push!(handles, Dagger.spawn(identity, In(left)))
        push!(handles, Dagger.spawn(identity, Out(right)))
        push!(handles, Dagger.typed_spawn(identity, write_arg))
        push!(handles, Dagger.spawn(identity, In(tile)))
        push!(handles, Dagger.spawn(identity, In(handles[1])))
        push!(handles, Dagger.@spawn syncdeps=Set([Dagger.ThunkSyncdep(handles[2])]) identity(1))
    end
    @test nv(ir.dag) == length(handles) == 7
    @test [meta.pair.task for meta in ir.tasks] == handles
    @test all(!istaskstarted(t) for t in handles)
    @test all(meta.pair.spec.options.name == "inspection" for meta in ir.tasks)
    @test Dagger.is_typed(ir.tasks[4].pair.spec)
    @test Dagger.value(ir.tasks[4].pair.spec.fargs[2]) === write_arg
    @test fetch(tile) == zeros(8)

    read = only(ir.tasks[1].deps)
    @test read.readdep && !read.writedep
    @test read.arg_w.arg === left
    @test read.arg_w.dep_mod === identity
    write = only(ir.tasks[3].deps)
    @test !write.readdep && write.writedep
    readwrite = only(ir.tasks[4].deps)
    @test readwrite.readdep && readwrite.writedep
    @test readwrite.arg_w.arg === overlap
    @test ir.arg_to_ainfo[readwrite.arg_w] in ir.ainfos_overlaps[ir.arg_to_ainfo[read.arg_w]]
    @test !(ir.arg_to_ainfo[write.arg_w] in ir.ainfos_overlaps[ir.arg_to_ainfo[read.arg_w]])

    @test ne(ir.alias_dag) == 4
    @test has_edge(ir.alias_dag, 1, 4)
    @test has_edge(ir.alias_dag, 2, 4)
    @test has_edge(ir.alias_dag, 3, 5)
    @test has_edge(ir.alias_dag, 4, 5)
    @test !has_edge(ir.dag, 1, 2)
    @test !has_edge(ir.dag, 3, 4)
    @test ne(ir.dag) == 6
    @test ir.tasks[6].value_deps == [1]
    @test isempty(ir.tasks[6].deps)
    @test has_edge(ir.dag, 1, 6)
    @test ir.syncdeps[7] == [2]
    @test has_edge(ir.dag, 2, 7)
    @test ir.barriers == [false, false, false, false, false, true, false]
    @test Dagger.ir_groups(ir, [1, 1, 1, 2, 2, 2, 2]) == [1:3, 4:5, 6:6, 7:7]
    @test Dagger.ir_groups(ir, [1, nothing, 1, 1, 1, 1, 1]) == [1:1, 2:2, 3:5, 6:6, 7:7]
    @test_throws DimensionMismatch Dagger.ir_groups(ir, [1])
end

@testset "Datadeps IR task handles in aliased arguments" begin
    queue = Dagger.LazyTaskQueue()
    failed = Dagger.with_options(; task_queue=queue) do
        Dagger.spawn(identity, 1)
    end
    Dagger.complete_unlaunched!(failed, ErrorException("external failure"); error=true)

    runtime_memo = Dagger.ChunkAinfoMemo()
    ir = Dagger.with(Dagger.CHUNK_AINFO_MEMO => runtime_memo) do
        Dagger.datadeps_ir() do
            Dagger.spawn(identity, In(Ref(failed)))
            Dagger.spawn(identity, Deps(Ref(failed), In(:x)))
        end
    end
    @test all(ir.barriers)
    @test isempty(runtime_memo.entries)
    @test !Dagger.ALIASING_INSPECTION[]
    for task in ir.tasks
        ainfo = ir.arg_to_ainfo[only(task.deps).arg_w]
        @test Dagger._ir_unknown_aliasing(ainfo.inner)
        @test !(ainfo in ir.lookup.ainfos)
    end

    n = Dagger.COLLECT_ALIASED_ARGS_MIN_CHUNK
    batch_size = Dagger.COMPUTE_ALIASING_BATCH_MIN_PARALLEL
    threaded = Dagger.datadeps_ir() do
        for _ in 1:n
            Dagger.spawn(identity, 0)
        end
        # These arguments fall in the second slice at two or more threads.
        Dagger.spawn(identity, In(failed))
        Dagger.spawn(identity, In(IRDynamicTaskWrapper(failed)))
        for _ in 1:batch_size
            Dagger.spawn(identity, In(Ref(failed)))
        end
    end
    @test nv(threaded.dag) == n + 2 + batch_size
    @test !any(threaded.barriers[1:n])
    @test all(threaded.barriers[n+1:end])

    effectful = Dagger.datadeps_ir() do
        Dagger.spawn(println, "a visible side effect")
    end
    @test !only(effectful.barriers)
end

@testset "Datadeps IR barriers and submitted options" begin
    outside_queue = Dagger.LazyTaskQueue()
    outside, failed = Dagger.with_options(; task_queue=outside_queue) do
        Dagger.spawn(identity, 1), Dagger.spawn(identity, 2)
    end
    Dagger.complete_unlaunched!(failed, ErrorException("external failure"); error=true)
    capture = Dagger.LazyTaskQueue()
    data = zeros(1)
    opaque = () -> fill!(data, 10)
    Dagger.with_options(; task_queue=capture) do
        Dagger.spawn(identity, In(outside))
        Dagger.spawn(identity, In(failed))
        Dagger.@spawn syncdeps=Set([Dagger.ThunkSyncdep(outside)]) identity(3)
        Dagger.spawn(opaque)
        Dagger.@spawn meta=true identity(4)
        Dagger.spawn(identity, In(IRUnknownTile()))
    end
    saved_spec = capture.tasks[3].spec
    saved_syncdeps = saved_spec.options.syncdeps
    original_syncdeps = copy(saved_syncdeps)
    ir = Dagger.datadeps_ir(capture.tasks)
    @test ir.tasks[3].pair.spec === saved_spec
    @test ir.tasks[3].pair.spec.options.syncdeps === saved_syncdeps
    @test saved_syncdeps == original_syncdeps
    @test all(ir.barriers)
    @test ne(ir.dag) == 0
    @test Dagger.ir_groups(ir, fill(:cpu, 6)) == [i:i for i in 1:6]
    @test data == zeros(1)
    @test !istaskstarted(outside)

    empty_ir = Dagger.datadeps_ir(() -> nothing)
    @test nv(empty_ir.dag) == 0
    @test isempty(Dagger.ir_groups(empty_ir, Int[]))
end

@testset "Datadeps IR explicit dependencies" begin
    capture = Dagger.LazyTaskQueue()
    Dagger.with_options(; task_queue=capture) do
        shared = [0]
        writer = Dagger.spawn(identity, Out(shared))
        Dagger.@spawn syncdeps=Set([Dagger.ThunkSyncdep(writer)]) identity(In(shared))
    end
    ir = Dagger.datadeps_ir(capture.tasks)
    @test has_edge(ir.dag, 1, 2)
    @test has_edge(ir.alias_dag, 1, 2)
    @test ir.syncdeps[2] == [1]
    @test ne(ir.dag) == 1
    @test_throws ArgumentError Dagger.datadeps_ir(reverse(capture.tasks))

    order_only = Dagger.LazyTaskQueue()
    Dagger.with_options(; task_queue=order_only) do
        first = Dagger.spawn(identity, 1)
        Dagger.@spawn syncdeps=Set([Dagger.ThunkSyncdep(first)]) identity(2)
    end
    reversed = Dagger.datadeps_ir(reverse(order_only.tasks))
    @test has_edge(reversed.dag, 2, 1)
    @test all(reversed.barriers)
end

@testset "Datadeps IR keyword and field effects" begin
    obj = (left=[1], right=[2])
    check_keyword(; x) = x
    ir = Dagger.datadeps_ir() do
        Dagger.typed_spawn(check_keyword; x=Deps(obj, Out(:left), In(:right)))
        Dagger.spawn(identity, In(obj.left))
        Dagger.spawn(identity, In(obj.right))
    end
    @test Dagger.pos_kw(ir.tasks[1].pair.spec.fargs[2]) == :x
    left, right = ir.tasks[1].deps
    @test left.arg_w.dep_mod == :left && left.writedep && !left.readdep
    @test right.arg_w.dep_mod == :right && right.readdep && !right.writedep
    @test has_edge(ir.alias_dag, 1, 2)
    @test !has_edge(ir.dag, 1, 3)
end

if length(Dagger.procs()) > 1
    @testset "Datadeps IR aliasing on a remote owner" begin
        owner = first(filter(!=(Dagger.myid()), Dagger.procs()))
        chunk = Dagger.remotecall_fetch(Dagger.tochunk, owner, zeros(8))
        source = view(chunk, 1:4)
        ir = Dagger.datadeps_ir() do
            Dagger.spawn(identity, Out(source))
            Dagger.spawn(identity, In(view(chunk, 3:8)))
        end
        read_source = only(ir.tasks[1].deps).arg_w.arg
        @test read_source === source
        @test Dagger.root_worker_id(Dagger.memory_space(read_source)) == owner
        @test has_edge(ir.alias_dag, 1, 2)
        @test fetch(chunk) == zeros(8)

        nested = Dagger.remotecall_fetch(owner) do
            queue = Dagger.LazyTaskQueue()
            failed = Dagger.with_options(; task_queue=queue) do
                Dagger.spawn(identity, 1)
            end
            Dagger.complete_unlaunched!(failed, ErrorException("remote failure"); error=true)
            Dagger.tochunk(Ref(failed))
        end
        unresolved = Dagger.datadeps_ir() do
            Dagger.spawn(identity, In(nested))
            Dagger.spawn(identity, In(Ref(nested)))
        end
        @test all(unresolved.barriers)
        @test all(Dagger._ir_unknown_aliasing(info.inner) for info in values(unresolved.arg_to_ainfo))
    end
end
