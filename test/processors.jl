using .Distributed
import Dagger: Context, Options, Processor, OSProc, ThreadProc, get_parent, get_processors

@everywhere begin

struct UnknownStruct end

struct OptOutProc <: Dagger.Processor end

end

@testset "Processors" begin
    @testset "Parents/Children" begin
        tp = ThreadProc(1, 1)
        @test tp isa Processor
        op = get_parent(tp)
        @test op isa Processor
        @test op isa OSProc
        @test op.pid == 1
    end
    @testset "Function/argument compatibility" begin
        unknown_func = () -> nothing
        tp = ThreadProc(1, 1)
        op = get_parent(tp)
        opts = Options()
        us = UnknownStruct()
        for proc in (op, tp)
            @test Dagger.iscompatible_func(proc, opts, unknown_func)
            @test Dagger.iscompatible_arg(proc, opts, typeof(us))
            @test Dagger.iscompatible(proc, opts, unknown_func, typeof(us), Int, typeof(us), Float64)
        end
    end
    @testset "Opt-in/Opt-out" begin
        @test Dagger.default_enabled(ThreadProc(1,1)) == true
        @test Dagger.default_enabled(OptOutProc()) == false
    end
    @testset "Processor exhaustion" begin
        opts = Options(proclist=[OptOutProc])
        @test_throws_unwrap (Dagger.DTaskFailedException, Dagger.Sch.SchedulingException) reason<"No processors available, try widening scope" collect(delayed(sum; options=opts)([1,2,3]))
        opts = Options(proclist=(proc)->false)
        @test_throws_unwrap (Dagger.DTaskFailedException, Dagger.Sch.SchedulingException) reason<"No processors available, try widening scope" collect(delayed(sum; options=opts)([1,2,3]))
        # The message names the task and how many candidates were left
        opts = Options(proclist=(proc)->false)
        msg = try
            collect(delayed(sum; options=opts)([1,2,3])); ""
        catch err
            sprint(showerror, Dagger.Sch.unwrap_nested_exception(err))
        end
        @test occursin("candidate processor(s) after scope", msg)
        @test occursin("sum", msg)
        opts = Options(proclist=nothing)
        @test collect(delayed(sum; options=opts)([1,2,3])) == 6
    end
    @testset "Roundtrip move()" begin
        ctx = Context()
        tp = ThreadProc(1, 1)
        op = get_parent(tp)
        value = rand()
        moved_value = Dagger.move(tp, op, Dagger.move(op, tp, value))
        @test value === moved_value
    end
    @testset "Add callback in same world" begin
        function addcb()
            cb = @eval ()->FakeProc(myid())
            @everywhere Dagger.add_processor_callback!($cb, :fakeproc)
            @test any(x->x isa FakeProc, Dagger.children(OSProc()))
            @everywhere Dagger.delete_processor_callback!(:fakeproc)
        end
        addcb()
    end

    @testset "Modify workers in Context" begin
        ps = add_test_workers(Distributed, 4; threads=2)
        try
            # The first worker-to-worker RPC must be safe from another thread,
            # before Dagger loading or an earlier call can warm that connection.
            @everywhere ps include($(joinpath(@__DIR__, "worker_setup.jl")))
            first_peer = remotecall_fetch(threaded_test_peer, ps[1], Distributed, ps[2])
            @test first_peer.value == 7
            @test first_peer.rpc_tid == last(first_peer.default_tids)
            @test first_peer.rpc_tid != first_peer.entry_tid
            @everywhere ps using Dagger

            ctx = Context(ps[1:2])

            Dagger.addprocs!(ctx, ps[3:end])
            @test map(p -> p.pid, procs(ctx)) == ps

            Dagger.rmprocs!(ctx, ps[3:end])
            @test map(p -> p.pid, procs(ctx)) == ps[1:2]
        finally
            wait(rmprocs(ps))
        end
    end

    @testset "Callable as Thunk function" begin
        @everywhere begin
            struct ABC end
            (::ABC)(x) = x+1
        end

        abc = ABC()
        a = delayed(abc)(1)
        @test collect(a) == 2
    end

    @testset "Processor TLS accessor" begin
        @everywhere function mythunk(x)
            typeof(Dagger.task_processor())
        end
        @test collect(delayed(mythunk)(1)) === ThreadProc
    end

    @testset "all_processors" begin
        all_procs = Dagger.all_processors()
        for w in procs()
            w_procs = Dagger.get_processors(OSProc(w))
            @test all(proc->proc in all_procs, w_procs)
        end
        @test Dagger.num_processors(;all=true) == length(all_procs)
    end

    @testset "ThreadProcs are the default thread pool" begin
        # Holds however this process was started, including with an
        # interactive thread (Julia 1.12's default).
        thread_tids(pid) = sort!([p.tid for p in get_processors(OSProc(pid)) if p isa ThreadProc])
        @test thread_tids(myid()) == Threads.threadpooltids(:default)
        @test Dagger.first_default_tid() == first(Threads.threadpooltids(:default))

        # Make sure an interactive thread exists, whatever the Julia version or
        # the flags this suite was started with. It takes thread 1, so the
        # default pool is threads 2 and 3.
        script = """
            using Dagger, Test
            struct LateCallable end
            (::LateCallable)(x) = :thread
            struct RestrictedArgument end
            read_restricted_arg(x) = :thread
            struct LateProcessor <: Dagger.Processor end
            Dagger.root_worker_id(::LateProcessor) = 1
            Dagger.get_parent(::LateProcessor) = Dagger.OSProc(1)
            Dagger.default_enabled(::LateProcessor) = true
            Dagger.iscompatible_func(::LateProcessor, opts, ::Type{LateCallable}) = true
            Dagger.iscompatible_func(::LateProcessor, opts, ::Type{typeof(read_restricted_arg)}) = true
            Dagger.iscompatible_arg(::LateProcessor, opts, x) = true
            Dagger.execute!(::LateProcessor, f, args...) = :special
            const Distributed = parentmodule(Dagger.myid)
            using .Distributed
            worker = only(addprocs(1; exeflags=`--project=\$(Base.active_project()) -t 2,2`))
            @everywhere using Dagger
            default_tids = Threads.threadpooltids(:default)
            interactive_tids = Threads.threadpooltids(:interactive)
            threadprocs = sort!([p for p in Dagger.get_processors(Dagger.OSProc())
                                 if p isa Dagger.ThreadProc]; by=p->p.tid)
            proc_tids = [p.tid for p in threadprocs]
            # Where a task pinned to each ThreadProc actually runs
            exact_tids = [fetch(Dagger.@spawn scope=Dagger.ExactScope(p) Threads.threadid())
                          for p in threadprocs]
            # Where tasks scoped to this worker run without an exact thread
            sleep_tid() = (sleep(0.05); Threads.threadid())
            free_tids = sort!(unique(fetch.(
                [Dagger.@spawn scope=Dagger.scope(worker=myid()) sleep_tid() for _ in 1:16])))
            # Worker-ID assignment picks the worker's first CPU thread
            A = Dagger.distribute(ones(4, 4), Dagger.Blocks(2, 2), fill(1, 2, 2))
            grid_tids = sort!(unique([fetch(c; raw=true).processor.tid for c in A.chunks]))
            worker_first_tid = first(remotecall_fetch(Threads.threadpooltids, worker, :default))
            data = reshape(collect(1:16), 4, 4)
            B = Dagger.distribute(data, Dagger.Blocks(2, 2), fill(worker, 2, 2))
            mixed_grid = unique([fetch(c; raw=true).processor for c in B.chunks])
            mixed_grid_ok = mixed_grid == [Dagger.ThreadProc(worker, worker_first_tid)] &&
                            collect(B) == data
            rmprocs(worker)
            @testset "Interactive-thread subprocess" begin
                @test interactive_tids == [1]
                @test default_tids == [2, 3]
                @test proc_tids == default_tids
                @test exact_tids == default_tids
                @test isempty(intersect(free_tids, interactive_tids))
                @test free_tids ⊆ default_tids
                @test grid_tids == [first(default_tids)]
                @test worker_first_tid == 3
                @test mixed_grid_ok
            end
            # The CPU runners above predate this compatibility override, as
            # happens when PythonCall loads after ordinary Dagger tasks ran.
            @eval Dagger.iscompatible_func(::Dagger.ThreadProc, opts, ::Type{LateCallable}) = false
            @eval Dagger.iscompatible_arg(::Dagger.ThreadProc, opts, ::Type{RestrictedArgument}) = false
            Dagger.add_processor_callback!(()->LateProcessor(), :late_processor)
            try
                @testset "Stealing preserves late compatibility hooks" begin
                    for _ in 1:64
                        parent = Dagger.@spawn sleep(0.005)
                        @test fetch(Dagger.spawn(LateCallable(), parent)) == :special
                        @test fetch(Dagger.spawn(read_restricted_arg, RestrictedArgument())) == :special
                    end
                end
            finally
                Dagger.delete_processor_callback!(:late_processor)
            end
            """
        # Resolve packages and preferences (the transport) like this process
        load_path = join(Base.load_path(), Sys.iswindows() ? ';' : ':')
        cmd = addenv(`$(Base.julia_cmd()) --startup-file=no -t 2,1 -e $script`,
                     "JULIA_LOAD_PATH" => load_path)
        out = IOBuffer()
        child = run(pipeline(cmd; stdout=out, stderr=out); wait=false)
        deadline = time() + 600
        while process_running(child) && time() < deadline
            sleep(0.5)
        end
        process_running(child) && kill(child, Base.SIGKILL)
        wait(child)
        output = String(take!(out))
        @test success(child)
        if !success(child)
            println(stderr, "Interactive-thread subprocess output:\n", output)
        end
    end
end
