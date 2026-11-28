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
        @test_throws_unwrap (Dagger.DTaskFailedException, Dagger.Sch.SchedulingException) reason="No processors available, try widening scope" collect(delayed(sum; options=opts)([1,2,3]))
        opts = Options(proclist=(proc)->false)
        @test_throws_unwrap (Dagger.DTaskFailedException, Dagger.Sch.SchedulingException) reason="No processors available, try widening scope" collect(delayed(sum; options=opts)([1,2,3]))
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
        ps = addprocs(4, exeflags=`--project=$(Base.active_project())`)
        @everywhere ps using Dagger

        ctx = Context(ps[1:2])

        Dagger.addprocs!(ctx, ps[3:end])
        @test map(p -> p.pid, procs(ctx)) == ps

        Dagger.rmprocs!(ctx, ps[3:end])
        @test map(p -> p.pid, procs(ctx)) == ps[1:2]

        wait(rmprocs(ps))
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
            using Dagger
            default_tids = Threads.threadpooltids(:default)
            interactive_tids = Threads.threadpooltids(:interactive)
            threadprocs = sort!([p for p in Dagger.get_processors(Dagger.OSProc())
                                 if p isa Dagger.ThreadProc]; by=p->p.tid)
            proc_tids = [p.tid for p in threadprocs]
            # Where a task pinned to each ThreadProc actually runs
            exact_tids = [fetch(Dagger.@spawn scope=Dagger.ExactScope(p) Threads.threadid())
                          for p in threadprocs]
            # Where unconstrained tasks run
            sleep_tid() = (sleep(0.05); Threads.threadid())
            free_tids = sort!(unique(fetch.([Dagger.@spawn sleep_tid() for _ in 1:16])))
            # Worker-ID assignment picks the worker's first CPU thread
            A = Dagger.distribute(ones(4, 4), Dagger.Blocks(2, 2), fill(1, 2, 2))
            grid_tids = sort!(unique([fetch(c; raw=true).processor.tid for c in A.chunks]))
            println(repr((; default_tids, interactive_tids, proc_tids, exact_tids,
                            free_tids, grid_tids)))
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
        else
            result = eval(Meta.parse(last(split(chomp(output), '\n'))))
            @test result.interactive_tids == [1]
            @test result.default_tids == [2, 3]
            # A ThreadProc for every default thread, and none for the
            # interactive one
            @test result.proc_tids == result.default_tids
            @test result.exact_tids == result.default_tids
            @test isempty(intersect(result.free_tids, result.interactive_tids))
            @test result.free_tids ⊆ result.default_tids
            @test result.grid_tids == [first(result.default_tids)]
        end
    end
end
