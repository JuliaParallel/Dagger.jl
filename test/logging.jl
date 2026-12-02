import TimespanLogging
import TimespanLogging: Timespan, Event, Events, LocalEventLog, MultiEventLog
import Colors, GraphViz, DataFrames, Plots, JSON3

@testset "GraphViz simple DOT delimiters" begin
    logs = Timespan[]
    upstream = Thunk(identity, Dagger.Argument(1, [1, 2]))
    task = Thunk(identity, Dagger.Argument(1, upstream))
    for args in ((logs,), (task,), (task, logs))
        io = IOBuffer()
        Dagger.show_logs(io, args..., :graphviz_simple)
        output = String(take!(io))
        @test startswith(output, "strict digraph {")
        @test endswith(output, "}\n")
    end
    io = IOBuffer()
    Dagger.show_logs(io, task, :graphviz_simple)
    output = String(take!(io))
    @test occursin("n_$(upstream.id) [label=", output)
    @test occursin("n_$(task.id) [label=", output)
    @test occursin("n_$(upstream.id) -> n_$(task.id)", output)

    chunk_task = Thunk(identity, Dagger.Argument(1, Dagger.tochunk([1, 2])))
    io = IOBuffer()
    Dagger.show_logs(io, chunk_task, :graphviz_simple)
    output = String(take!(io))
    @test occursin("n_arg_1_to_$(chunk_task.id) [label=", output)
    @test occursin("n_arg_1_to_$(chunk_task.id) -> n_$(chunk_task.id)", output)
end
@testset "GraphViz simple legacy and typed move events" begin
    tsl = Dagger.TimespanLogging
    proc = Dagger.ThreadProc(1, 1)
    gc = Base.gc_num()
    gc_diff = Base.GC_Diff(gc, gc)
    prof = tsl.ProfilerResult(UInt[], Dict{UInt64,Vector{Base.StackTraces.StackFrame}}(), UInt[])
    compute = Timespan(:compute, (;thunk_id=1, processor=proc), (;f=identity),
                       UInt64(10), UInt64(20), gc_diff, prof)
    legacy = Timespan(:move, (;thunk_id=1, id=-1), (;f=identity, arg=[1,2]),
                      UInt64(1), UInt64(2), gc_diff, prof)
    current = Timespan(:move, (;thunk_id=1, id=nothing, position=Dagger.ArgPosition(true, 1, :NULL)),
                       (;data=[1,2]), UInt64(1), UInt64(2), gc_diff, prof)
    keyword = Timespan(:move, (;thunk_id=1, id=nothing, position=Dagger.ArgPosition(false, 0, :kw)),
                       (;data=nothing), UInt64(3), UInt64(4), gc_diff, prof)
    task = Thunk(identity, Dagger.Argument(1, [1,2]), Dagger.Argument(:kw, nothing); id=1)
    for move in (legacy, current, keyword), args in ((Timespan[compute, move],), (task, Timespan[compute, move]))
        io = IOBuffer()
        Dagger.show_logs(io, args..., :graphviz_simple)
        output = String(take!(io))
        @test endswith(output, "}\n")
        @test occursin("Move:", output)
    end
end

#=
if Sys.islinux()
    import LinuxPerf
end
=#

@testset "Logging" begin
    @testset "LocalEventLog" begin
        @testset "Basics" begin
            ctx = Context()
            log = LocalEventLog()
            ctx.log_sink = log

            X = rand(Float32, 4, 3)
            a = delayed(sum)(X)
            b = delayed(sum)(X)
            c = delayed(+)(a,b)

            compute(ctx, c)
            logs = TimespanLogging.get_logs!(log)
            @test logs isa Vector{Timespan}
            @test length(logs) > 0
            #= FIXME
            plan = Dagger.show_plan(logs)
            @test plan isa String
            @test occursin("digraph {", plan)
            @test occursin("Move:", plan)
            @test endswith(plan, "}\n")
            =#
        end

        @testset "Argument Merging" begin
            ctx = Context()
            log = LocalEventLog()
            ctx.log_sink = log

            X = rand(Float32, 4, 3)
            a = delayed(sum)(X)
            b = delayed(sum)(X)
            c = delayed(+)(a,b)

            X1 = rand(Float32, 5, 10)
            X2 = rand(Float32, 5, 10)
            f = delayed(sum)(X1)
            g = delayed(sum)(X2)
            h = delayed(+)(f,g)

            j = delayed(+)(c,h)
            collect(ctx, j)
            logs = TimespanLogging.get_logs!(log)
            # FIXME: plan = Dagger.show_plan(logs, j)
        end
    end
    @testset "MultiEventLog" begin
        @testset "enable_logging!" begin
            Dagger.enable_logging!(;metrics=true, tasknames=true, taskdeps=true, timeline=true)

            t = Dagger.@spawn 1+2
            fetch(Dagger.@spawn t*3)

            logs = Dagger.fetch_logs!()
            @test haskey(logs, 1)
            for consumer in (:core, :id, :timeline, :wsat, :loadavg, :bytes, :mem, :esat, :psat, :tasknames, :taskdeps)
                @test length(logs[1][consumer]) > 0
            end

            Dagger.disable_logging!()
        end

        @testset "enable_logging! (GC/lock/compile-time metrics)" begin
            lock_contend_supported = VERSION >= v"1.11-"
            Dagger.enable_logging!(;gc_stats=true, lock_contend=lock_contend_supported, compile_time=true)

            t = Dagger.@spawn 1+2
            fetch(Dagger.@spawn t*3)

            logs = Dagger.fetch_logs!()
            @test haskey(logs, 1)
            consumers = [:gc_stats]
            if lock_contend_supported
                push!(consumers, :lock_contend)
            end
            push!(consumers, :compile_time)
            for consumer in consumers
                @test length(logs[1][consumer]) > 0
                @test any(x->x !== nothing, logs[1][consumer])
            end

            Dagger.disable_logging!()
        end

        #= Perf events aren't reliably enabled on CI
        if Sys.islinux()
            @testset "enable_logging! (LinuxPerf)" begin
                Dagger.enable_logging!(;linuxperf="cpu-clock, page-faults")

                t = Dagger.@spawn 1+2
                fetch(Dagger.@spawn t*3)

                logs = Dagger.fetch_logs!()
                @test haskey(logs, 1)
                @test haskey(logs[1], :linuxperf)
                @test length(logs[1][:linuxperf]) > 0
                @test any(x->x isa Dict, logs[1][:linuxperf])
                @test any(x->x isa Dict && haskey(x, "cpu-clock") && haskey(x, "page-faults"),
                          logs[1][:linuxperf])

                Dagger.disable_logging!()
            end
        end
        =#

        @testset "Manual" begin
            ctx = Context()
            ml = MultiEventLog()
            ml[:core] = Events.CoreMetrics()
            ml[:id] = Events.IDMetrics()
            ml[:timeline] = Events.TimelineMetrics()
            ml[:wsat] = Dagger.Events.WorkerSaturation()
            ml[:loadavg] = Events.CPULoadAverages()
            ml[:bytes] = Dagger.Events.BytesAllocd()
            ml[:mem] = Events.MemoryFree()
            ml[:esat] = Events.EventSaturation()
            ml[:psat] = Dagger.Events.ProcessorSaturation()
            ctx.log_sink = ml

            X = rand(Float32, 4, 3)
            a = delayed(sum)(X)
            b = delayed(sum)(X)
            c = delayed(+)(a,b)
            compute(ctx, c)

            # `get_logs!` destructively drains the shared per-thread event
            # buffers, so a single fixed sleep() before one drain can race
            # scheduler teardown activity that lands slightly late under CPU
            # pressure (e.g. a busy, oversubscribed CI runner). Poll and
            # merge across drains instead of sleep-then-drain-once, requiring
            # a short quiet period (no newly-drained events) once the
            # expected categories show up, so a slow-but-eventually-
            # consistent run still passes without racing trailing activity.
            logs = Dict{Int,Dict{Symbol,Vector}}()
            deadline = time() + 10
            quiet_since = nothing
            while true
                added = 0
                for (w, cats) in TimespanLogging.get_logs!(ml)
                    dcats = get!(Dict{Symbol,Vector}, logs, w)
                    for (cat, v) in cats
                        added += length(v)
                        append!(get!(Vector{Any}, dcats, cat), v)
                    end
                end
                w1 = get(logs, 1, Dict{Symbol,Vector}())
                ready = haskey(w1, :core) && length(w1[:core]) > 1 &&
                        haskey(w1, :esat) &&
                        any(e -> haskey(e, :scheduler_init), w1[:esat]) &&
                        any(e -> haskey(e, :finish), w1[:esat])
                if ready && added == 0
                    quiet_since === nothing && (quiet_since = time())
                    time() - quiet_since >= 0.2 && break
                else
                    quiet_since = nothing
                end
                time() >= deadline && break
                sleep(0.05)
            end
            for w in keys(logs)
                len = length(logs[w][:core])
                if w == 1
                    @test len > 1
                end
                for c in (:core, :id, :timeline, :wsat, :loadavg, :bytes, :mem, :esat, :psat)
                    @test haskey(logs[w], c)
                    @test length(logs[w][c]) == len
                end

                for idx in 1:length(logs[w][:core])
                    category = logs[w][:core][idx].category
                    if category in (:scheduler_init, :scheduler_exit, :take, :assign_procs)
                        @test logs[w][:id][idx] isa NamedTuple
                        @test haskey(logs[w][:id][idx], :uid)
                        @test logs[w][:id][idx].uid isa UInt
                    end
                    if category in (:add_thunk, :schedule, :finish, :move, :compute, :storage_wait, :storage_safe_scan, :enqueue)
                        @test logs[w][:id][idx] isa NamedTuple
                        @test haskey(logs[w][:id][idx], :thunk_id)
                        @test logs[w][:id][idx].thunk_id isa Int
                    end
                    if category in (:init_proc, :cleanup_proc, :fire, :proc_run_wait, :proc_run_fetch, :steal_local, :remove_procs, :handle_fault, :evict)
                        @test logs[w][:id][idx] isa NamedTuple
                        @test haskey(logs[w][:id][idx], :worker)
                        @test logs[w][:id][idx].worker isa Int
                    end
                    if category in (:proc_run_wait, :proc_run_fetch, :steal_local, :enqueue, :storage_wait, :move, :compute, :storage_safe_scan)
                        @test logs[w][:id][idx] isa NamedTuple
                        @test haskey(logs[w][:id][idx], :processor)
                        @test logs[w][:id][idx].processor isa Dagger.Processor
                    end
                end
            end
            if nprocs() > 1
                @test length(keys(logs)) > 1
            end

            l1 = logs[1]
            core = l1[:core]
            @test !any(isnothing, core)
            esat = l1[:esat]
            @test any(e->haskey(e, :scheduler_init), esat)
            @test any(e->haskey(e, :schedule), esat)
            @test any(e->haskey(e, :fire), esat)
            @test any(e->haskey(e, :take), esat)
            @test any(e->haskey(e, :finish), esat)

            for wo in filter(w->w != 1, keys(logs))
                lo = logs[wo]
                esat = lo[:esat]
                @test !any(e->haskey(e, :scheduler_init), esat)
                @test !any(e->haskey(e, :schedule), esat)
                @test !any(e->haskey(e, :fire), esat)
                @test !any(e->haskey(e, :take), esat)
                @test !any(e->haskey(e, :finish), esat)
                psat = lo[:psat]
                if any(e->length(e) > 0, psat)
                    @test any(e->haskey(e, :compute), esat)
                    @test any(e->haskey(e, :move), esat)
                end
            end

            logs = TimespanLogging.get_logs!(ml)
            for w in keys(logs)
                for c in keys(logs[w])
                    @test isempty(logs[w][c])
                end
            end
        end
    end

    @testset "show_plan/render_plan built-in" begin
        Dagger.enable_logging!(;all_task_deps=true)

        A = distribute(rand(4, 4), Blocks(8, 8))
        sum(A)
        logs = Dagger.fetch_logs!()

        # Core
        str = Dagger.show_logs(logs, :graphviz)
        @test str isa String && !isempty(str)

        io = IOBuffer()
        Dagger.show_logs(io, logs, :graphviz)
        seek(io, 0)
        str = take!(io)
        @test !isempty(str)

        # GraphVizExt
        @test Dagger.render_logs(logs, :graphviz) !== nothing

        # PlotsExt
        @test Dagger.render_logs(logs, :plots_gantt) !== nothing

        # JSON3Ext
        @test Dagger.show_logs(logs, :chrome_trace) !== nothing

        Dagger.disable_logging!()
    end

    @testset "show_logs :summary" begin
        #extra_kwargs = Sys.islinux() ? (;linuxperf="cpu-clock, page-faults") : NamedTuple()
        lock_contend_supported = VERSION >= v"1.11-"
        Dagger.enable_logging!(;all_task_deps=true, gc_stats=true, lock_contend=lock_contend_supported,
                                compile_time=true)#, extra_kwargs...)

        A = distribute(rand(4, 4), Blocks(8, 8))
        sum(A)
        logs = Dagger.fetch_logs!()
        Dagger.disable_logging!()

        io = IOBuffer()
        Dagger.show_logs(io, logs, :summary)
        seek(io, 0)
        str = String(take!(io))
        @test !isempty(str)
        @test occursin("Dagger Execution Summary", str)
        @test occursin("Run Time", str)
    end
end
