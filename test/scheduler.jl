import Dagger: Chunk, Options
import Dagger.Sch: SchedulerOptions, SchedulerHaltedException, ComputeState, ThunkID, sch_handle

@everywhere begin
using Dagger
import Dagger: sch_handle, exec!, halt!, get_dag_ids, add_thunk!
function inc(x)
    x+1
end
function checkwid(x...)
    @assert myid() == 1
    return 1
end
function checktid(x...)
    return 1
end
global pressure = Ref{Int}(0)
function checkpressure(x...)
    global pressure
    pressure[] += 1
    sleep(1)
    @assert pressure[] <= 4
    pressure[] -= 1
end
function dynamic_exec(x)
    h = sch_handle()
    Dagger.Sch.exec!(h) do ctx, state, task, tid, _
        if state isa ComputeState
            return 1
        else
            return 0
        end
    end
end
function dynamic_exec_err(x)
    h = sch_handle()
    Dagger.Sch.exec!(h) do ctx, state, _, _, _
        error("An error")
    end
end
function dynamic_halt(x)
    h = sch_handle()
    Dagger.Sch.halt!(h)
    return x
end
function dynamic_get_dag(x...)
    h = sch_handle()
    ids = Dagger.Sch.get_dag_ids(h)
    return ids
end
function dynamic_add_thunk(x)
    h = sch_handle()
    id = Dagger.Sch.add_thunk!(h, nothing=>x) do y
        y+1
    end
    wait(h, id)
    return fetch(h, id)
end
function dynamic_add_thunk_self_dominated(x)
    h = sch_handle()
    id = Dagger.Sch.add_thunk!(h, nothing=>h.thunk_id, nothing=>x) do y
        y+1
    end
    return fetch(h, id)
end
function dynamic_wait_fetch_multiple(x)
    h = sch_handle()
    ids = Dagger.Sch.get_dag_ids(h)
    id = nothing
    for key in keys(ids)
        while !isempty(ids[key])
            val = pop!(ids[key])
            if val == h.thunk_id
                id = key
            end
        end
    end
    wait(h, id)
    wait(h, id)
    fetch(h, id)
    fetch(h, id)
    x
end
function dynamic_fetch_self(x)
    h = sch_handle()
    return fetch(h, h.thunk_id)
end
function dynamic_fetch_dominated(x)
    h = sch_handle()
    ids = Dagger.Sch.get_dag_ids(h)
    did = pop!(ids[h.thunk_id])
    wait(h, did)
end
end

@testset "Scheduler" begin
    @testset "Scheduler options" begin
        @testset "single worker" begin
            options = SchedulerOptions(;single=1)
            a = delayed(checkwid)(1)
            b = delayed(checkwid)(2)
            c = delayed(checkwid)(a,b)

            @test collect(Context([1,workers()...]), c; options=options) == 1
        end
        if Threads.nthreads() == 1
            @warn "Threading tests running in serial"
        end
        @testset "proclist" begin
            options = SchedulerOptions(;proclist=[Dagger.ThreadProc])
            a = delayed(checktid)(1)
            b = delayed(checktid)(2)
            c = delayed(checktid)(a,b)

            @test collect(Context(), c; options=options) == 1
        end
        @testset "allow errors" begin
            options = SchedulerOptions(;allow_errors=true)
            a = delayed(error)("Test")
            ex = try
                collect(a)
            catch err
                err
            end
            @test Dagger.Sch.unwrap_nested_exception(ex) isa ErrorException
        end
        @testset "unwrap TaskFailedException" begin
            # A failure surfaced through a plain Julia task (`@sync`/`fetch`
            # on `Threads.@spawn`) wraps Dagger's own exception.
            ex = try
                fetch(Threads.@spawn fetch(Dagger.@spawn error("Test")))
            catch err
                err
            end
            @test ex isa TaskFailedException
            @test Dagger.Sch.unwrap_nested_exception(ex) isa ErrorException
            inner = ErrorException("inner")
            t = Threads.@spawn throw(inner)
            try; wait(t); catch; end
            @test Dagger.Sch.unwrap_nested_exception(
                CapturedException(TaskFailedException(t), [])) === inner
        end
    end
    @testset "Thunk options" begin
        @testset "meta" begin
            a = Dagger.@par rand(4)
            b = Dagger.@par meta=true (a->begin
                @assert a isa Dagger.Chunk
                Dagger.tochunk(myid())
            end)(a)
            @test collect(b) in procs()
        end
        @testset "single worker" begin
            options = Options(;single=1)
            a = delayed(checkwid; options=options)(1)

            @test collect(Context([1,workers()...]), a) == 1
        end
        @testset "proclist" begin
            options = Options(;proclist=[Dagger.ThreadProc])
            a = delayed(checktid; options=options)(1)

            @test collect(Context(), a) == 1
        end
        @everywhere Dagger.add_processor_callback!(()->FakeProc(), :fakeproc)
        @testset "proclist FakeProc" begin
            @test Dagger.iscompatible_arg(FakeProc(), nothing, Int) == true
            @test Dagger.iscompatible_arg(FakeProc(), nothing, FakeVal) == true
            @test Dagger.iscompatible_arg(FakeProc(), nothing, Float64) == false
            @test Dagger.default_enabled(Dagger.ThreadProc(1,1)) == true
            @test Dagger.default_enabled(FakeProc()) == false

            opts = Options(;proclist=[Dagger.ThreadProc])
            as = [delayed(identity; options=opts)(i) for i in 1:5]
            opts = Options(;proclist=[FakeProc], compute_scope=Dagger.AnyScope())
            b = delayed(fakesum; options=opts)(as...)

            @test collect(Context(), b) == FakeVal(57)
        end
        @everywhere Dagger.delete_processor_callback!(:fakeproc)
        @test_skip "procutil"
        #=
        @testset "procutil" begin
            opts = ThunkOptions(;procutil=Dict(Dagger.ThreadProc=>0.25))
            as = [delayed(checkpressure; options=opts)(i) for i in 1:30]
            b = delayed(checkpressure)(as...)
            collect(b)
        end
        =#
    end

    @testset "Modify workers in running job" begin
        # Test that we can add/remove workers while scheduler is running.
        # As this requires asynchronity, a flag is used to stall the tasks to
        # ensure workers are actually modified while the scheduler is working.

        setup = quote
            using Dagger
            const Distributed = parentmodule(Dagger.myid)
            using .Distributed
            function _list_workers(ctx, state, task, tid, _)
                return procs(ctx)
            end
            # blocked is to guarantee that processing is not completed before we add new workers
            # Note: blocked is used in expressions below
            blocked = true
            function testfun(i)
                i <= 4 && return myid()
                # Wait for test to do its thing before we proceed
                if blocked
                    sleep(0.1) # just so we don't end up overflowing or something while waiting for workers to be added
                    # Here we would like to just wait to be rescheduled on another worker (which is not blocked)
                    # but this functionality does not exist, so instead we do this weird thing where we reschedule
                    # until we end up on a non-blocked worker
                    h = Dagger.Sch.sch_handle()
                    wkrs = Dagger.Sch.exec!(_list_workers, h)
                    t = Dagger.Sch.add_thunk!(testfun, h, nothing=>i)
                    return fetch(t)
                end
                return myid()
            end
        end

        if nprocs() > 1 # Skip if we've disabled workers
            @test_skip "Add new workers"
            #=
            @testset "Add new workers" begin
                ps = []
                try
                    ps1 = addprocs(2, exeflags=`--project=$(Base.active_project())`)
                    append!(ps, ps1)

                    @everywhere vcat(ps1, myid()) $setup

                    ctx = Context(ps1)
                    ts = delayed(vcat)((delayed(testfun)(i) for i in 1:10)...)

                    job = @async collect(ctx, ts)

                    while !istaskstarted(job)
                        sleep(0.001)
                    end

                    # Will not be added, so they should never appear in output
                    ps2 = addprocs(2, exeflags=`--project=$(Base.active_project())`)
                    append!(ps, ps2)

                    ps3 = addprocs(2, exeflags=`--project=$(Base.active_project())`)
                    append!(ps, ps3)
                    @everywhere ps3 $setup
                    addprocs!(ctx, ps3)
                    @test length(procs(ctx)) == 4

                    @everywhere ps3 blocked=false

                    ps_used = fetch(job)
                    @test ps_used isa Vector

                    @test any(p -> p in ps_used, ps1)
                    @test any(p -> p in ps_used, ps3)
                    @test !any(p -> p in ps2, ps_used)
                finally
                    wait(rmprocs(ps))
                end
            end
            =#

            @test_skip "Remove workers"
            #=@testset "Remove workers" begin
                ps = []
                try
                    ps1 = addprocs(4, exeflags=`--project=$(Base.active_project())`)
                    append!(ps, ps1)

                    @everywhere vcat(ps1, myid()) $setup

                    # Use single to force scheduler to make use of all workers since we assert it below
                    ts = delayed(vcat)((delayed(testfun; single=ps1[mod1(i, end)])(i) for i in 1:10)...)

                    # Use FilterLog as a callback function.
                    nprocs_removed = Ref(0)
                    first_rescheduled_thunk=Ref(false)
                    rmproctrigger = Dagger.FilterLog(Dagger.NoOpLog()) do event
                        if typeof(event) == Dagger.Event{:finish} && event.category === :cleanup_proc
                            nprocs_removed[] += 1
                        end
                        if typeof(event) == Dagger.Event{:start} && event.category === :add_thunk
                            first_rescheduled_thunk[] = true
                        end
                        return false
                    end

                    ctx = Context(ps1; log_sink=rmproctrigger)
                    job = @async collect(ctx, ts)

                    # Must wait for this or else we won't get callback for rmprocs!
                    # Timeout so we don't stall forever if something breaks
                    starttime = time()
                    while !first_rescheduled_thunk[] && (time() - starttime < 10.0)
                        sleep(0.1)
                    end
                    @test first_rescheduled_thunk[]

                    rmprocs!(ctx, ps1[3:end])
                    @test length(procs(ctx)) == 2

                    # Timeout so we don't stall forever if something breaks
                    starttime = time()
                    while (nprocs_removed[] < 2) && (time() - starttime < 10.0)
                        sleep(0.01)
                    end
                    # this will fail if we timeout. Verify that we get the logevent for :cleanup_proc
                    @test nprocs_removed[] >= 2

                    @everywhere ps1 blocked=false

                    res = fetch(job)
                    @test res isa Vector

                    @test res[1:4] |> unique |> sort == ps1
                    @test all(pid -> pid in ps1[1:2], res[5:end])
                finally
                    # Prints "From worker X:    IOError:" :/
                    wait(rmprocs(ps))
                end
            end=#

            @testset "Remove all workers throws" begin
                ps = []
                try
                    ps1 = add_test_workers(Distributed, 2)
                    append!(ps, ps1)

                    @everywhere vcat(ps1, myid()) $setup

                    ts = delayed(vcat)((delayed(testfun)(i) for i in 1:16)...)

                    ctx = Context(ps1)
                    job = @async collect(ctx, ts)

                    while !istaskstarted(job)
                        sleep(0.001)
                    end

                    rmprocs!(ctx, ps1)
                    @test length(procs(ctx)) == 0

                    @everywhere ps1 blocked=false
                    @test_throws TaskFailedException fetch(job)
                finally
                    wait(rmprocs(ps))
                end
            end
        end
    end
end

@testset "Scheduler algorithms" begin
    @testset "Signature Calculation" begin
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]) isa Dagger.Sch.Signature
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).sig == [typeof(+), Int, Int]
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).sig_nokw == [typeof(+), Int, Int]
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).hash ==
              Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).hash
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).hash_nokw ==
              Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).hash_nokw
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).hash !=
              Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(2, 2)]).hash_nokw
        if isdefined(Core, :kwcall)
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).sig == [typeof(Core.kwcall), @NamedTuple{a::Int64}, typeof(+), Int]
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).sig_nokw == [typeof(+), Int]
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash ==
                  Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash_nokw ==
                  Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash_nokw
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash !=
                  Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash_nokw
        else
            kw_f = Core.kwfunc(+)
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).sig == [typeof(kw_f), @NamedTuple{a::Int64}, typeof(+), Int]
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).sig_nokw == [typeof(+), Int]
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash ==
                  Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash_nokw ==
                  Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash_nokw
            @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash !=
                  Dagger.Sch.signature(+, [Dagger.Argument(1, 1), Dagger.Argument(:a, 2)]).hash_nokw
        end
        @test Dagger.Sch.signature(+, []).sig == [typeof(+)]
        @test Dagger.Sch.signature(+, []).sig_nokw == [typeof(+)]
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1)]).sig == [typeof(+), Int]
        @test Dagger.Sch.signature(+, [Dagger.Argument(1, 1)]).sig_nokw == [typeof(+), Int]

        c = Dagger.tochunk(1.0)
        @test Dagger.Sch.signature(*, [Dagger.Argument(1, c), Dagger.Argument(2, 3)]).sig == [typeof(*), Float64, Int]
        t = Dagger.@spawn 1+2
        @test Dagger.Sch.signature(/, [Dagger.Argument(1, t), Dagger.Argument(2, c), Dagger.Argument(3, 3)]).sig == [typeof(/), Int, Float64, Int]
    end

    @testset "Cost Estimation" begin
        # New function to hide from scheduler's function cost cache
        mynothing(args...) = nothing

        # New non-singleton struct to hide from `approx_size`
        struct MyStruct
            x::Int
        end

        state = Dagger.Sch.EAGER_STATE[]
        tproc1_1 = Dagger.ThreadProc(1, 1)
        tproc2_1 = Dagger.ThreadProc(first(workers()), 1)
        procs = [tproc1_1, tproc2_1]

        # Ensure that this worker has been used at least once
        fetch(Dagger.@spawn scope=Dagger.ExactScope(tproc2_1) 1+1)

        get_pressure(pid, proc) = lock(state.worker_time_pressure) do wtp
            counter_ref = get(get(wtp, pid, Dict{Dagger.Processor,Threads.Atomic{UInt64}}()), proc, nothing)
            return counter_ref === nothing ? UInt64(0) : counter_ref[]
        end
        pres1_1 = get_pressure(1, tproc1_1)
        pres2_1 = get_pressure(first(workers()), tproc2_1)
        tx_rate = lock(state.worker_transfer_rate) do wtr
            get(get(wtr, first(workers()), Dict{Dagger.Processor,UInt64}()), tproc2_1, Dagger.Sch.DEFAULT_TRANSFER_RATE)
        end
        tx_xfer_cost = 1e6
        sig_unknown_cost = 1e9

        for (args, tx_size) in [
            ([1, 2], 0),
            ([Dagger.tochunk(1), 2], sizeof(Int)),
            ([1, Dagger.tochunk(2)], sizeof(Int)),
            ([Dagger.tochunk(1), Dagger.tochunk(2)], 2*sizeof(Int)),
            # TODO: Why does this work? Seems slow
            ([Dagger.tochunk(MyStruct(1))], sizeof(MyStruct)),
            ([Dagger.tochunk(MyStruct(1)), Dagger.tochunk(1)], sizeof(MyStruct)+sizeof(Int)),
        ]
            for arg in args
                if arg isa Dagger.Chunk
                    @test Dagger.datasize(arg) == MemPool.approx_size(MemPool.poolget(arg.handle))
                end
            end

            cargs = map(arg->MemPool.poolget(arg.handle), filter(arg->isa(arg, Chunk), args))
            est_tx_size = Dagger.Sch.impute_sum(map(MemPool.approx_size, cargs))
            @test est_tx_size == tx_size

            t = delayed(mynothing)(args...)
            Dagger.Sch.collect_task_inputs!(state, t)
            sorted_procs, costs = Dagger.Sch.estimate_task_costs(state, procs, t)

            @test tproc1_1 in sorted_procs
            @test tproc2_1 in sorted_procs
            if length(cargs) > 0
                @test sorted_procs[1] == tproc1_1
                @test sorted_procs[2] == tproc2_1
            end

            @test haskey(costs, tproc1_1)
            @test haskey(costs, tproc2_1)
            @test costs[tproc1_1] ≈ pres1_1 + sig_unknown_cost # All chunks are local, and this signature is unknown
            if nprocs() > 1
                @test costs[tproc2_1] ≈ (tx_size/tx_rate)*1e9 + tx_xfer_cost + pres2_1 + sig_unknown_cost # All chunks are remote, and this signature is unknown
            end
        end

        @testset "Per-Processor Pressure" begin
            # Compute pressure is per-processor: an idle processor must be
            # preferred over a busy one, even when reaching it costs a
            # cross-worker transfer. Folding pressure into a single sum added
            # to every candidate would make these costs indistinguishable.
            base1 = get_pressure(1, tproc1_1)
            base2 = get_pressure(first(workers()), tproc2_1)
            counter_ref = lock(state.worker_time_pressure) do wtp
                proc_map = get!(()->Dict{Dagger.Processor,Threads.Atomic{UInt64}}(), wtp, 1)
                return get!(()->Threads.Atomic{UInt64}(UInt64(0)), proc_map, tproc1_1)
            end
            # Reserve/release symmetrically, so real bookkeeping is untouched
            added = UInt64(10_000_000_000)
            Threads.atomic_add!(counter_ref, added)
            try
                t = delayed(mynothing)(1, 2)
                Dagger.Sch.collect_task_inputs!(state, t)
                sorted_procs, costs = Dagger.Sch.estimate_task_costs(state, procs, t)

                @test costs[tproc1_1] ≈ base1 + added + sig_unknown_cost
                if nprocs() > 1
                    @test costs[tproc2_1] ≈ tx_xfer_cost + base2 + sig_unknown_cost
                    @test costs[tproc2_1] < costs[tproc1_1]
                    @test sorted_procs[1] == tproc2_1
                end
            finally
                Threads.atomic_sub!(counter_ref, added)
            end
        end

        @testset "Per-Processor Transfer Rate" begin
            wid = first(workers())

            lock(state.worker_transfer_rate) do wtr
                wtr[1][tproc1_1] = UInt64(2_000_000)
                wtr[wid][tproc2_1] = UInt64(500_000)
            end

            args = [Dagger.tochunk(1), Dagger.tochunk(2)]
            tx_size = 2 * sizeof(Int)
            t = delayed(mynothing)(args...)
            Dagger.Sch.collect_task_inputs!(state, t)
            _, costs = Dagger.Sch.estimate_task_costs(state, procs, t)

            if nprocs() > 1
                @test costs[tproc2_1] ≈ sig_unknown_cost + (tx_size / 500_000)*1e9 + tx_xfer_cost
            end
            @test costs[tproc1_1] ≈ sig_unknown_cost

            lock(state.worker_transfer_rate) do wtr
                delete!(wtr[1], tproc1_1)
                delete!(wtr[wid], tproc2_1)
            end
        end
    end
end

@testset "Dynamic Thunks" begin
    @testset "Exec" begin
        a = delayed(dynamic_exec)(2)
        @test collect(Context(), a) == 1
    end
    @testset "Exec Error" begin
        a = delayed(dynamic_exec_err)(1)
        try
            collect(Context(), a)
            @test false
        catch err
            @test err isa RemoteException
        end
    end
    @test_skip "Halt" #=begin
        a = delayed(dynamic_halt)(1)
        try
            collect(Context(), a)
            @test false
        catch err
            @test err isa SchedulerHaltedException
        end
    end=#
    @testset "DAG querying" begin
        a = delayed(identity)(1)
        b = delayed(x->x+2)(a)
        c = delayed(x->x-1)(a)
        d = delayed(dynamic_get_dag)(b, c)
        ids = collect(Context(), d)
        @test ids isa Dict
        @test length(keys(ids)) == 4

        a_id = ThunkID(a.id)
        b_id = ThunkID(b.id)
        c_id = ThunkID(c.id)
        d_id = ThunkID(d.id)

        @test haskey(ids, d_id)
        @test length(ids[d_id]) == 0 # no one waiting on our result

        @test haskey(ids, a_id)
        @test length(ids[a_id]) == 0 # b and c finished, our result was unneeded

        @test length(ids[b_id]) == 1 # d was still executing
        @test length(ids[c_id]) == 1 # d was still executing
        @test pop!(ids[b_id]) == d_id
        @test pop!(ids[c_id]) == d_id
    end
    @testset "Add Thunk" begin
        a = delayed(dynamic_add_thunk)(1)
        res = collect(Context(), a)
        @test res == 2
        @testset "self as input" begin
            a = delayed(dynamic_add_thunk_self_dominated)(1)
            @test_throws_unwrap (RemoteException, Dagger.Sch.DynamicThunkException) reason="Cannot fetch result of dominated thunk" collect(Context(), a)
        end
    end
    @testset "Fetch/Wait" begin
        @testset "multiple" begin
            a = delayed(dynamic_wait_fetch_multiple)(delayed(+)(1,2))
            @test collect(Context(), a) == 3
        end
        @testset "self" begin
            a = delayed(dynamic_fetch_self)(1)
            @test_throws_unwrap (RemoteException, Dagger.Sch.DynamicThunkException) reason="Cannot fetch own result" collect(Context(), a)
        end
        @testset "dominated" begin
            a = delayed(identity)(delayed(dynamic_fetch_dominated)(1))
            @test_throws_unwrap (RemoteException, Dagger.Sch.DynamicThunkException) reason="Cannot fetch result of dominated thunk" collect(Context(), a)
        end
    end
end

c1 = Dagger.tochunk(1)
c2 = Dagger.tochunk(2)
@everywhere begin
function testpresent(x,y)
    @assert haskey(Dagger.Sch.CHUNK_CACHE, $c1)
    @assert haskey(Dagger.Sch.CHUNK_CACHE, $c2)
    x+y
end
function testevicted(x)
    sleep(1)
    @assert !haskey(Dagger.Sch.CHUNK_CACHE, $c1)
    @assert !haskey(Dagger.Sch.CHUNK_CACHE, $c2)
    x
end
end

@test_skip "Chunk Caching"
#=
@testset "Chunk Caching" begin
    compute(delayed(testevicted)(delayed(testpresent)(c1,c2)))
end
=#

@testset "MemPool.approx_size" begin
    for (obj, size) in [
        (rand(100), 100*sizeof(Float64)),
        (rand(Float32, 100), 100*sizeof(Float32)),
        (rand(1:10, 100), 100*sizeof(Int)),
        (fill(:a, 10), missing),
        (fill("a", 10), missing),
        (fill('a', 10), missing),
    ]
        if size !== missing
            @test MemPool.approx_size(obj) == size
        else
            @test MemPool.approx_size(obj) !== nothing
        end
    end
end

@testset "NG Phase 2: concurrent future registration" begin
    # Register futures on the same DTask from many concurrent Julia tasks.
    # This exercises the futures_push! + has_result recheck in _register_future!:
    # some fetchers may race with the scheduler sealing the futures list on
    # finish, so they fall back to load_result directly.
    for _ in 1:20
        t = Dagger.spawn(identity, 42)
        vals = Vector{Any}(undef, 16)
        @sync for j in 1:16
            local j = j
            Threads.@spawn begin
                vals[j] = fetch(t)
            end
        end
        @test all(==(42), vals)
    end

    # Also confirm a future registered *after* the thunk has already finished
    # is fulfilled immediately (the has_result fast path in _register_future!).
    t = Dagger.spawn(identity, 99)
    wait(t)  # ensure finished
    @test fetch(t) == 99
    @test fetch(t) == 99  # third call — always works via has_result fast path
end

@testset "NG Phase 3 validate: dataflow counter invariants" begin
    # Enable the :validate dagdebug category to turn on the pending_deps
    # underflow and ready-push consistency assertions in schedule_dependents!.
    push!(Dagger.DAGDEBUG_CATEGORIES, :validate)
    try
        # Diamond DAG: source → (left, right) → sink
        # The dataflow counter on sink must reach exactly 0 (not go negative)
        # when both left and right finish.
        source = Dagger.spawn(identity, 7)
        left   = Dagger.spawn(+, source, 1)   # 8
        right  = Dagger.spawn(*, source, 2)   # 14
        sink   = Dagger.spawn(+, left, right) # 22
        @test fetch(sink) == 22

        # Fan-in with 4 upstreams — counter must decrement 4 times to 0.
        a = Dagger.spawn(identity, 1)
        b = Dagger.spawn(identity, 2)
        c = Dagger.spawn(identity, 3)
        d = Dagger.spawn(identity, 4)
        e = Dagger.spawn((w,x,y,z)->w+x+y+z, a, b, c, d)
        @test fetch(e) == 10
    finally
        delete!(Dagger.DAGDEBUG_CATEGORIES, :validate)
    end
end

@testset "NG Phase 4 stress: concurrent independent diamonds" begin
    # Spawn N independent diamond DAGs at the same time.
    #
    # Each diamond has the shape:
    #   source → left, source → right, (left, right) → sink
    #
    # Running many concurrently exercises the single-finisher CAS in
    # store_result!, the LockedObject wrapping of thunk_dict/equiv_chunks,
    # and the Treiber-list dependents seal under concurrent pressure.
    N = 64
    results = Vector{Any}(undef, N)
    @sync for i in 1:N
        local i = i  # capture loop variable
        Threads.@spawn begin
            # Use Dagger.spawn (function form) so we can pass a plain Int
            # as the starting value without wrapping it in a thunk.
            source = Dagger.spawn(identity, i)
            left   = Dagger.spawn(+, source, 1)
            right  = Dagger.spawn(*, source, 2)
            sink   = Dagger.spawn(+, left, right)
            results[i] = fetch(sink)
        end
    end
    for i in 1:N
        # source=i, left=i+1, right=2*i, sink=(i+1)+2*i = 3i+1
        @test results[i] == 3i + 1
    end
end

@testset "NG corrections: deferred scheduling & decentralized completion" begin
    # Regression for the deferred-scheduling/delete ordering bug:
    # schedule_one! (and thus collect_task_inputs!) for a freed dependent runs
    # *after* the upstream's finish_task!, which may delete the upstream and
    # clear its result. A dependency chain whose intermediate DTasks are NOT
    # retained by the caller (so they become eligible for deletion) must still
    # complete: the upstream's result is pushed into the dependent's input slot
    # at finish time (resolve_finished_input!) before deletion.
    @testset "long chain with unreferenced intermediates" begin
        function build_unref_chain(n)
            t = Dagger.spawn(identity, 0)
            for _ in 1:n
                t = Dagger.spawn(+, t, 1)  # previous DTask becomes unreferenced
            end
            return t
        end
        for n in (100, 500)
            @test fetch(build_unref_chain(n)) == n
        end
    end

    # Wide reduction tree: many completions fan in concurrently, exercising
    # concurrent finishers (local fast-path) placing freed dependents in
    # parallel via schedule_ready! outside state.lock.
    @testset "wide reduction tree" begin
        function reduce_tree(vals)
            level = Any[Dagger.spawn(identity, v) for v in vals]
            while length(level) > 1
                nxt = Any[]
                for j in 1:2:length(level)
                    if j < length(level)
                        a = level[j]; b = level[j+1]
                        push!(nxt, Dagger.spawn(+, a, b))
                    else
                        push!(nxt, level[j])
                    end
                end
                level = nxt
            end
            return level[1]
        end
        n = 1000
        @test fetch(reduce_tree(ones(Int, n))) == n
    end

    # Wide fan-out beyond INLINE_SCHEDULE_FANOUT_THRESHOLD: one source feeds
    # many dependents, so schedule_ready! must both inline-schedule and
    # @spawn-schedule freed dependents. resolve_finished_input! must make each
    # dependent's read of the (possibly deleted) source safe.
    @testset "wide fan-out" begin
        w = 4 * Dagger.Sch.INLINE_SCHEDULE_FANOUT_THRESHOLD
        source = Dagger.spawn(identity, 10)
        deps = [Dagger.spawn(+, source, i) for i in 1:w]
        for i in 1:w
            @test fetch(deps[i]) == 10 + i
        end
    end

    # Batch-mode (compute_dag) termination edge case: the final task of a
    # batch DAG finishes in-process via the local fast-path, driving
    # running_count to 0 on a worker thread while scheduler_run blocks on
    # take!(state.chan). handle_result! must wake the master so it exits rather
    # than hanging forever.
    @testset "batch-mode in-process termination" begin
        for _ in 1:5
            c = delayed(+)(delayed(+)(delayed(identity)(1), 2), 3)
            res = fetch(Threads.@spawn collect(c))  # bounded by the test harness
            @test res == 6
        end
        # A deeper batch chain that also finishes locally.
        chain = delayed(identity)(0)
        for _ in 1:50
            chain = delayed(+)(chain, 1)
        end
        @test collect(chain) == 50
    end
end

@testset "Cancellation" begin
    # Ready task cancellation
    start_time = time_ns()
    t = Dagger.@spawn scope=Dagger.scope(worker=1, thread=1) sleep(100)
    Dagger.cancel!(t)
    @test timedwait(()->istaskdone(t), 10) == :ok
    if istaskdone(t)
        @test_throws_unwrap (Dagger.DTaskFailedException, InterruptException) fetch(t)
        @test (time_ns() - start_time) * 1e-9 < 100
    end

    # Running task cancellation
    start_time = time_ns()
    t = Dagger.@spawn scope=Dagger.scope(worker=1, thread=1) sleep(100)
    sleep(0.1) # Give the scheduler a chance to schedule the task
    Dagger.cancel!(t)
    @test timedwait(()->istaskdone(t), 10) == :ok
    if istaskdone(t)
        @test_throws_unwrap (Dagger.DTaskFailedException, InterruptException) fetch(t)
        @test (time_ns() - start_time) * 1e-9 < 100
    end

    # Normal task execution
    start_time = time_ns()
    t = Dagger.@spawn scope=Dagger.scope(worker=1, thread=1) yield()
    @test timedwait(()->istaskdone(t), 10) == :ok
    if istaskdone(t)
        @test (time_ns() - start_time) * 1e-9 < 100
    end
end

@everywhere wait_for_go(ch) = (take!(ch); 40)

@testset "Finished-upstream inputs are resolved at submission" begin
    # Regression: a task submitted with an already-finished upstream got no
    # dependents edge for it (there is nothing left to wait on), so nothing
    # ever pushed that upstream's result into the consumer's input slot --
    # the slot kept a *weak* `Thunk` reference. A finished dep is deliberately
    # never marked `sch_accessible`, so as soon as its `DTask` was dropped,
    # `unref_thunk!` deleted and recycled the `Thunk`; the recycled object was
    # handed back out with a fresh id, the `WeakThunk` went dead, and the
    # consumer's later `collect_task_inputs!` tripped an assertion *inside a
    # completion handler* -- which only logged it, leaving the consumer
    # forever unscheduled and the scheduler hung.
    #
    # The invariant is checked directly rather than by forcing a GC: after
    # submission, no input slot may still weakly reference a finished upstream.
    ch = RemoteChannel(()->Channel{Int}(1))
    a = Dagger.@spawn 1 + 1
    fetch(a)                            # `a` is finished
    c = Dagger.@spawn wait_for_go(ch)   # blocks until we say so
    b = Dagger.@spawn +(a, c)           # one finished, one unfinished upstream

    state = Dagger.Sch.EAGER_STATE[]
    b_thunk = lock(state.thunk_dict) do d
        Dagger.unwrap_weak(d[Int(b.uid)])
    end
    @test b_thunk !== nothing
    if b_thunk !== nothing
        a_id = Int(a.uid)
        unresolved = count(b_thunk.inputs) do inp
            v = Dagger.value(inp)
            v isa Dagger.WeakThunk || return false
            t = Dagger.unwrap_weak(v)
            return t !== nothing && t.id == a_id
        end
        @test unresolved == 0
    end

    put!(ch, 1)
    # `timedwait` rather than a bare `fetch`: a regression here hangs forever,
    # and a hung CI run is far worse than a failing one.
    @test timedwait(()->istaskdone(b), 60) == :ok
    istaskdone(b) && @test fetch(b) == 42
end

@everywhere begin
    # Pauses `schedule_one!` in Phase 2, where it constrains the task's scope
    # without holding `state.lock`, the first time it is called after being armed
    const PHASE2_ARMED = Threads.Atomic{Bool}(false)
    const PHASE2_ENTERED = Channel{Nothing}(1)
    const PHASE2_RELEASE = Channel{Nothing}(1)
    struct Phase2GateScope <: Dagger.AbstractScope end
    function Dagger.constrain(::Phase2GateScope, ::Dagger.AnyScope)
        if Threads.atomic_cas!(PHASE2_ARMED, true, false)
            put!(PHASE2_ENTERED, nothing)
            take!(PHASE2_RELEASE)
        end
        return Dagger.ProcessScope(1)
    end
    const PHASE2_CALLS = Threads.Atomic{Int}(0)
    phase2_add(x) = (Threads.atomic_add!(PHASE2_CALLS, 1); x + 2)
end

@testset "Cancelling a task between its scheduling phases" begin
    # Regression (#894): a task cancelled after `schedule_one!` checked it in
    # Phase 1, but before Phase 3, was still fired. `fire_tasks!` then failed
    # its `!has_result` assertion, which was only logged, leaving the task's
    # `running_count` credit and its time-pressure reservation in place.
    state = Dagger.Sch.EAGER_STATE[]
    pressure_reserved(id) = lock(rpr -> haskey(rpr, id), state.running_pressure_refs)
    total_pressure() = lock(state.worker_time_pressure) do wtp
        sum(c[] for m in values(wtp) for c in values(m); init=UInt64(0))
    end
    # Without cancelling, the same pause must not change the outcome
    for cancel in (true, false)
        # Start from an idle scheduler, where only its root task holds a
        # credit: an earlier task's future is filled before its running
        # credit is released
        @test timedwait(()->state.running_count[] == 1, 60) == :ok
        count0, pressure0, calls0 = state.running_count[], total_pressure(), PHASE2_CALLS[]
        settled(id) = !pressure_reserved(id) && state.running_count[] == count0 &&
                      total_pressure() == pressure0
        go = RemoteChannel(()->Channel{Int}(1))
        upstream = Dagger.@spawn scope=Dagger.scope(worker=1) wait_for_go(go)
        dependent = Dagger.@spawn scope=Phase2GateScope() phase2_add(upstream)
        entered = released = false
        try
            PHASE2_ARMED[] = true
            put!(go, 1)
            # `upstream` finishes, and scheduling `dependent` pauses in Phase 2
            entered = timedwait(()->isready(PHASE2_ENTERED), 60) == :ok
            @test entered
            entered || continue
            take!(PHASE2_ENTERED)
            if cancel
                Dagger.cancel!(dependent; warn=false)
                @test isready(dependent)
            end
            put!(PHASE2_RELEASE, nothing)
            released = true
            @test timedwait(()->settled(Int(dependent.uid)), 60) == :ok
            # And stays released after further scheduling
            probe = Dagger.@spawn 1 + 1
            @test timedwait(()->isready(probe), 60) == :ok
            isready(probe) && @test fetch(probe) == 2
            @test timedwait(()->settled(Int(dependent.uid)), 60) == :ok
            @test fetch(upstream) == 40
            @test timedwait(()->isready(dependent), 60) == :ok
            isready(dependent) || continue
            if cancel
                @test_throws_unwrap (Dagger.DTaskFailedException, InterruptException) fetch(dependent)
                @test PHASE2_CALLS[] == calls0
            else
                @test fetch(dependent) == 42
                @test PHASE2_CALLS[] == calls0 + 1
            end
        finally
            # Never leave the scheduler paused: if the gate was claimed (it may
            # be just after the wait above gave up), collect it and release it
            if !Threads.atomic_cas!(PHASE2_ARMED, true, false)
                if !entered && timedwait(()->isready(PHASE2_ENTERED), 60) == :ok
                    take!(PHASE2_ENTERED)
                end
                released || put!(PHASE2_RELEASE, nothing)
            end
        end
    end
end

@testset "Load balancing across workers" begin
    # Issue #663: without per-processor pressure in the task cost, every
    # default-scope task lands on the scheduler's own worker ([1 => 40]);
    # with it, tasks spread across workers.
    if nprocs() > 1
        slowid = i -> (sleep(0.1); myid())
        ids = fetch.([Dagger.@spawn slowid(i) for i in 1:40])
        @test length(unique(ids)) > 1
    end
end

@testset "No candidate processors gives a SchedulingException" begin
    # A scope that matches no processor leaves `estimate_task_costs!` with an empty candidate list; the
    # task must fail with the usual "No processors available" message, not with an UndefRefError.
    nowhere = Dagger.ExactScope(Dagger.ThreadProc(1, typemax(Int) - 1))
    @test_throws_unwrap (Dagger.DTaskFailedException, Dagger.Sch.SchedulingException) reason<"No processors available, try widening scope" fetch(Dagger.@spawn scope=nowhere identity(1))
end

@everywhere begin
    const NO_PROC_SHOW_CALLS = Threads.Atomic{Int}(0)
    struct NoProcShowThrows end
    (::NoProcShowThrows)(x) = x
    struct NoProcDiagnosticScope <: Dagger.AbstractScope end
    Dagger.constrain(scope::NoProcDiagnosticScope, worker::Dagger.ProcessScope) =
        Dagger.InvalidScope(scope, worker)
    function Base.show(::IO, ::Union{NoProcShowThrows,NoProcDiagnosticScope})
        Threads.atomic_add!(NO_PROC_SHOW_CALLS, 1)
        error("show failed")
    end
end
@testset "No processors available: the task description stays short and safe" begin
    thread = typemax(Int) - 1
    nowhere = Dagger.ExactScope(Dagger.ThreadProc(1, thread))
    reason_of(f, scope=nowhere) = try
        fetch(Dagger.@spawn scope=scope f(1)); ""
    catch err
        cause = Dagger.Sch.unwrap_nested_exception(err)
        cause isa Dagger.Sch.SchedulingException || rethrow()
        cause.reason
    end
    # Large captured data has no effect on the diagnostic.
    big = reason_of(Base.Fix1(+, zeros(10^5)))
    @test startswith(big, "No processors available, try widening scope")
    @test length(big) < 1000
    @test occursin("ExactScope(worker=1, thread=$thread)", big)

    calls = NO_PROC_SHOW_CALLS[]
    bad = reason_of(NoProcShowThrows())
    @test startswith(bad, "No processors available, try widening scope")
    @test occursin("NoProcShowThrows", bad)
    bad_scope = reason_of(identity, NoProcDiagnosticScope())
    @test startswith(bad_scope, "No processors available, try widening scope")
    @test occursin("NoProcDiagnosticScope", bad_scope)
    @test NO_PROC_SHOW_CALLS[] == calls

    prefix = repeat("a", 95)
    @test Dagger.Sch.scheduling_name(Symbol(prefix * "é")) == prefix * "…"
end
