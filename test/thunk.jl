import Dagger: @par, @spawn, spawn
import Dagger: Chunk

@everywhere begin
    checkwid() = myid()==1

    # Blocks until something is put into `gate` (a `RemoteChannel`)
    wait_remote_gate(gate) = (wait(gate); 1)

    # Sleeps for up to `secs`, unless interrupted first, which it reports
    function sleep_until_interrupted(started, interrupted, secs)
        put!(started, true)
        try
            sleep(secs)
        catch err
            err isa InterruptException || rethrow()
            put!(interrupted, true)
        end
        return
    end

    function dynamic_fib(n)
        n <= 1 && return n
        t = Dagger.@spawn dynamic_fib(n-1)
        y = dynamic_fib(n-2)
        return (fetch(t)::Int) + y
    end

    struct ProcessLockedStruct
        x::Ptr{Int} # Zero'd during serialization
    end
    (pls::ProcessLockedStruct)(x) = x+UInt(pls.x)

    struct MulProc <: Dagger.Processor
        owner::Int
    end
    MulProc() = MulProc(myid())
    Dagger.get_parent(mp::MulProc) = OSProc(mp.owner)
    Dagger.move(src::MulProc, dest::Dagger.OSProc, ::Function) = Base.:*
    Dagger.move(src::MulProc, dest::Dagger.ThreadProc, ::Function) = Base.:*
end

@testset "@par" begin
    @testset "per-call" begin
        x = 2
        a = @par x + x
        @test a isa Dagger.Thunk
        b = @par sum([x,1,2])
        c = @par a * b
        @test collect(c) == 20
    end
    @testset "block" begin
        c = @par begin
            x = 2
            a = x + x
            b = sum([x,1,2])
            c = a * b
        end
        @test x isa Int
        @test a isa Dagger.Thunk
        @test c isa Dagger.Thunk
        @test collect(c) == 20
    end
end

@testset "@spawn" begin
    if nprocs() > 1
        @test_throws_unwrap ConcurrencyViolationError remotecall_fetch(last(workers())) do
            Dagger.Sch.init_eager()
        end
    end
    # The eager scheduler is started lazily, on the first `@spawn`. Return to a
    # virgin state first (as test/allocations.jl does at its end) so this holds
    # whichever suites ran before us in this process -- otherwise the assertion
    # is only valid when this file happens to run first, and any subset run
    # (e.g. `--test options --test thunk`) fails here for no real reason.
    Dagger.cancel!(;halt_sch=true)
    Dagger.Sch.EAGER_CONTEXT[] = nothing
    @test Dagger.Sch.EAGER_CONTEXT[] === nothing
    @test fetch(Dagger.@spawn 1+1) == 2
    @test Dagger.Sch.EAGER_CONTEXT[] !== nothing
    @testset "halting the scheduler by cancellation warns, without a scheduler error" begin
        # `cancel!(;halt_sch=true)` used to interrupt the eager scheduler's own
        # task, which was printed as "Error in eager scheduler" with a backtrace;
        # the halt itself is announced by a warning
        path, io = mktemp()
        try
            elapsed = redirect_stderr(io) do
                # Nothing was running, so only the halt is reported
                @test_logs (:warn, r"^Halted Dagger's eager scheduler \(`cancel!` with `halt_sch=true`\)") @elapsed Dagger.cancel!(;halt_sch=true)
            end
            close(io)
            @test !occursin("Error in eager scheduler", read(path, String))
            # The halt drains running work for at most 5 s, and the root task it
            # no longer interrupts must not count as running work: waiting for
            # it ran out the whole timeout on every halt (it takes about 0.1 s)
            @test elapsed < 3.0
        finally
            rm(path; force=true)
        end
        Dagger.Sch.EAGER_CONTEXT[] = nothing
        @test fetch(Dagger.@spawn 1+1) == 2
        # ...while a real task's cancellation is still drained before the halt:
        # its result comes from the scheduler, not from the halt's teardown
        t = Dagger.@spawn sleep(10)
        sleep(0.5)
        elapsed = @test_logs (:warn, r"halted Dagger's eager scheduler") @elapsed Dagger.cancel!(;halt_sch=true)
        err = try fetch(t); nothing catch e; e end
        @test err isa Dagger.DTaskFailedException
        @test Dagger.Sch.unwrap_nested_exception(err) isa InterruptException
        @test elapsed < 3.0
        Dagger.Sch.EAGER_CONTEXT[] = nothing
        @test fetch(Dagger.@spawn 1+1) == 2
    end
    @testset "cancelling every task leaves the scheduler running" begin
        # Without `halt_sch`, `cancel!()` cancels the tasks, not the scheduler
        @test fetch(Dagger.@spawn 1+1) == 2
        state = Dagger.Sch.EAGER_STATE[]
        t = Dagger.@spawn sleep(2)
        sleep(0.5)
        path, io = mktemp()
        try
            redirect_stderr(io) do
                @test_logs (:warn, r"Cancelled every Dagger task \(`cancel!`\)") Dagger.cancel!()
                err = try fetch(t); nothing catch e; e end
                @test Dagger.Sch.unwrap_nested_exception(err) isa InterruptException
                # The scheduler would stop shortly after its root task was interrupted
                @test timedwait(() -> Dagger.Sch.EAGER_STATE[] !== state, 2.0) === :timed_out
            end
            close(io)
            @test !occursin("Error in eager scheduler", read(path, String))
        finally
            rm(path; force=true)
        end
        @test Dagger.Sch.EAGER_STATE[] === state
        @test fetch(Dagger.@spawn 1+1) == 2
    end
    @testset "cancelling one task warns, unless asked not to or already finished" begin
        t = Dagger.@spawn sleep(2)
        sleep(0.5)
        @test_logs (:warn, Regex("Cancelled Dagger task $(Int(t.uid)) \\(`cancel!`\\)")) Dagger.cancel!(t)
        @test_throws Exception fetch(t)
        t = Dagger.@spawn sleep(2)
        sleep(0.5)
        @test_logs Dagger.cancel!(t; warn=false)
        @test_throws Exception fetch(t)
        t = Dagger.@spawn 1+1
        @test fetch(t) == 2
        @test_logs Dagger.cancel!(t)   # nothing left to cancel
    end
    @testset "cancel! warns only when it cancelled a task or halted the scheduler" begin
        # The scheduler is live but has nothing to cancel
        @test fetch(Dagger.@spawn 1+1) == 2
        @test_logs Dagger.cancel!()
        # By thunk id: a finished task is not reported, a running one is
        t = Dagger.@spawn 1+1
        @test fetch(t) == 2
        @test_logs Dagger.cancel!(Int(t.uid))
        t = Dagger.@spawn sleep(2)
        sleep(0.5)
        @test_logs (:warn, Regex("^Cancelled Dagger task $(Int(t.uid)) \\(`cancel!`\\)")) Dagger.cancel!(Int(t.uid))
        @test_throws Exception fetch(t)
        # Hold the scheduler lock across both requests so the first result
        # remains pending when the second cancellation runs.
        started = Base.Event()
        release = Base.Event()
        t = Dagger.spawn(Dagger.Options(; scope=Dagger.scope(worker=1))) do
            notify(started)
            wait(release)
        end
        wait(started)
        try
            state = Dagger.Sch.EAGER_STATE[]
            lock(state.lock) do
                @test Dagger._cancel!(state, Int(t.uid), false, true, false)
                @test !Dagger._cancel!(state, Int(t.uid), false, true, false)
            end
            err = try fetch(t); nothing catch e; e end
            @test Dagger.Sch.unwrap_nested_exception(err) isa InterruptException
        finally
            notify(release)
        end
        t = Dagger.@spawn sleep(2)
        sleep(0.5)
        @test_logs Dagger.cancel!(Int(t.uid); warn=false)
        @test_throws Exception fetch(t)
        # A halt is always reported, even when the task had already finished
        t = Dagger.@spawn 1+1
        @test fetch(t) == 2
        @test_logs (:warn, r"^Halted Dagger's eager scheduler \(`cancel!` with `halt_sch=true`\)") Dagger.cancel!(t; halt_sch=true)
        Dagger.Sch.EAGER_CONTEXT[] = nothing
        @test fetch(Dagger.@spawn 1+1) == 2
        # ...unless the caller asks for silence
        t = Dagger.@spawn sleep(2)
        sleep(0.5)
        @test_logs Dagger.cancel!(; halt_sch=true, warn=false)
        @test_throws Exception fetch(t)
        Dagger.Sch.EAGER_CONTEXT[] = nothing
        @test fetch(Dagger.@spawn 1+1) == 2
    end
    # Tasks pinned to worker 1's first thread, each blocked until `gate` is
    # notified: the first occupies the thread, the rest wait in its queue
    wait_gate(gate) = (wait(gate); 1)
    spawn_gated(gate, n) =
        [Dagger.@spawn scope=Dagger.scope(worker=1, thread=1) wait_gate(gate) for _ in 1:n]
    function cancel_thunk(t::Dagger.DTask)
        state = Dagger.Sch.EAGER_STATE[]
        return lock(state.thunk_dict) do d
            Dagger._cancel_lookup(d, Int(t.uid))
        end
    end
    function is_fired(t::Dagger.DTask)
        thunk = cancel_thunk(t)
        return thunk !== nothing && (@atomic thunk.running)
    end
    cancel_visits() = Dagger.OPCOUNTER_cancel_visits.value[]
    is_interrupted(t) =
        try fetch(t); false catch err
            Dagger.Sch.unwrap_nested_exception(err) isa InterruptException
        end
    @testset "cancelling one task does not visit unrelated tasks" begin
        # `cancel!(task)` used to scan the whole thunk table three times, and
        # (in priority order, copying it) every processor queue, so cancelling
        # a job task by task was quadratic in its size. The entries examined
        # must now depend only on the tasks cancelled.
        gate = Base.Event()
        others = spawn_gated(gate, 2000)
        targets = spawn_gated(gate, 5)
        @test timedwait(() -> all(is_fired, targets), 60) == :ok
        push!(Dagger.OPCOUNTER_CATEGORIES, :cancel_visits)
        try
            Dagger.OPCOUNTER_cancel_visits.value[] = 0
            for t in targets
                Dagger.cancel!(t; warn=false)
            end
            visits = cancel_visits()
            # A few lookups per task in the thunk table, plus one per task in
            # each structure of each of worker 1's processors
            nprocs1 = length(Dagger.Sch.proc_states(Dagger.Sch.EAGER_STATE[].uid).dict)
            @test 0 < visits <= length(targets) * (4 + 4nprocs1)
        finally
            filter!(!=(:cancel_visits), Dagger.OPCOUNTER_CATEGORIES)
            notify(gate)
        end
        @test all(is_interrupted, targets)
        @test all(t -> fetch(t) == 1, others)
    end
    @testset "a forced cancellation reaches a gracefully cancelled task ($where)" for where in (:local, :remote, :every)
        # A graceful cancellation finishes the task in the scheduler but
        # leaves its Julia task running; a forced one must still find it,
        # although its thunk no longer says where it runs. It used to be found
        # only on a worker running some other task, which always includes
        # worker 1 (it runs the scheduler's root task), and never on another
        # worker whose only occupant is this Julia task. With `:every`, the
        # forced cancellation is `cancel!()`.
        wid = where === :local ? 1 : (1 in workers() ? 0 : first(workers()))
        if wid == 0
            @test_skip "needs a worker other than worker 1"
        else
            started = RemoteChannel(() -> Channel{Bool}(1))
            interrupted = RemoteChannel(() -> Channel{Bool}(1))
            t = Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) sleep_until_interrupted(started, interrupted, 30)
            @test take!(started)
            @test_logs (:warn, Regex("^Cancelled Dagger task $(Int(t.uid)) \\(`cancel!`\\)\$")) Dagger.cancel!(t)
            @test is_interrupted(t)
            if where === :every
                @test_logs (:warn, r"^Cancelled every Dagger task \(`cancel!`\)$") Dagger.cancel!(; force=true)
            else
                @test_logs (:warn, Regex("^Cancelled Dagger task $(Int(t.uid)) \\(`cancel!`\\)\$")) Dagger.cancel!(t; force=true)
            end
            # ...and the interrupt arrives (it used to in about 1 of 4 trials)
            @test timedwait(() -> isready(interrupted), 10) == :ok
        end
    end
    @testset "a forced cancellation interrupts a running task ($where)" for where in (:local, :remote)
        wid = where === :local ? 1 : (1 in workers() ? 0 : first(workers()))
        if wid == 0
            @test_skip "needs a worker other than worker 1"
        else
            # Repeated: a cross-thread `throwto` used to land only sometimes
            for _ in 1:8
                started = RemoteChannel(() -> Channel{Bool}(1))
                interrupted = RemoteChannel(() -> Channel{Bool}(1))
                t = Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) sleep_until_interrupted(started, interrupted, 30)
                @test take!(started)
                @test_logs (:warn, Regex("^Cancelled Dagger task $(Int(t.uid)) \\(`cancel!`\\)\$")) Dagger.cancel!(t; force=true)
                @test is_interrupted(t)
                @test timedwait(() -> isready(interrupted), 10) == :ok
            end
        end
    end
    @testset "forced interrupt delivery" begin
        # A Julia task blocked on `ev` until interrupted; returns how it ended
        function blocked_task(ev; sticky::Bool)
            t = Task() do
                try
                    wait(ev)
                    return :woken
                catch err
                    err isa InterruptException || rethrow()
                    return :interrupted
                end
            end
            if sticky
                Dagger.set_task_tid!(t, Threads.threadid())
            else
                Dagger.set_task_migratable!(t)
            end
            schedule(t)
            yield()
            return t
        end
        # `fetch(t)` if `t` finishes within `secs`; otherwise `:timed_out`,
        # after `wake()` (which must make `t` finish), so that a failed
        # delivery fails its test instead of hanging the suite
        function fetch_within(t, secs, wake)
            timedwait(() -> istaskdone(t), secs; pollint=0.001) == :ok && return fetch(t)
            wake()
            timedwait(() -> istaskdone(t), 10)
            return :timed_out
        end
        for sticky in (true, false)
            # While its function runs, a blocked task is interrupted
            ev = Base.Event()
            t = blocked_task(ev; sticky)
            token = Dagger.CancelToken()
            Dagger.enter_interruptible!(token)
            Dagger.interrupt_task!(t, token)
            @test fetch_within(t, 10, () -> notify(ev)) === :interrupted

            # Once its function has returned, the Julia task (a pooled one runs
            # other Dagger tasks next) is left alone
            ev = Base.Event()
            t = blocked_task(ev; sticky)
            token = Dagger.CancelToken()
            Dagger.enter_interruptible!(token)
            Dagger.leave_interruptible!(token)
            Dagger.interrupt_task!(t, token)
            @test timedwait(() -> istaskdone(t), 1) == :timed_out
            notify(ev)
            @test fetch_within(t, 10, () -> nothing) === :woken
        end
        # Before its function starts, the function never starts
        ev = Base.Event()
        t = blocked_task(ev; sticky=true)
        token = Dagger.CancelToken()
        Dagger.interrupt_task!(t, token)
        @test timedwait(() -> (@atomic token.phase) == Dagger.PHASE_INTERRUPTED, 10) == :ok
        @test_throws InterruptException Dagger.enter_interruptible!(token)
        notify(ev)
        @test fetch_within(t, 10, () -> nothing) === :woken

        # An interrupt racing a `notify` of the same wait resumes the task
        # once: either the interrupt or the `notify` wins the first wait, and
        # the interrupt then arrives at the next one. (Only with the wake-claim
        # protocol, Julia 1.15+: before it, an unpinned task can, rarely, be
        # scheduled twice, as with Base's own interrupts. This is accepted and
        # documented; see `force` in `cancel!`'s docstring and the manual.)
        if Dagger.HAS_WAKE_CLAIM && Threads.nthreads() > 1
            outcomes = Symbol[]
            for _ in 1:200
                ev1, ev2 = Base.Event(), Base.Event()
                t = Task() do
                    try
                        wait(ev1)
                    catch err
                        err isa InterruptException || rethrow()
                        return :first
                    end
                    try
                        wait(ev2)
                        return :neither
                    catch err
                        err isa InterruptException || rethrow()
                        return :second
                    end
                end
                Dagger.set_task_migratable!(t)
                schedule(t)
                timedwait(() -> (@atomic t.waiting_on) !== nothing, 10; pollint=0.001)
                token = Dagger.CancelToken()
                Dagger.enter_interruptible!(token)
                notifier = Threads.@spawn notify(ev1)
                Dagger.interrupt_task!(t, token)
                wait(notifier)
                push!(outcomes, fetch_within(t, 10, () -> notify(ev2)))
            end
            @test all(in((:first, :second)), outcomes)
        end
    end
    @testset "an interrupt of a wrapping execute! reaches the function" begin
        # A Dagger task not running on its processor's thread (such as one
        # under MPI) runs its function in a second Julia task; the interrupt,
        # delivered to the first, must be passed on
        started = Base.Event()
        ev = Base.Event()
        seen = Ref{Any}(nothing)
        f = () -> begin
            notify(started)
            try
                wait(ev)
                return :woken
            catch err
                seen[] = err
                rethrow()
            end
        end
        token = Dagger.CancelToken()
        proc = Dagger.ThreadProc(myid(), 1)
        outer = Task() do
            Dagger.set_tls!(proc, UInt(0), nothing, nothing, token, false,
                            Dagger.current_acceleration())
            try
                Dagger.execute!(proc, f)
            catch err
                err
            end
        end
        Dagger.set_task_migratable!(outer)
        schedule(outer)
        @test timedwait(() -> started.set, 10) == :ok
        Dagger.enter_interruptible!(token)
        Dagger.interrupt_task!(outer, token)
        if timedwait(() -> istaskdone(outer), 10) == :ok
            err = fetch(outer)
            @test err isa CapturedException && err.ex isa InterruptException
            @test seen[] isa InterruptException
        else
            @test false
            notify(ev)
        end
    end
    @testset "fetch_inner_task forwards an interrupt and waits ($pinned)" for pinned in (false, true)
        # A processor's `execute!` that runs the function in a Julia task of
        # its own (GPU processors spawn an unpinned one) waits for it through
        # `fetch_inner_task`. An interrupt of the waiting task must reach the
        # function, and the call must not return before the function's task
        # has finished (else it could go on submitting device work).
        started = Base.Event()
        ev = Base.Event()
        seen = Ref{Any}(nothing)
        token = Dagger.CancelToken()
        outer = Task() do
            body = () -> begin
                notify(started)
                try
                    wait(ev)
                    return :woken
                catch err
                    seen[] = err
                    rethrow()
                end
            end
            inner = if pinned
                t = Task(body)
                Dagger.set_task_tid!(t, Threads.threadid())
                schedule(t)
            else
                Threads.@spawn body()
            end
            try
                Dagger.fetch_inner_task(inner)
                return (nothing, istaskdone(inner))
            catch err
                return (err, istaskdone(inner))
            end
        end
        Dagger.set_task_migratable!(outer)
        schedule(outer)
        @test timedwait(() -> started.set, 10) == :ok
        Dagger.enter_interruptible!(token)
        Dagger.interrupt_task!(outer, token)
        if timedwait(() -> istaskdone(outer), 10; pollint=0.01) == :ok
            err, inner_done = fetch(outer)
            @test err isa CapturedException && err.ex isa InterruptException
            @test inner_done
            @test seen[] isa InterruptException
        else
            @test false
            notify(ev)
        end
    end
    @testset "cancelling a batch of tasks" begin
        # (Finished before the gated tasks start: the scheduler may queue an
        # unpinned task behind them)
        finished = Dagger.@spawn 1+1
        @test fetch(finished) == 2
        failed = Dagger.@spawn error("boom")
        @test_throws Exception fetch(failed)
        gate = Base.Event()
        # The first occupies worker 1's first thread, the rest are queued
        blocked = spawn_gated(gate, 4)
        # Not fired: waiting on a queued task
        waiting = Dagger.@spawn scope=Dagger.scope(worker=1, thread=1) identity(blocked[end])
        @test timedwait(() -> all(is_fired, blocked), 60) == :ok
        bystander = spawn_gated(gate, 1)[1]
        # Every kind of task, in any order, with duplicates
        batch = [finished, blocked[2], waiting, blocked..., failed, finished, blocked[2]]
        try
            @test_logs (:warn, r"^Cancelled one or more of 7 Dagger tasks \(`cancel!`\)$") Dagger.cancel!(batch)
            @test all(is_interrupted, blocked)
            @test is_interrupted(waiting)
            # Finished tasks keep their results
            @test fetch(finished) == 2
            err = try fetch(failed); nothing catch e; e end
            @test Dagger.Sch.unwrap_nested_exception(err) isa ErrorException
            # Cancelling them again does nothing, and says nothing
            @test_logs Dagger.cancel!(batch)
        finally
            notify(gate)
        end
        # A task left out of the batch is left alone
        @test fetch(bystander) == 1
    end
    @testset "cancelling an empty batch cancels nothing" begin
        gate = Base.Event()
        t = only(spawn_gated(gate, 1))
        @test timedwait(() -> is_fired(t), 60) == :ok
        # Unlike `cancel!()`, which cancels every task
        @test_logs Dagger.cancel!(Dagger.DTask[])
        notify(gate)
        @test fetch(t) == 1
        # A batch of one is reported as that task
        t = Dagger.@spawn sleep(10)
        @test timedwait(() -> is_fired(t), 60) == :ok
        @test_logs (:warn, Regex("^Cancelled Dagger task $(Int(t.uid)) \\(`cancel!`\\)\$")) Dagger.cancel!([t])
        @test is_interrupted(t)
    end
    @testset "cancelling a batch can halt the scheduler" begin
        t = Dagger.@spawn sleep(10)
        @test timedwait(() -> is_fired(t), 60) == :ok
        @test_logs (:warn, r"^Cancelled Dagger task \d+ and halted Dagger's eager scheduler") Dagger.cancel!([t]; halt_sch=true)
        @test is_interrupted(t)
        Dagger.Sch.EAGER_CONTEXT[] = nothing
        @test fetch(Dagger.@spawn 1+1) == 2
        # Even an empty batch halts it
        @test_logs (:warn, r"^Halted Dagger's eager scheduler") Dagger.cancel!(Dagger.DTask[]; halt_sch=true)
        Dagger.Sch.EAGER_CONTEXT[] = nothing
        @test fetch(Dagger.@spawn 1+1) == 2
    end
    @testset "cancelling a batch visits only its tasks" begin
        gate = Base.Event()
        others = spawn_gated(gate, 2000)
        targets = spawn_gated(gate, 20)
        @test timedwait(() -> all(is_fired, targets), 60) == :ok
        push!(Dagger.OPCOUNTER_CATEGORIES, :cancel_visits)
        try
            Dagger.OPCOUNTER_cancel_visits.value[] = 0
            Dagger.cancel!(targets; warn=false)
            visits = cancel_visits()
            nprocs1 = length(Dagger.Sch.proc_states(Dagger.Sch.EAGER_STATE[].uid).dict)
            @test 0 < visits <= length(targets) * (4 + 4nprocs1)
        finally
            filter!(!=(:cancel_visits), Dagger.OPCOUNTER_CATEGORIES)
            notify(gate)
        end
        @test all(is_interrupted, targets)
        @test all(t -> fetch(t) == 1, others)
    end
    @testset "cancelling tasks on a remote worker" begin
        # A targeted cancellation contacts only the worker each task was fired
        # to. Worker 1 always runs the scheduler's root task, so this needs
        # tasks on other workers: targets on one, bystanders on another.
        if length(workers()) >= 2 && !(1 in workers())
            target_wid, other_wid = workers()[1], workers()[2]
            gate = RemoteChannel(() -> Channel{Bool}(1))
            gated(wid, n) = [Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) wait_remote_gate(gate) for _ in 1:n]
            bystanders = gated(other_wid, 3)
            # The first occupies the target worker's first thread, the rest
            # are queued
            targets = gated(target_wid, 6)
            try
                @test timedwait(() -> all(is_fired, targets) && all(is_fired, bystanders), 120) == :ok
                @test all(t -> Dagger.root_worker_id(cancel_thunk(t).running_on) == target_wid, targets)
                # One at a time (the first of these is the running one, unless
                # the worker started them out of order), then as a batch
                for t in targets[1:3]
                    @test_logs (:warn, Regex("^Cancelled Dagger task $(Int(t.uid)) \\(`cancel!`\\)\$")) Dagger.cancel!(t)
                end
                @test_logs (:warn, r"^Cancelled one or more of 3 Dagger tasks \(`cancel!`\)$") Dagger.cancel!(targets[4:6])
                @test all(is_interrupted, targets)
                # The other worker's tasks are untouched
                @test !any(istaskdone, bystanders)
            finally
                put!(gate, true)
            end
            @test all(t -> fetch(t) == 1, bystanders)
        else
            @test_skip "needs two workers other than worker 1"
        end
    end
    # Cancellation bookkeeping of the current scheduler on worker `wid`:
    # tasks marked for their runners, tasks recorded as cancelled while
    # running, and tasks admitted to a processor queue and not yet finished
    function cancel_bookkeeping(wid, uid)
        return remotecall_fetch(wid, uid) do uid
            states = Dagger.Sch.proc_states(uid)
            pre = lock(() -> copy(states.pre_cancelled), states.pre_cancelled_lock)
            cancelled = Int[]
            Dagger.MemPool.lock_read(states.lock) do
                for (_, ps) in states.dict
                    lock(ps.state.queue) do _
                        append!(cancelled, ps.state.cancelled)
                    end
                end
            end
            running = lock(() -> copy(Dagger.Sch.TASKS_RUNNING), Dagger.Sch.TASK_SYNC)
            return (; pre, cancelled, running)
        end
    end
    @testset "a task between its queue and its registration is cancelled ($where)" for where in (:local, :remote)
        # A processor runner takes a task out of a queue (its own, or another
        # processor's, when it steals) and only then registers it, under its
        # processor's lock. `cancel!` looks at one processor at a time, so a
        # task can be in neither place when it is looked for; about 1 in 10,000
        # queued tasks escaped a batch cancellation that way. This holds one
        # such task in that state: it is taken out of its queue here, as its
        # runner would, and only registered after `cancel!` has returned.
        wid = where === :local ? 1 : (1 in workers() ? 0 : first(workers()))
        if wid == 0
            @test_skip "needs a worker other than worker 1"
        else
        gate = RemoteChannel(() -> Channel{Bool}(1))
        ran = RemoteChannel(() -> Channel{Int}(10))
        # The first occupies the worker's first thread, the target is queued
        blocker = Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) wait_remote_gate(gate)
        target = Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) put!(ran, 1)
        tid = Int(target.uid)
        uid = Dagger.Sch.EAGER_STATE[].uid
        @test timedwait(() -> is_fired(blocker) && is_fired(target), 60) == :ok
        # Take the target out of its queue, as its runner does just before
        # registering it
        taken = remotecall_fetch(wid, uid, tid) do uid, tid
            proc = Dagger.ThreadProc(myid(), 1)
            probe = Dagger.Sch.TaskSpec()
            probe.thunk_id = tid
            # (A fired task may still be on its way to the worker)
            queued() = (ps = Dagger.Sch.maybe_proc_state(uid, proc)) !== nothing &&
                       lock(q -> haskey(q, probe), ps.state.queue)
            timedwait(queued, 60) == :ok || return nothing
            istate = Dagger.Sch.proc_state(uid, proc).state
            return lock(istate.queue) do q
                # (`q.xs`: its entries, unordered)
                idx = findfirst(kv -> kv.first.thunk_id == tid, q.xs)
                spec, occupancy = q.xs[idx]
                delete!(q, probe)
                return (spec, occupancy)
            end
        end
        @test taken !== nothing
        try
            # Found nowhere, but still in flight: marked for its runner, and
            # reported as cancelled
            @test_logs (:warn, Regex("^Cancelled Dagger task $tid \\(`cancel!`\\)\$")) Dagger.cancel!(target)
            @test tid in cancel_bookkeeping(wid, uid).pre
            # A second cancellation does not report it again
            @test_logs Dagger.cancel!(target)
            # The runner's registration step refuses it, consuming the mark,
            # and the runner reports the cancellation
            admitted = remotecall_fetch(wid, uid, taken) do uid, (spec, occupancy)
                proc = Dagger.ThreadProc(myid(), 1)
                istate = Dagger.Sch.proc_state(uid, proc).state
                states = Dagger.Sch.proc_states(uid)
                admitted = Dagger.Sch.admit_dequeued_task!(istate, states, spec, occupancy, Dagger.CancelToken())
                admitted || Dagger.Sch.skip_pre_cancelled_task!(istate.return_queue, proc, spec.thunk_id)
                return admitted
            end
            @test !admitted
            @test is_interrupted(target)
        finally
            put!(gate, true)
        end
        @test fetch(blocker) == 1
        # The target never ran, and nothing is left behind
        @test !isready(ran)
        books = cancel_bookkeeping(wid, uid)
        @test isempty(books.pre)
        @test !(tid in books.running)
        @test !(tid in books.cancelled)
        end
    end
    @testset "cancel! waits for fires in transit to its targets' workers only" begin
        # Before asking a worker, `cancel!` waits for the tasks fired to it to
        # arrive (see `_wait_fires_admitted!`). A fire that never arrives (its
        # worker is busy in a loop that never yields) used to hold up every
        # `cancel!` by up to 30 s, with the scheduler's lock held, so that no
        # task could be scheduled meanwhile. This makes such a fire to `wid`
        # by hand.
        wid = 1 in workers() ? 0 : first(workers())
        if wid == 0
            @test_skip "needs a worker other than worker 1"
        else
        @test fetch(Dagger.@spawn 1+1) == 2
        state = Dagger.Sch.EAGER_STATE[]
        uid = state.uid
        stuck_fire() = (epoch = @lock state.lock Dagger.Sch.current_fire_epoch!(state, wid);
                        Threads.atomic_add!(epoch.count, 1);
                        epoch)
        old_timeout = Dagger.CANCEL_ADMIT_TIMEOUT[]
        Dagger.CANCEL_ADMIT_TIMEOUT[] = 20.0
        epoch = stuck_fire()
        released = false
        gate = RemoteChannel(() -> Channel{Bool}(1))
        try
            # A task on another worker is cancelled at once
            t = Dagger.@spawn scope=Dagger.scope(worker=1, thread=1) sleep(30)
            @test timedwait(() -> is_fired(t), 60) == :ok
            # (Forced, so that no Julia task sleeps on after the suite)
            @test (@elapsed Dagger.cancel!(t; force=true, warn=false)) < 10
            @test is_interrupted(t)

            # A task on `wid` waits for that fire, while tasks are scheduled
            t = Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) sleep(30)
            @test timedwait(() -> is_fired(t), 60) == :ok
            canceller = Threads.@spawn Dagger.cancel!(t; force=true, warn=false)
            sleep(1)
            @test (@elapsed fetch(Dagger.@spawn scope=Dagger.scope(worker=1) 1+1)) < 10
            @test !istaskdone(canceller)
            Threads.atomic_sub!(epoch.count, 1)
            released = true
            @test timedwait(() -> istaskdone(canceller), 10) == :ok
            @test is_interrupted(t)

            # If the fire still has not arrived after `CANCEL_ADMIT_TIMEOUT[]`,
            # a task the worker cannot find (here, taken out of its queue) is
            # cancelled from the scheduler alone; should it then run, its own
            # result is discarded
            ran = RemoteChannel(() -> Channel{Int}(10))
            blocker = Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) wait_remote_gate(gate)
            target = Dagger.@spawn scope=Dagger.scope(worker=wid, thread=1) put!(ran, 1)
            tid = Int(target.uid)
            @test timedwait(() -> is_fired(blocker) && is_fired(target), 60) == :ok
            taken = remotecall_fetch(wid, uid, tid) do uid, tid
                proc = Dagger.ThreadProc(myid(), 1)
                probe = Dagger.Sch.TaskSpec()
                probe.thunk_id = tid
                queued() = (ps = Dagger.Sch.maybe_proc_state(uid, proc)) !== nothing &&
                           lock(q -> haskey(q, probe), ps.state.queue)
                timedwait(queued, 60) == :ok || return nothing
                istate = Dagger.Sch.proc_state(uid, proc).state
                return lock(istate.queue) do q
                    idx = findfirst(kv -> kv.first.thunk_id == tid, q.xs)
                    spec, occupancy = q.xs[idx]
                    delete!(q, probe)
                    return (spec, occupancy)
                end
            end
            @test taken !== nothing
            epoch = stuck_fire()
            released = false
            Dagger.CANCEL_ADMIT_TIMEOUT[] = 2.0
            elapsed = @elapsed Dagger.cancel!(target; warn=false)
            @test 2.0 <= elapsed < 15
            Threads.atomic_sub!(epoch.count, 1)
            released = true
            @test is_interrupted(target)
            @test !(tid in cancel_bookkeeping(wid, uid).pre)
            # Hand it back to its queue: it runs, and its result is discarded
            remotecall_fetch(wid, uid, taken) do uid, (spec, occupancy)
                istate = Dagger.Sch.proc_state(uid, Dagger.ThreadProc(myid(), 1)).state
                lock(q -> push!(q, spec => occupancy), istate.queue)
                notify(istate.reschedule)
            end
            put!(gate, true)
            @test fetch(blocker) == 1
            @test timedwait(() -> isready(ran), 30) == :ok
            @test is_interrupted(target)
        finally
            released || Threads.atomic_sub!(epoch.count, 1)
            Dagger.CANCEL_ADMIT_TIMEOUT[] = old_timeout
            isready(gate) || put!(gate, true)
        end
        end
    end
    @testset "cancelling a finished task leaves no mark" begin
        # A task asked about that is found nowhere, and is no longer admitted,
        # has finished: its mark is removed again at once
        t = Dagger.@spawn 1+1
        @test fetch(t) == 2
        uid = Dagger.Sch.EAGER_STATE[].uid
        acted, handled, unaccounted = Dagger._cancel_on_worker([Int(t.uid)], false, uid, false, true, true)
        @test !acted
        @test isempty(handled)
        @test isempty(unaccounted)
        @test isempty(cancel_bookkeeping(1, uid).pre)
    end
    @testset "a cancellation storm leaves no bookkeeping behind" begin
        # Many queued tasks on every thread of every worker, cancelled as a
        # batch and released at once: each must be cancelled, and every entry
        # cancellation added along the way must have been removed again
        gate = RemoteChannel(() -> Channel{Bool}(1))
        ts = [Dagger.@spawn wait_remote_gate(gate) for _ in 1:2000]
        uid = Dagger.Sch.EAGER_STATE[].uid
        @test timedwait(() -> all(is_fired, ts), 120) == :ok
        Dagger.cancel!(ts; warn=false)
        put!(gate, true)
        @test all(is_interrupted, ts)
        ids = Set(Int(t.uid) for t in ts)
        for wid in procs()
            # Running tasks unregister after their results were posted
            drained = timedwait(120) do
                books = cancel_bookkeeping(wid, uid)
                isempty(books.pre) && isempty(books.cancelled) && isdisjoint(books.running, ids)
            end
            @test drained == :ok
        end
    end
    @testset "per-call" begin
        x = 2
        a = @spawn x + x
        @test a isa Dagger.DTask
        b = @spawn sum([x,1,2])
        c = @spawn a * b
        @test c isa Dagger.DTask
        @test fetch(a) == 4
        @test fetch(b) == 5
        @test fetch(c) == 20
    end
    @test Dagger.Sch.EAGER_CONTEXT[] isa Context
    @testset "keyword arguments" begin
        A = rand(4, 4)
        @test fetch(@spawn sum(A; dims=1)) ≈ sum(A; dims=1)

        @test_throws_unwrap (Dagger.DTaskFailedException, MethodError) fetch(@spawn sum(A; fakearg=2))

        @test fetch(@spawn reduce(+, A; dims=1, init=2.0)) ≈
              reduce(+, A; dims=1, init=2.0)
    end
    @testset "broadcast" begin
        A, B = rand(4), rand(4)
        @test fetch(@spawn A .+ B) ≈ A .+ B
        @test fetch(@spawn A .* B) ≈ A .* B
    end
    @testset "inner macro" begin
        A = rand(4)
        t = @spawn sum(@view A[2:3])
        @test t isa Dagger.DTask
        @test fetch(t) ≈ sum(@view A[2:3])
    end
    @testset "do block" begin
        A = rand(4)

        t = @spawn sum(A) do a
            a + 1
        end
        @test t isa Dagger.DTask
        @test fetch(t) ≈ sum(a->a+1, A)

        t = @spawn sum(A; dims=1) do a
            a + 1
        end
        @test t isa Dagger.DTask
        @test fetch(t) ≈ sum(a->a+1, A; dims=1)

        do_f = f -> f(42)
        t = @spawn do_f() do x
            x + 1
        end
        @test t isa Dagger.DTask
        @test fetch(t) == 43
    end
    @testset "anonymous direct call" begin
        A = rand(4)

        t = @spawn A->sum(A)
        @test t isa Dagger.DTask
        @test fetch(t) == sum(A)

        t = @spawn A->sum(A; dims=1)
        @test t isa Dagger.DTask
        @test fetch(t) == sum(A; dims=1)
    end
    @testset "getindex" begin
        A = rand(4, 4)

        t = @spawn A[1, 2]
        @test t isa Dagger.DTask
        @test fetch(t) == A[1, 2]

        t = @spawn A[2]
        @test t isa Dagger.DTask
        @test fetch(t) == A[2]

        B = @spawn rand(4, 4)
        t = @spawn B[1, 2]
        @test t isa Dagger.DTask
        @test fetch(t) == fetch(B)[1, 2]

        R = Ref(42)
        t = @spawn R[]
        @test t isa Dagger.DTask
        @test fetch(t) == 42
    end
    @testset "setindex!" begin
        A = Dagger.@mutable rand(4, 4)

        t = @spawn A[1, 2] = 3.0
        @test t isa Dagger.DTask
        @test fetch(t) == 3.0
        @test fetch(@spawn A[1, 2]) == 3.0

        t = @spawn A[2] = 4.0
        @test t isa Dagger.DTask
        @test fetch(t) == 4.0
        @test fetch(@spawn A[2]) == 4.0

        R = Dagger.@mutable Ref(42)
        t = @spawn R[] = 43
        @test t isa Dagger.DTask
        @test fetch(t) == 43
        @test fetch(@spawn R[]) == 43
    end
    @testset "NamedTuple" begin
        t = @spawn (;a=1, b=2)
        @test t isa Dagger.DTask
        @test fetch(t) == (;a=1, b=2)

        t = @spawn (;)
        @test t isa Dagger.DTask
        @test fetch(t) == (;)
    end
    @testset "getproperty" begin
        nt = (;a=1, b=2)

        t = @spawn nt.b
        @test t isa Dagger.DTask
        @test fetch(t) == nt.b

        nt2 = @spawn (;a=1, b=3)
        t = @spawn nt2.b
        @test t isa Dagger.DTask
        @test fetch(t) == fetch(nt2).b
    end
    @testset "broadcast" begin
        x = randn(100)

        t = @spawn abs.(x)
        @test t isa Dagger.DTask
        @test fetch(t) == abs.(x)
    end
    @testset "invalid expression" begin
        @test_throws LoadError eval(:(@spawn 1))
        @test_throws LoadError eval(:(@spawn begin 1 end))
        @test_throws LoadError eval(:(@spawn begin
            1+1
            1+1
        end))
    end
    @testset "waiting" begin
        a = @spawn sleep(1)
        @test !isready(a)
        wait(a)
        @test isready(a)
    end
    @testset "options" begin
        s = 1
        m = true
        a = @spawn single=s checkwid()
        b = @spawn meta=m ((_a)->_a isa Dagger.Chunk)(a)
        @test fetch(a)
        @test fetch(b)
    end
    @testset "errors" begin
        @testset "independent" begin
            a = @spawn error("Test")
            wait(a)
            @test isready(a)
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(a)
            b = @spawn 1+2
            @test fetch(b) == 3
        end
        @testset "direct vs indirect" begin
            a = @spawn error("Test")
            b = @spawn a+1

            ex = try
                fetch(a)
            catch err
                err
            end
            ex_str = sprint(io->Base.showerror(io, ex))
            @test occursin(r"^DTaskFailedException:", ex_str)
            @test occursin("Test", ex_str)
            @test !occursin("Root Task", ex_str)

            ex = try
                fetch(b)
            catch err
                err
            end
            ex_str = sprint(io->Base.showerror(io, ex))
            @test occursin("Test", ex_str)
            @test occursin("Root Task", ex_str)
        end
        @testset "single dependent" begin
            a = @spawn error("Test")
            b = @spawn a+2
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(a)
        end
        @testset "multi dependent" begin
            a = @spawn error("Test")
            b = @spawn a+2
            c = @spawn a*2
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(b)
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(c)
        end
        @testset "dependent chain" begin
            a = @spawn error("Test")
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(a)
            b = @spawn a+1
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(b)
            c = @spawn b+2
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(c)
        end
        @testset "dependent chain, only the last task referenced" begin
            # The upstream tasks can be deleted as soon as they fail
            function chain()
                s = @spawn sleep(1)
                a = @spawn (s->error("Test"))(s)
                b = @spawn a+1
                return @spawn b+2
            end
            c = chain()
            GC.gc(); GC.gc()
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(c)
        end
        @testset "single input" begin
            a = @spawn 1+1
            b = @spawn (a->error("Test"))(a)
            @test fetch(a) == 2
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(b)
        end
        @testset "multi input" begin
            a = @spawn 1+1
            b = @spawn 2*2
            c = @spawn ((a,b)->error("Test"))(a,b)
            @test fetch(a) == 2
            @test fetch(b) == 4
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(c)
        end
        @testset "diamond" begin
            a = @spawn 1+1
            b = @spawn a+1
            c = @spawn a*2
            d = @spawn ((b,c)->error("Test"))(b,c)
            @test fetch(a) == 2
            @test fetch(b) == 3
            @test fetch(c) == 4
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) fetch(d)
        end
    end
    if 2 in workers()
        @testset "remote spawn" begin
            a = fetch(Distributed.@spawnat 2 Dagger.@spawn 1+2)
            @test Dagger.Sch.EAGER_INIT[]
            @test fetch(Distributed.@spawnat 2 !(Dagger.Sch.EAGER_INIT[]))
            @test a isa Dagger.DTask
            @test fetch(a) == 3

            # Mild stress-test
            @test dynamic_fib(10) == 55

            # Errors on remote are correctly scrubbed (#430)
            t2 = remotecall_fetch(2) do
                t1 = Dagger.@spawn 1+"fail"
                Dagger.@spawn t1+1
            end
            @test_throws_unwrap (Dagger.DTaskFailedException, MethodError) fetch(t2)
        end
    end
    if nprocs() > 1
        @testset "undefined function" begin
            # Issues #254, #255

            # only defined on head node
            @eval evil_f(x) = x

            eager_thunks = map(1:10) do i
                single = isodd(i) ? 1 : first(workers())
                Dagger.@spawn single=single evil_f(i)
            end

            errored(t) = try
                fetch(t)
                false
            catch
                true
            end
            @test any(t->errored(t), eager_thunks)
            @test any(t->!errored(t), eager_thunks)
        end
    end
    @testset "function chunks" begin
        @testset "lazy API" begin
            a = delayed(+)(1,2)
            @test !(a.f isa Chunk)
            @test a.options.scope == nothing

            a = delayed(+; scope=NodeScope())(1,2)
            @test !(a.f isa Chunk)
            @test a.options.scope isa NodeScope

            @testset "Scope Restrictions" begin
                pls = ProcessLockedStruct(Ptr{Int}(42))
                ctx = Context([1, workers()...])

                # Negative test
                @test_skip !all(x->x==43, collect(ctx, delayed(vcat)([delayed(pls)(1) for i in 1:10]...)))
                # Positive tests (no serialization)
                @test all(x->x==43, collect(ctx, delayed(vcat)([delayed(pls; scope=ProcessScope())(1) for i in 1:10]...)))
                if nprocs() > 1
                    @test all(x->x==1, collect(ctx, delayed(vcat)([delayed(pls; scope=ProcessScope(first(workers())))(1) for i in 1:10]...)))
                end
            end
            @testset "Processor Data Movement" begin
                @everywhere Dagger.add_processor_callback!(()->MulProc(), :mulproc)
                plus_chunk = Dagger.tochunk(+, MulProc())
                @test collect(delayed(plus_chunk)(3,4)) == 12
                @everywhere Dagger.delete_processor_callback!(:mulproc)
            end
        end
        @testset "eager API" begin
            _a = Dagger.@spawn scope=NodeScope() 1+2
            a = Dagger.Sch._find_thunk(_a)
            @test !(a.f isa Chunk)
            @test a.options.scope isa NodeScope
        end
    end
    @testset "parent fetch child, one thread" begin
        # Issue #282

        s = p -> p == Dagger.ThreadProc(1, 1)
        f = (x) -> 10 + x
        g = (x) -> fetch(Dagger.@spawn proclist=s f(x))
        fetch(Dagger.@spawn proclist=s g(10))
    end
    @testset "no cross-scheduler Thunk usage" begin
        a = delayed(+)(1,2)
        @test_throws Exception Dagger.@spawn identity(a)
    end
    @testset "@sync support" begin
        result = Dagger.@spawn sleep(1)
        @test !isready(result)
        @sync begin
            result = Dagger.@spawn sleep(1)
        end
        @test isready(result)

        @test_throws Exception @sync begin
            Dagger.@spawn error()
        end
    end
    @testset "fetch_all" begin
        ts = [Dagger.@spawn(1+1) for _ in 1:4]
        @test Dagger.fetch_all(ts) == [2, 2, 2, 2]
        cs = map(t->fetch(t; raw=true), ts)
        @test Dagger.fetch_all(cs) == [2, 2, 2, 2]

        ts = Tuple(Dagger.@spawn(1+1) for _ in 1:4)
        @test Dagger.fetch_all(ts) == (2, 2, 2, 2)
        cs = fetch.(ts; raw=true)
        @test Dagger.fetch_all(cs) == (2, 2, 2, 2)

        t = Dagger.@spawn 1+1
        @test Dagger.fetch_all(t) == 2
        @test Dagger.fetch_all(fetch(t; raw=true)) == 2
    end
end
