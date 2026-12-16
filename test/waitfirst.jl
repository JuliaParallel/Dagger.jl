@everywhere begin
    # Block until something is put into `gate` (a `RemoteChannel`). `wait` does
    # not take the value, so one `put!` releases every task on the same gate.
    gated_value(gate, x) = (wait(gate); x)
    gated_myid(gate) = (wait(gate); Dagger.myid())
    gated_error(gate) = (wait(gate); error("gated failure"))
    # `fetchfirst(ts; cancel=true)`, reporting on `ack` as each listener starts
    # waiting on its task
    function wf_fetchfirst_acked(ts, ack)
        waitfn = t -> (put!(ack, nothing); wait(t))
        return fetch(Dagger._waitfirst(ts, true, waitfn))
    end
end

# Gated tasks yield while they wait, so with zero occupancy they never keep
# another task from running on the same thread
const WF_OCC = Dict(Dagger.ThreadProc=>0)
spawn_gated(gate, x) = Dagger.@spawn occupancy=WF_OCC gated_value(gate, x)
spawn_gated(gate, x, scope) = Dagger.@spawn occupancy=WF_OCC scope=scope gated_value(gate, x)
new_gate() = RemoteChannel(() -> Channel{Bool}(1))
# Releases every gate not released yet
wf_open(gates...) = foreach(g -> isready(g) || put!(g, true), gates)

# A watchdog that fails the test *and* stops it, so that a blocking call after
# it cannot hang the suite
const WF_TIMEOUT = 120
function wf_await(predicate, what)
    status = timedwait(predicate, WF_TIMEOUT)
    @test status == :ok
    status == :ok || error("Timed out waiting for $what")
    return
end
wf_fetch(t::Task) = (wf_await(() -> istaskdone(t), "a Julia task"); fetch(t))
wf_fetch(t::Dagger.DTask) = (wf_await(() -> isready(t), "a Dagger task"); fetch(t))
# Calls `f()` under the watchdog, rethrowing what it throws as it is
function wf_call(f)
    ok, value = wf_fetch(Threads.@spawn begin
        try
            (true, f())
        catch err
            (false, err)
        end
    end)
    ok || throw(value)
    return value
end

wf_is_interrupted(t) =
    try wf_fetch(t); false catch err
        Dagger.Sch.unwrap_nested_exception(err) isa InterruptException
    end

# Starts `waitfirst(ts; cancel)` on a Julia task, and returns that task once
# every listener is waiting on its task. Nothing in `ts` may finish before then,
# so the result can only come through the listeners. The task returns the chosen
# task and whether it was ready when `waitfirst` returned (or, with
# `fetch_result=true`, the chosen task's result).
function wf_started(ts; cancel=false, fetch_result=false)
    entered = Channel{Nothing}(length(ts))
    waitfn = t -> (put!(entered, nothing); wait(t))
    waiter = Threads.@spawn begin
        w = Dagger._waitfirst(ts, cancel, waitfn)
        fetch_result ? fetch(w) : (w, isready(w))
    end
    for _ in ts
        wf_await(() -> isready(entered), "a listener to start waiting")
        take!(entered)
    end
    return waiter
end

@testset "returns the task that finishes first, not the first listed" begin
    gate_a, gate_b, gate_c = new_gate(), new_gate(), new_gate()
    a = spawn_gated(gate_a, 1)
    b = spawn_gated(gate_b, 2)
    c = spawn_gated(gate_c, 3)
    try
        waiter = wf_started([a, b, c])
        put!(gate_b, true)
        w, ready = wf_fetch(waiter)
        @test w === b
        @test ready
        # It did not wait for the others
        @test !isready(a)
        @test !isready(c)
    finally
        wf_open(gate_a, gate_b, gate_c)
    end
    @test wf_fetch(a) == 1
    @test wf_fetch(c) == 3

    # A task that finishes after the scan, but before its listener waits on it
    gate_a, gate_b = new_gate(), new_gate()
    a = spawn_gated(gate_a, 1)
    b = spawn_gated(gate_b, 2)
    entered = Channel{Nothing}(2)
    go = Channel{Nothing}(1)
    waitfn = t -> begin
        put!(entered, nothing)
        t === b && take!(go)
        wait(t)
    end
    waiter = Threads.@spawn Dagger._waitfirst([a, b], false, waitfn)
    try
        for _ in 1:2
            wf_await(() -> isready(entered), "a listener to start")
            take!(entered)
        end
        put!(gate_b, true)
        wf_await(() -> isready(b), "`b` to finish")
        put!(go, nothing)
        @test wf_fetch(waiter) === b
    finally
        isready(go) || put!(go, nothing)
        wf_open(gate_a, gate_b)
    end
end

@testset "already finished tasks: the first of them in order" begin
    a = Dagger.@spawn 1+1
    b = Dagger.@spawn 2+2
    # Both are finished; order in the vector decides
    @test wf_fetch(a) == 2
    @test wf_fetch(b) == 4
    @test Dagger.waitfirst([b, a]) === b
    @test Dagger.waitfirst([a, b]) === a
    @test Dagger.waitfirst([a, a]) === a
    gate = new_gate()
    pending = spawn_gated(gate, 0)
    try
        @test wf_call(() -> Dagger.waitfirst([pending, a])) === a
        @test wf_call(() -> Dagger.fetchfirst([pending, b])) == 4
        # No listener is started
        no_listener = t -> error("no listener should wait on a task here")
        @test wf_call(() -> Dagger._waitfirst([pending, a], false, no_listener)) === a
    finally
        wf_open(gate)
    end
end

@testset "a failed task counts as finished" begin
    # Already finished, in either order
    bad = Dagger.@spawn error("first to finish")
    wf_await(() -> isready(bad), "a failing task")
    good = Dagger.@spawn 5+0
    @test wf_fetch(good) == 5
    @test Dagger.waitfirst([bad, good]) === bad
    @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) Dagger.fetchfirst([bad, good])
    @test Dagger.fetchfirst([good, bad]) == 5

    # ...with `cancel=true`: the others are still cancelled
    gate = new_gate()
    pending = spawn_gated(gate, 0)
    try
        @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) wf_call(() -> Dagger.fetchfirst([bad, pending]; cancel=true))
        @test wf_is_interrupted(pending)
    finally
        wf_open(gate)
    end

    # Failing while the others are still running, with and without `cancel`
    for cancel in (false, true)
        gate, fail_gate = new_gate(), new_gate()
        pending = spawn_gated(gate, 0)
        failing = Dagger.@spawn occupancy=WF_OCC gated_error(fail_gate)
        try
            waiter = wf_started([pending, failing]; cancel)
            put!(fail_gate, true)
            w, ready = wf_fetch(waiter)
            @test w === failing
            @test ready
            # (Listed first: with `cancel`, `pending` has finished too, cancelled)
            @test_throws_unwrap (Dagger.DTaskFailedException, ErrorException) wf_call(() -> Dagger.fetchfirst([failing, pending]))
            if cancel
                @test wf_is_interrupted(pending)
            else
                @test !isready(pending)
            end
        finally
            wf_open(gate, fail_gate)
        end
    end

    # A cancelled task has finished too
    gate, cancelled_gate = new_gate(), new_gate()
    pending = spawn_gated(gate, 0)
    cancelled = spawn_gated(cancelled_gate, 1)
    try
        Dagger.cancel!(cancelled; warn=false)
        wf_await(() -> isready(cancelled), "a cancelled task")
        @test wf_call(() -> Dagger.waitfirst([pending, cancelled])) === cancelled
        err = try wf_call(() -> Dagger.fetchfirst([pending, cancelled])); nothing catch e; e end
        @test Dagger.Sch.unwrap_nested_exception(err) isa InterruptException
    finally
        wf_open(gate, cancelled_gate)
    end
end

@testset "invalid arguments" begin
    @test_throws ArgumentError wf_call(() -> Dagger.waitfirst(Dagger.DTask[]))
    @test_throws ArgumentError wf_call(() -> Dagger.fetchfirst(Dagger.DTask[]))
    a = Dagger.@spawn 1+1
    @test wf_fetch(a) == 2
    gate = new_gate()
    pending = spawn_gated(gate, 7)
    try
        # An unlaunched task, as with `wait`, wherever it is in the vector, and
        # before anything is chosen or cancelled
        t = Dagger.spawn_bulk() do
            u = Dagger.@spawn 1+1
            @test_throws ConcurrencyViolationError wf_call(() -> Dagger.waitfirst([u]))
            @test_throws ConcurrencyViolationError wf_call(() -> Dagger.fetchfirst([u]))
            @test_throws ConcurrencyViolationError wf_call(() -> Dagger.waitfirst([a, u]))
            @test_throws ConcurrencyViolationError wf_call(() -> Dagger.waitfirst([u, a]; cancel=true))
            @test_throws ConcurrencyViolationError wf_call(() -> Dagger.waitfirst([pending, u]; cancel=true))
            u
        end
        @test wf_fetch(t) == 2
    finally
        wf_open(gate)
    end
    # `pending` was not cancelled
    @test wf_fetch(pending) == 7
end

@testset "an error while waiting" begin
    # Waiting on a task can throw without the task having finished (for a
    # remote task, if the worker owning it exits).

    # Thrown when it is the first report, before anything is cancelled. The
    # wait on `b`, the second task, throws while both tasks are still running.
    gate = new_gate()
    entered = Channel{Nothing}(2)
    fail_now = Channel{Nothing}(1)
    injected = ErrorException("injected wait failure")
    a = spawn_gated(gate, 1)
    b = spawn_gated(gate, 2)
    waitfn = t -> begin
        put!(entered, nothing)
        if t === b
            take!(fail_now)
            throw(injected)
        end
        wait(t)
    end
    waiter = Threads.@spawn Dagger._waitfirst([a, b], true, waitfn)
    try
        for _ in 1:2
            wf_await(() -> isready(entered), "a listener to start")
            take!(entered)
        end
        put!(fail_now, nothing)
        err = try
            wf_fetch(waiter)
            nothing
        catch e
            e
        end
        @test err isa TaskFailedException
        if err isa TaskFailedException
            @test err.task.exception === injected
        end
        @test !isready(a)
        @test !isready(b)
    finally
        isready(fail_now) || put!(fail_now, nothing)
        wf_open(gate)
    end
    # Nothing was cancelled
    @test wf_fetch(a) == 1
    @test wf_fetch(b) == 2

    # Ignored when a task has already been chosen
    gate_a, gate_b = new_gate(), new_gate()
    entered = Channel{Nothing}(2)
    fail_now = Channel{Nothing}(1)
    failed = Channel{Nothing}(1)
    a = spawn_gated(gate_a, 1)
    b = spawn_gated(gate_b, 2)
    waitfn = t -> begin
        put!(entered, nothing)
        if t === b
            take!(fail_now)
            put!(failed, nothing)
            throw(ErrorException("injected wait failure, after the choice"))
        end
        wait(t)
    end
    waiter = Threads.@spawn Dagger._waitfirst([a, b], false, waitfn)
    try
        for _ in 1:2
            wf_await(() -> isready(entered), "a listener to start")
            take!(entered)
        end
        put!(gate_a, true)
        @test wf_fetch(waiter) === a
        put!(fail_now, nothing)
        wf_await(() -> isready(failed), "the late listener error")
        @test !isready(b)
    finally
        isready(fail_now) || put!(fail_now, nothing)
        wf_open(gate_a, gate_b)
    end
    @test wf_fetch(b) == 2
end

@testset "cancel=true cancels only the unfinished tasks" begin
    gate, winner_gate, bystander_gate = new_gate(), new_gate(), new_gate()
    losers = [spawn_gated(gate, i) for i in 1:3]
    done_before = Dagger.@spawn 10+0
    @test wf_fetch(done_before) == 10
    winner = spawn_gated(winner_gate, 7)
    # Not passed to `waitfirst`
    bystander = spawn_gated(bystander_gate, 11)
    try
        # `done_before` is already finished, so it is returned at once, and the
        # cancellation logs no warning
        @test (@test_logs wf_call(() -> Dagger.fetchfirst([losers..., done_before, winner]; cancel=true))) == 10
        @test all(wf_is_interrupted, losers)
        @test wf_is_interrupted(winner)
        @test wf_fetch(done_before) == 10
        @test !isready(bystander)
    finally
        wf_open(gate, winner_gate, bystander_gate)
    end
    @test wf_fetch(bystander) == 11

    # The winner itself is never cancelled, even when listed twice
    gate, winner_gate = new_gate(), new_gate()
    loser = spawn_gated(gate, 1)
    winner = spawn_gated(winner_gate, 8)
    try
        waiter = wf_started([winner, loser, winner, loser]; cancel=true)
        put!(winner_gate, true)
        w, ready = wf_fetch(waiter)
        @test w === winner
        @test ready
        @test wf_fetch(winner) == 8
        @test wf_is_interrupted(loser)
    finally
        wf_open(gate, winner_gate)
    end

    # A task that finished before the cancellation keeps its result
    a = Dagger.@spawn 1+0
    b = Dagger.@spawn 2+0
    @test wf_fetch(a) == 1
    @test wf_fetch(b) == 2
    gate = new_gate()
    c = spawn_gated(gate, 3)
    try
        @test wf_call(() -> Dagger.waitfirst([a, b, c]; cancel=true)) === a
        @test wf_fetch(b) == 2
        @test wf_is_interrupted(c)
    finally
        wf_open(gate)
    end

    # Without `cancel`, the other tasks keep running
    gate, first_gate = new_gate(), new_gate()
    others = [spawn_gated(gate, i) for i in 1:2]
    first_done = spawn_gated(first_gate, 3)
    try
        waiter = wf_started([others..., first_done]; fetch_result=true)
        put!(first_gate, true)
        @test wf_fetch(waiter) == 3
        @test !any(isready, others)
    finally
        wf_open(gate, first_gate)
    end
    @test wf_fetch.(others) == [1, 2]
end

@testset "listeners do not see the caller's dynamic scope" begin
    sv = Dagger.ScopedValue(0)
    seen = Channel{Int}(1)
    gate = new_gate()
    a = spawn_gated(gate, 1)
    waitfn = t -> (put!(seen, sv[]); wait(t))
    waiter = Dagger.with(sv => 1) do
        Threads.@spawn (sv[], Dagger._waitfirst([a], false, waitfn))
    end
    try
        wf_await(() -> isready(seen), "the listener")
        @test take!(seen) == 0
        put!(gate, true)
        caller_sees, w = wf_fetch(waiter)
        @test caller_sees == 1
        @test w === a
    finally
        wf_open(gate)
    end
end

# Binds a fresh object to `sv` and runs `waitfirst(ts)` in that scope. The
# object is created and bound inside the waiter, so retaining the finished
# waiter does not retain it through the waiter's inherited scope
@noinline function wf_scoped_waitfirst(sv, ts, waitfn, wrs)
    obj = Ref(:caller_state)
    put!(wrs, WeakRef(obj))
    return Dagger.with(() -> Dagger._waitfirst(ts, false, waitfn), sv => obj)
end

# Starts `waitfirst([a, b])` with a fresh object bound to `sv`, and, once `a`
# (released here) has been chosen while the listener on `b` is still waiting,
# returns the chosen task and a weak reference to that object. The binding is
# made inside `waiter`, so that `waiter`, once finished, does not hold it
@noinline function wf_scope_probe(sv, a, b, gate_a)
    wrs = Channel{WeakRef}(1)
    entered = Channel{Nothing}(2)
    waitfn = t -> (put!(entered, nothing); wait(t))
    waiter = Threads.@spawn wf_scoped_waitfirst(sv, [a, b], waitfn, wrs)
    for _ in 1:2
        wf_await(() -> isready(entered), "a listener to start")
        take!(entered)
    end
    put!(gate_a, true)
    return wf_fetch(waiter), take!(wrs)
end

@testset "listeners do not keep the caller's dynamic scope alive" begin
    sv = Dagger.ScopedValue{Any}(nothing)
    gate_a, gate_b = new_gate(), new_gate()
    a = spawn_gated(gate_a, 1)
    b = spawn_gated(gate_b, 2)
    try
        w, wr = wf_scope_probe(sv, a, b, gate_a)
        @test w === a
        # The listener on `b` is still waiting: nothing kept for it may hold
        # what the caller bound in its scope
        GC.gc(true); GC.gc(true)
        @test wr.value === nothing
    finally
        wf_open(gate_a, gate_b)
    end
end

@testset "inside a Dagger task" begin
    # The outer task and the tasks it waits on are pinned to the same thread,
    # which the outer task occupies: they cannot run, let alone finish, until
    # it gives that thread up, which `waitfirst` must do while it blocks.
    pinned = Dagger.scope(worker=1, thread=1)
    outer = Dagger.@spawn scope=pinned (() -> begin
        ts = [Dagger.@spawn scope=pinned identity(i) for i in 1:3]
        pending = !any(isready, ts)
        (Dagger.fetchfirst(ts), pending)
    end)()
    value, pending = wf_fetch(outer)
    @test value in 1:3
    @test pending

    # With cancellation, and a gated task on the same thread
    gate = new_gate()
    outer = Dagger.@spawn scope=pinned (() -> begin
        g = Dagger.@spawn occupancy=WF_OCC scope=pinned gated_value(gate, 0)
        f = Dagger.@spawn scope=pinned identity(5)
        pending = !isready(f)
        (Dagger.fetchfirst([g, f]; cancel=true), g, pending)
    end)()
    try
        value, g, pending = wf_fetch(outer)
        @test value == 5
        @test pending
        @test wf_is_interrupted(g)
    finally
        wf_open(gate)
    end

    # A loser that occupies the thread: it starts once the outer task gives the
    # thread up, and holds it until cancelled. `waitfirst` must cancel it
    # before taking the thread back, or the two wait on each other forever.
    running, loser_gate, winner_gate = new_gate(), new_gate(), new_gate()
    outer = Dagger.@spawn scope=pinned (() -> begin
        loser = Dagger.@spawn scope=pinned (() -> begin
            put!(running, true)
            wait(loser_gate)
            0
        end)()
        winner = Dagger.@spawn occupancy=WF_OCC scope=pinned gated_value(winner_gate, 5)
        (Dagger.fetchfirst([loser, winner]; cancel=true), loser)
    end)()
    try
        wf_await(() -> isready(running), "the occupying loser to start")
        put!(winner_gate, true)
        value, loser = wf_fetch(outer)
        @test value == 5
        @test wf_is_interrupted(loser)
    finally
        wf_open(running, loser_gate, winner_gate)
    end

    # The thread is usable afterwards
    @test wf_fetch(Dagger.@spawn scope=pinned 1+1) == 2
end

if length(procs()) > 1
    @testset "tasks on another worker" begin
        wid = last(workers())
        remote = Dagger.scope(worker=wid)

        # The winner runs remotely
        gate, winner_gate = new_gate(), new_gate()
        losers = [spawn_gated(gate, i) for i in 1:2]
        winner = Dagger.@spawn occupancy=WF_OCC scope=remote gated_myid(winner_gate)
        try
            waiter = wf_started([losers..., winner]; fetch_result=true)
            put!(winner_gate, true)
            @test wf_fetch(waiter) == wid
        finally
            wf_open(gate, winner_gate)
        end

        # The losers run remotely and are cancelled there
        gate, winner_gate = new_gate(), new_gate()
        losers = [spawn_gated(gate, i, remote) for i in 1:2]
        winner = spawn_gated(winner_gate, 5)
        try
            waiter = wf_started([losers..., winner]; cancel=true, fetch_result=true)
            put!(winner_gate, true)
            @test wf_fetch(waiter) == 5
            @test all(wf_is_interrupted, losers)
        finally
            wf_open(gate, winner_gate)
        end

        # Called on another worker, with tasks it did not spawn
        gate, winner_gate = new_gate(), new_gate()
        losers = [spawn_gated(gate, i) for i in 1:2]
        winner = spawn_gated(winner_gate, 9)
        ts = [losers..., winner]
        ack = RemoteChannel(() -> Channel{Nothing}(length(ts)))
        try
            waiter = Threads.@spawn remotecall_fetch(wf_fetchfirst_acked, wid, ts, ack)
            for _ in ts
                wf_await(() -> isready(ack), "a listener on worker $wid to start waiting")
                take!(ack)
            end
            put!(winner_gate, true)
            @test wf_fetch(waiter) == 9
            @test all(wf_is_interrupted, losers)
        finally
            wf_open(gate, winner_gate)
        end
    end
end
