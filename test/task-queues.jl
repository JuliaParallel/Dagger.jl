function task_queue_update(r, op, x, y)
    Threads.atomic_add!(r, 1)
    return op(x, y)
end
function task_queue_wait_update(w, waiting, r, op, x, y)
    # Register that we are about to park *while holding the lock*, then wait.
    # `wait` atomically releases the lock and enqueues us on the condition, so
    # any notifier that subsequently acquires the lock is guaranteed to see us
    # parked. This makes the notify/wait handshake free of lost-wakeup races.
    @lock w begin
        Threads.atomic_add!(waiting, 1)
        wait(w)
    end
    Threads.atomic_add!(r, 1)
    return op(x, y)
end

# Spin (with a generous timeout) until `pred` holds. Used to replace fixed
# `sleep`-based timing, which is inherently flaky on busy/multithreaded CI.
function wait_for_condition(pred; timeout=60.0)
    tstart = time()
    while !pred()
        if time() - tstart > timeout
            error("task-queues test timed out waiting for a condition to hold")
        end
        sleep(0.005)
    end
    return nothing
end
# Block until at least `n` tasks are parked in `wait(w)`.
wait_until_parked(waiting, n) = wait_for_condition(() -> waiting[] >= n)
# Block until the shared counter `r` has reached at least `n`.
wait_until_count(r, n) = wait_for_condition(() -> r[] >= n)

@testset "DefaultTaskQueue" begin
    r = Threads.Atomic{Int}(0)
    R = Dagger.@mutable r
    d = begin
        b = Dagger.@spawn task_queue_update(R, *, 2, 3)
        wait(b); @test r[] == 1
        c = Dagger.@spawn task_queue_update(R, +, 3, 4)
        wait(c); @test r[] == 2
        Dagger.@spawn task_queue_update(R, /, c, b)
    end
    wait(d)
    @test r[] == 3
end

@testset "LazyTaskQueue" begin
    r = Threads.Atomic{Int}(0)
    R = Dagger.@mutable r
    d = Dagger.spawn_bulk() do
        b = Dagger.@spawn task_queue_update(R, *, 2, 3)
        @test_throws ConcurrencyViolationError wait(b); @test r[] == 0
        c = Dagger.@spawn task_queue_update(R, +, 3, 4)
        @test_throws ConcurrencyViolationError wait(c); @test r[] == 0
        Dagger.@spawn task_queue_update(R, /, c, b)
    end
    @test fetch(d) == (3+4) / (2*3)
    @test r[] == 3
end

@testset "InOrderTaskQueue" begin
    r = Threads.Atomic{Int}(0)
    R = Dagger.@mutable r
    w = Threads.Condition()
    waiting = Threads.Atomic{Int}(0)
    occ = Dict(Dagger.ThreadProc=>0)
    d = Dagger.spawn_sequential() do
        b = Dagger.@spawn occupancy=occ task_queue_wait_update(w, waiting, R, *, 2, 3)
        c = Dagger.@spawn occupancy=occ task_queue_wait_update(w, waiting, R, +, 3, 4)
        Dagger.@spawn task_queue_wait_update(w, waiting, R, /, c, b)
    end
    # Tasks run one-at-a-time; release each once it has actually parked.
    wait_until_parked(waiting, 1); @test r[] == 0
    @lock w notify(w); wait_until_count(r, 1); @test r[] == 1
    wait_until_parked(waiting, 2)
    @lock w notify(w); wait_until_count(r, 2); @test r[] == 2
    wait_until_parked(waiting, 3)
    @lock w notify(w); wait_until_count(r, 3); @test r[] == 3
    @test fetch(d) == (3+4) / (2*3)
end

@testset "LazyTaskQueue within InOrderTaskQueue" begin
    r = Threads.Atomic{Int}(0)
    R = Dagger.@mutable r
    w = Threads.Condition()
    waiting = Threads.Atomic{Int}(0)
    occ = Dict(Dagger.ThreadProc=>0)
    Dagger.spawn_sequential() do
        Dagger.spawn_bulk() do
            for i in 1:10
                Dagger.@spawn occupancy=occ task_queue_wait_update(w, waiting, R, *, 2, 3)
            end

            # Tasks not launched until end of block
            @test r[] == 0
        end
        # All 10 tasks launch together; release them once all are parked.
        wait_until_parked(waiting, 10)
        @lock w notify(w); wait_until_count(r, 10); @test r[] == 10

        Dagger.spawn_bulk() do
            for i in 1:5
                Dagger.@spawn occupancy=occ task_queue_wait_update(w, waiting, R, *, 2, 3)
            end
        end
        Dagger.spawn_bulk() do
            for i in 1:5
                Dagger.@spawn occupancy=occ task_queue_wait_update(w, waiting, R, *, 2, 3)
            end
        end
        # Second task group has a dependency on first task group
        wait_until_parked(waiting, 15)
        @lock w notify(w); wait_until_count(r, 15); @test r[] == 15
        wait_until_parked(waiting, 20)
        @lock w notify(w); wait_until_count(r, 20); @test r[] == 20
    end
end

@testset "InOrderTaskQueue within LazyTaskQueue" begin
    r = Threads.Atomic{Int}(0)
    R = Dagger.@mutable r
    w = Threads.Condition()
    waiting = Threads.Atomic{Int}(0)
    occ = Dict(Dagger.ThreadProc=>0)
    d = Dagger.spawn_bulk() do
        _d = Dagger.spawn_sequential() do
            b = Dagger.@spawn occupancy=occ task_queue_wait_update(w, waiting, R, *, 2, 3)
            c = Dagger.@spawn occupancy=occ task_queue_wait_update(w, waiting, R, +, 3, 4)
            Dagger.@spawn task_queue_wait_update(w, waiting, R, /, c, b)
        end
        # Tasks are not launched until the bulk block ends
        @test r[] == 0
        _d
    end
    wait_until_parked(waiting, 1); @test r[] == 0
    @lock w notify(w); wait_until_count(r, 1); @test r[] == 1
    wait_until_parked(waiting, 2)
    @lock w notify(w); wait_until_count(r, 2); @test r[] == 2
    wait_until_parked(waiting, 3)
    @lock w notify(w); wait_until_count(r, 3); @test r[] == 3
    @test fetch(d) == (3+4) / (2*3)
end

@everywhere function task_queue_propagated()
    return Dagger.get_options(:task_queue, nothing) !== nothing
end

@testset "Non-propagation" begin
    Dagger.spawn_sequential() do
        @test task_queue_propagated()
        @test !fetch(Dagger.@spawn task_queue_propagated())
    end
end

@testset "MonitorTaskQueue bounds completed history" begin
    queue = Dagger.MonitorTaskQueue()
    completed = Dagger.@spawn identity(1)
    wait(completed)
    pending = Dagger.DTask(0, Dagger.ThunkFuture(), Dagger.DTaskMetadata(Any))
    Dagger.track_monitor_task!(queue, pending)
    for _ in 1:5000
        Dagger.track_monitor_task!(queue, completed)
    end
    @test length(queue.running_tasks) < 1200
    @test any(ref -> ref.value === pending, queue.running_tasks)
end

@testset "MonitorTaskQueue compacts a completed prefix" begin
    queue = Dagger.MonitorTaskQueue()
    completed = Dagger.@spawn identity(1)
    wait(completed)
    pending = [Dagger.DTask(0, Dagger.ThunkFuture(), Dagger.DTaskMetadata(Any)) for _ in 1:4]
    append!(queue.running_tasks, [WeakRef(completed) for _ in 1:8])
    append!(queue.running_tasks, WeakRef.(pending))
    push!(queue.running_tasks, WeakRef(nothing))
    @test Dagger.prune_monitor_tasks!(queue) == 9
    @test [ref.value for ref in queue.running_tasks] == pending
    @test Dagger.prune_monitor_tasks!(queue) == 0
end

@testset "Explicit MonitorTaskQueue submits through its parent" begin
    queue = Dagger.MonitorTaskQueue()
    task = Dagger.with_options(;task_queue=queue) do
        Dagger.@spawn identity(19)
    end
    @test fetch(task) == 19
    @test length(queue.running_tasks) == 1
end

@testset "MonitorTaskQueue composes with nested queues" begin
    parent = Dagger.LazyTaskQueue()
    queue = Dagger.with_options(; task_queue=parent) do
        Dagger.MonitorTaskQueue()
    end
    tasks = Dagger.with_options(; task_queue=queue) do
        Dagger.spawn_sequential() do
            first = Dagger.@spawn identity(21)
            rest = Dagger.spawn_bulk() do
                [Dagger.@spawn identity(i) for i in 22:23]
            end
            [first; rest]
        end
    end
    @test length(parent.tasks) == 3
    @test length(queue.running_tasks) == 3
    @test all(pair.task in tasks for pair in parent.tasks)
    Dagger.enqueue!(Dagger.DefaultTaskQueue(), parent.tasks)
    @test fetch.(tasks) == [21, 22, 23]

    waiting = Dagger.MonitorTaskQueue()
    result = Dagger.with_options(; task_queue=waiting) do
        Dagger.wait_all() do
            Dagger.@spawn identity(24)
        end
    end
    @test fetch(result) == 24
    @test length(waiting.running_tasks) == 1
end

@testset "Default monitor does not retain a scoped parent" begin
    fetch(@async begin
        scoped = Dagger.InOrderTaskQueue(Dagger.DefaultTaskQueue())
        queue = Dagger.with_options(; task_queue=scoped) do
            Dagger.MONITOR_QUEUE[]
        end
        @test queue.upper_queue isa Dagger.DefaultTaskQueue
        task = Dagger.spawn_sequential() do
            Dagger.@spawn identity(25)
        end
        @test fetch(task) == 25
        @test any(ref -> ref.value === task, queue.running_tasks)
        @test isempty(scoped.prev_tasks)
    end)
end

@testset "Default monitors belong to their Julia task" begin
    parent = Dagger.MONITOR_QUEUE[]
    separate, value, result, empty_after = fetch(Threads.@spawn begin
        queue = Dagger.MONITOR_QUEUE[]
        task = Dagger.@spawn identity(27)
        result = Dagger.monitor()
        (queue !== parent, fetch(task), result, isempty(queue.running_tasks))
    end)
    @test separate
    @test value == 27
    @test result === nothing
    @test empty_after
end

@noinline function register_unretained_monitor_task(queue)
    task = Dagger.DTask(0, Dagger.ThunkFuture(), Dagger.DTaskMetadata(Any))
    ref = WeakRef(task)
    Dagger.track_monitor_task!(queue, task)
    return ref
end

@testset "Monitor entries do not root unlaunched handles" begin
    queue = Dagger.MonitorTaskQueue()
    ref = register_unretained_monitor_task(queue)
    GC.gc()
    @test ref.value === nothing
    @test Dagger.prune_monitor_tasks!(queue) == 1
    @test isempty(queue.running_tasks)
end
