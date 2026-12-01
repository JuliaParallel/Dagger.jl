function task_queue_update(r, op, x, y)
    r[] += 1
    return op(x, y)
end
function task_queue_wait_update(w, r, op, x, y)
    wait(w)
    r[] += 1
    return op(x, y)
end

@testset "EagerTaskQueue" begin
    r = Ref(0)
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
    r = Ref(0)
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
    r = Ref(0)
    R = Dagger.@mutable r
    w = Condition()
    occ = Dict(Dagger.ThreadProc=>0)
    d = Dagger.spawn_sequential() do
        b = Dagger.@spawn occupancy=occ task_queue_wait_update(w, R, *, 2, 3)
        c = Dagger.@spawn occupancy=occ task_queue_wait_update(w, R, +, 3, 4)
        Dagger.@spawn task_queue_wait_update(w, R, /, c, b)
    end
    sleep(1); @test r[] == 0
    notify(w); sleep(0.1); @test r[] == 1
    sleep(0.1); notify(w); sleep(0.1); @test r[] == 2
    sleep(0.1); notify(w); sleep(0.1); @test r[] == 3
    @test fetch(d) == (3+4) / (2*3)
end

@testset "LazyTaskQueue within InOrderTaskQueue" begin
    r = Ref(0)
    R = Dagger.@mutable r
    w = Condition()
    occ = Dict(Dagger.ThreadProc=>0)
    Dagger.spawn_sequential() do
        Dagger.spawn_bulk() do
            for i in 1:10
                Dagger.@spawn occupancy=occ task_queue_wait_update(w, R, *, 2, 3)
            end

            # Tasks not launched until end of block
            sleep(0.1); notify(w); sleep(0.1); @test r[] == 0
        end
        sleep(0.1); notify(w); sleep(0.1); @test r[] == 10

        Dagger.spawn_bulk() do
            for i in 1:5
                Dagger.@spawn occupancy=occ task_queue_wait_update(w, R, *, 2, 3)
            end
        end
        Dagger.spawn_bulk() do
            for i in 1:5
                Dagger.@spawn occupancy=occ task_queue_wait_update(w, R, *, 2, 3)
            end
        end
        # Second task group has a dependency on first task group
        sleep(0.1); notify(w); sleep(0.1); @test r[] == 15
        sleep(0.1); notify(w); sleep(0.1); @test r[] == 20
    end
end

@testset "InOrderTaskQueue within LazyTaskQueue" begin
    r = Ref(0)
    R = Dagger.@mutable r
    w = Condition()
    occ = Dict(Dagger.ThreadProc=>0)
    d = Dagger.spawn_bulk() do
        _d = Dagger.spawn_sequential() do
            b = Dagger.@spawn occupancy=occ task_queue_wait_update(w, R, *, 2, 3)
            c = Dagger.@spawn occupancy=occ task_queue_wait_update(w, R, +, 3, 4)
            Dagger.@spawn task_queue_wait_update(w, R, /, c, b)
        end
        sleep(1); notify(w); sleep(0.1); @test r[] == 0
        _d
    end
    sleep(0.1); @test r[] == 0
    notify(w); sleep(0.1); @test r[] == 1
    notify(w); sleep(0.1); @test r[] == 2
    notify(w); sleep(0.1); @test r[] == 3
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
    pending = Dagger.EagerThunk(0, Dagger.ThunkFuture(), completed.finalizer_ref)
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
    pending = [Dagger.EagerThunk(0, Dagger.ThunkFuture(), completed.finalizer_ref) for _ in 1:4]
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
    @test all(last(pair) in tasks for pair in parent.tasks)
    Dagger.enqueue!(Dagger.EagerTaskQueue(), parent.tasks)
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
        scoped = Dagger.InOrderTaskQueue(Dagger.EagerTaskQueue())
        queue = Dagger.with_options(; task_queue=scoped) do
            Dagger.MONITOR_QUEUE[]
        end
        @test queue.upper_queue isa Dagger.EagerTaskQueue
        task = Dagger.spawn_sequential() do
            Dagger.@spawn identity(25)
        end
        @test fetch(task) == 25
        @test any(ref -> ref.value === task, queue.running_tasks)
        @test isempty(scoped.prev_tasks)
    end)
end
