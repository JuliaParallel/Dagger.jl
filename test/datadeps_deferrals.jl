using Distributed

# Observe real queue dispatch, so launch_wait retains bulk submission when
# every input is ready and can make progress when an input is unfinished.
mutable struct DeferralQueueObserver <: Dagger.AbstractTaskQueue
    upper::Dagger.AbstractTaskQueue
    singles::Int
    bulks::Int
end

function Dagger.enqueue!(queue::DeferralQueueObserver, pair::Pair{Dagger.DTaskSpec,Dagger.DTask})
    queue.singles += 1
    return Dagger.enqueue!(queue.upper, pair)
end
function Dagger.enqueue!(queue::DeferralQueueObserver, pairs::Vector{Pair{Dagger.DTaskSpec,Dagger.DTask}})
    queue.bulks += 1
    return Dagger.enqueue!(queue.upper, pairs)
end

function deferral_test_fetch(task; seconds=30)
    timedwait(() -> istaskdone(task), seconds; pollint=0.01) === :ok ||
        error("Datadeps deferral did not finish within $seconds seconds")
    return fetch(task)
end

@testset "Datadeps deferral progress and ordering" begin
    # Events and mutable observations below belong to the calling process.
    Dagger.with_options(; scope=Dagger.scope(worker=myid())) do
        ready = Dagger.@spawn identity(1)
        @test deferral_test_fetch(ready) == 1

        @testset "ready arguments retain bulk dispatch and the body result" begin
            for value in (1, ready)
                observer = DeferralQueueObserver(Dagger.DefaultTaskQueue(), 0, 0)
                result = Dagger.with_options(; task_queue=observer) do
                    Dagger.spawn_datadeps(; launch_wait=true) do
                        Dagger.@spawn identity(In(value))
                        :body_result
                    end
                end
                @test result === :body_result
                @test observer.bulks > 0
            end
        end

        @testset "an in-region producer can launch before its consumer is planned" begin
            observer = DeferralQueueObserver(Dagger.DefaultTaskQueue(), 0, 0)
            consumer = Ref{Any}(nothing)
            caller = Threads.@spawn Dagger.with_options(; task_queue=observer) do
                Dagger.spawn_datadeps(; launch_wait=true) do
                    producer = Dagger.@spawn identity(1)
                    consumer[] = Dagger.@spawn identity(In(producer))
                    :body_result
                end
            end
            @test deferral_test_fetch(caller) === :body_result
            @test deferral_test_fetch(consumer[]) == 1
            @test observer.bulks == 0
            @test observer.singles >= 2
        end

        @testset "a deferred write stays before the following write" begin
            for launch_wait in (false, true)
                gate = Base.Event()
                started = Threads.Atomic{Bool}(false)
                producer = Dagger.@spawn (() -> (started[] = true; wait(gate); 1))()
                @test timedwait(() -> started[], 20) === :ok
                X = [0]
                caller = Threads.@spawn Dagger.spawn_datadeps(; launch_wait) do
                    Dagger.@spawn setindex!(InOut(X), producer, 1)
                    Dagger.@spawn fill!(InOut(X), 2)
                    :body_result
                end
                try
                    @test timedwait(() -> istaskdone(caller), 0.5) === :timed_out
                finally
                    notify(gate)
                end
                @test deferral_test_fetch(caller) === :body_result
                @test X == [2]
            end
        end

        @testset "an unfinished producer's failure is observable" begin
            gate = Base.Event()
            started = Threads.Atomic{Bool}(false)
            producer = Dagger.@spawn (() -> (started[] = true; wait(gate); error("deferred producer failure")))()
            @test timedwait(() -> started[], 20) === :ok
            caller = Threads.@spawn try
                Dagger.spawn_datadeps(; launch_wait=true) do
                    Dagger.@spawn identity(In(producer))
                end
                nothing
            catch err
                err
            end
            try
                @test timedwait(() -> istaskdone(caller), 0.5) === :timed_out
            finally
                notify(gate)
            end
            @test deferral_test_fetch(caller) isa Dagger.DTaskFailedException
        end

        @testset "nested planning releases its processor while waiting" begin
            scope = Dagger.ExactScope(Dagger.ThreadProc(1, 1))
            caller = Dagger.@spawn scope=scope (() -> Dagger.spawn_datadeps(; launch_wait=true) do
                producer = Dagger.@spawn identity(1)
                Dagger.@spawn identity(In(producer))
                :nested_result
            end)()
            @test deferral_test_fetch(caller) === :nested_result
        end
    end
end

@testset "A worker-owned region waits on the existing task future" begin
    for worker in procs()
        worker == myid() && continue
        for should_fail in (false, true)
            gate = RemoteChannel(() -> Channel{Bool}(1), myid())
            started = RemoteChannel(() -> Channel{Bool}(1), myid())
            phase = RemoteChannel(() -> Channel{Bool}(1), myid())
            caller = remotecall(worker, gate, started, phase, should_fail) do gate, started, phase, should_fail
                producer = Dagger.@spawn scope=Dagger.scope(worker=1) (() -> begin
                    put!(started, true)
                    take!(gate)
                    should_fail && error("remote deferred producer failure")
                    1
                end)()
                take!(started)
                region = Threads.@spawn try
                    Dagger.with_options(; scope=Dagger.scope(worker=myid())) do
                        Dagger.spawn_datadeps(; launch_wait=true) do
                            Dagger.@spawn identity(In(producer))
                            :body_result
                        end
                    end
                catch err
                    err isa Dagger.DTaskFailedException || rethrow()
                    :producer_failed
                end
                pending = timedwait(() -> istaskdone(region), 0.5) === :timed_out
                put!(phase, true)
                timedwait(() -> istaskdone(region), 30) === :ok ||
                    error("Worker-owned Datadeps region did not finish")
                (pending, fetch(region))
            end
            try
                @test timedwait(() -> isready(phase), 60) === :ok
            finally
                put!(gate, true)
            end
            @test timedwait(() -> isready(caller), 60) === :ok
            pending, result = fetch(caller)
            @test pending
            @test result === (should_fail ? :producer_failed : :body_result)
        end
    end
end
