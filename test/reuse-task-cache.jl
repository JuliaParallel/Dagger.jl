using Test

@testset "Lazy reusable task slots" begin
    setup_calls = Ref(0)
    setup(task) = (setup_calls[] += 1; Dagger.set_task_migratable!(task))
    cache = Dagger.ReusableTaskCache(32)
    Dagger.reusable_task_cache_init!(setup, cache)
    @test setup_calls[] == 0
    @test all(i -> !isassigned(cache.tasks, i), 1:cache.N)
    @test all(i -> !isassigned(cache.chans, i), 1:cache.N)

    # First use allocates just one slot, and registration still precedes the
    # payload even if the new task has already started on another thread.
    registered = Ref(false)
    result = Channel{Tuple{Any,Bool}}(1)
    task = Dagger.with_options(; scope=Dagger.scope(worker=1, thread=1)) do
        cache(() -> put!(result, (Dagger.get_options(:scope, nothing), registered[])),
              "lazy task slot", task -> (registered[] = true))
    end
    @test take!(result) == (nothing, true)
    @test task === cache.tasks[1]
    @test setup_calls[] == 1
    @test count(i -> isassigned(cache.tasks, i), 1:cache.N) == 1
    @test count(i -> isassigned(cache.chans, i), 1:cache.N) == 1
    @test timedwait(() -> cache.ready[1][], 10.0; pollint=0.001) === :ok
    done = Base.Event()
    @test (@inferred cache(() -> notify(done), "reuse task slot")) === task
    wait(done)
    @test setup_calls[] == 1
    @test timedwait(() -> cache.ready[1][], 10.0; pollint=0.001) === :ok
    finalize(cache)
    @test timedwait(() -> istaskdone(task), 10.0; pollint=0.001) === :ok
    @test !istaskfailed(task)

    # Saturation still uses the original overflow path; capacity is unchanged.
    cache = Dagger.ReusableTaskCache(2)
    setup_calls[] = 0
    Dagger.reusable_task_cache_init!(setup, cache)
    entered = Channel{Task}(3)
    release = Base.Event()
    f() = (put!(entered, current_task()); wait(release))
    tasks = [cache(f, "saturated task slots") for _ in 1:3]
    @test Set(take!(entered) for _ in 1:3) == Set(tasks)
    @test tasks[1] === cache.tasks[1]
    @test tasks[2] === cache.tasks[2]
    @test tasks[3] ∉ cache.tasks
    @test setup_calls[] == 3
    notify(release)
    wait(tasks[3])
    @test timedwait(() -> all(getindex, cache.ready), 10.0; pollint=0.001) === :ok
    finalize(cache)
    @test timedwait(() -> all(istaskdone, tasks), 10.0; pollint=0.001) === :ok
    @test !any(istaskfailed, tasks)

    # No payload ever used this cache: finalization must skip its empty cells.
    empty_cache = Dagger.ReusableTaskCache(32)
    Dagger.reusable_task_cache_init!(setup, empty_cache)
    finalize(empty_cache)
    @test all(i -> !isassigned(empty_cache.chans, i), 1:empty_cache.N)
end

@testset "Migratable task slots recover after async payloads" begin
    cache = Dagger.ReusableTaskCache(1)
    Dagger.reusable_task_cache_init!(Dagger.set_task_migratable!, cache)
    entered = Channel{Task}(1)
    release = Base.Event()
    child_done = Base.Event()
    poisoned = cache(() -> begin
        @async begin
            put!(entered, current_task())
            wait(release)
            notify(child_done)
        end
    end, "async payload")
    child = take!(entered)
    @test timedwait(() -> cache.ready[1][], 10.0; pollint=0.001) === :ok
    @test poisoned.sticky
    @test !isopen(cache.chans[1])
    @test !istaskdone(child)
    tasks = Channel{Tuple{Task,Bool}}(1)
    fresh = cache(() -> put!(tasks, (current_task(), current_task().sticky)), "fresh async slot")
    @test take!(tasks) === (fresh, false)
    @test fresh !== poisoned
    @test timedwait(() -> cache.ready[1][], 10.0; pollint=0.001) === :ok
    # A clean payload still reuses the replacement slot.
    @test cache(() -> put!(tasks, (current_task(), current_task().sticky)), "reused fresh slot") === fresh
    @test take!(tasks) === (fresh, false)
    notify(release)
    wait(child_done)
    @test timedwait(() -> cache.ready[1][], 10.0; pollint=0.001) === :ok
    finalize(cache)
    wait(fresh)
    @test !istaskfailed(poisoned)

    # Intentionally pinned slots keep their identity across async payloads.
    pinned = Dagger.ReusableTaskCache(1)
    Dagger.reusable_task_cache_init!(t -> nothing, pinned)
    done = Base.Event()
    first = pinned(() -> wait(@async nothing), "pinned async slot")
    @test timedwait(() -> pinned.ready[1][], 10.0; pollint=0.001) === :ok
    @test pinned(() -> notify(done), "pinned reused slot") === first
    wait(done)
    @test timedwait(() -> pinned.ready[1][], 10.0; pollint=0.001) === :ok
    finalize(pinned)
    wait(first)
end
