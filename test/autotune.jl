using Random
import Statistics

# Keep definitions outside testset closures: replay deliberately invokes these
# same entry methods from different callers, as a user's main script would.
function autotune_pair(seen)
    x = Dagger.autotune_decide((1, 2))
    y = Dagger.autotune_decide((10, 20))
    push!(seen, (x, y))
    # Only the jointly selected configuration is acceptable. Independent
    # per-site winners must not synthesize an unmeasured combination.
    (x, y) == (2, 10) || throw(Dagger.AutotuneFailure())
end
function autotune_loop(seen)
    for _ in 1:5
        push!(seen, Dagger.autotune_decide((:a, :b)))
    end
end
function autotune_slow_choice(seen)
    choice = Dagger.autotune_decide((:slow, :fast))
    push!(seen, choice)
    choice === :slow && sleep(0.02)
end
function autotune_allocation(seen)
    A = zeros(AutoBlocks(), 24, 24)
    push!(seen, A.partitioning.blocksize)
    wait(A)
    @test collect(A) == zeros(24, 24)
end
function autotune_explicit(seen)
    A = ones(Blocks(6, 6), 12, 12; assignment=:cyclicrow)
    push!(seen, A.partitioning.blocksize)
    wait(A)
end
function autotune_force_blocks()
    A = zeros(AutoBlocks(), 24, 24)
    wait(A)
    A.partitioning.blocksize == (4, 4) || throw(Dagger.AutotuneFailure())
    return A
end
function autotune_force_grid()
    pg = Dagger.build_procgrid(:arbitrary, (12, 12), (6, 6), Dagger.current_acceleration())
    pg isa Dagger.BlockedProcGrid || throw(Dagger.AutotuneFailure())
    return pg
end
function autotune_mark!(done)
    sleep(0.015)
    done[] = true
end
function autotune_async(done)
    Dagger.@spawn scope=Dagger.ExactScope(Dagger.ThreadProc(Dagger.myid(), 1)) autotune_mark!(done)
    return nothing
end
function autotune_fatal(done)
    Dagger.@spawn scope=Dagger.ExactScope(Dagger.ThreadProc(Dagger.myid(), 1)) autotune_mark!(done)
    error("fatal benchmark")
end
function autotune_branch(seen)
    branch = Dagger.autotune_decide((false, true))
    if branch
        push!(seen, Dagger.autotune_decide((1, 2)))
    else
        push!(seen, 0)
    end
end
function autotune_chain_leaf(seen)
    push!(seen, Dagger.autotune_decide((1, 2)))
end
function autotune_chain_a(seen)
    autotune_chain_leaf(seen)
end
function autotune_chain_b(seen)
    autotune_chain_leaf(seen)
end
# Replay precedence: the same leaf decision trained under two roots, one of
# which calls the other.
Base.@noinline function autotune_prec_leaf(want)
    x = Dagger.autotune_decide((1, 2))
    want === nothing || x == want || throw(Dagger.AutotuneFailure())
    return x
end
Base.@noinline autotune_prec_mid(want) = autotune_prec_leaf(want)
Base.@noinline autotune_prec_outer(want) = autotune_prec_mid(want)
# Replay key cache. Only the innermost prefix's key is comparable between
# calls from different test lines; the longer prefixes include those lines.
Base.@noinline autotune_keys() = first(first(Dagger._autotune_path_keys(:blocks, (8, 8), nothing, nothing)))
Base.@noinline autotune_bt() = (backtrace(); nothing)
# A processor that is listed but never runs anything: it changes the processor
# set without giving the scheduler anywhere new to place work.
struct AutotuneTestProc <: Dagger.Processor
    owner::Int
end
Dagger.get_parent(p::AutotuneTestProc) = Dagger.OSProc(p.owner)
Dagger.default_enabled(::AutotuneTestProc) = true
function autotune_min_allocs(f, n=100)
    for _ in 1:10; f(); end
    GC.gc()
    best = typemax(Int)
    for _ in 1:5
        before = Base.gc_num()
        for _ in 1:n; f(); end
        best = min(best, Base.gc_alloc_count(Base.GC_Diff(Base.gc_num(), before)))
    end
    return best / n
end
function autotune_reject_sample(counter)
    Dagger.autotune_decide((1,))
    counter[] += 1
    counter[] == 2 && throw(Dagger.AutotuneFailure())
end
# Test functions exist only on this process, so tasks calling them are pinned.
autotune_local_scope() = Dagger.ExactScope(Dagger.ThreadProc(Dagger.myid(), 1))
autotune_reject_bad(x) = x === :bad ? throw(Dagger.AutotuneFailure()) : x
function autotune_task_failure(seen)
    x = Dagger.autotune_decide((:bad, :good))
    push!(seen, x)
    return fetch(Dagger.@spawn scope=autotune_local_scope() autotune_reject_bad(x))
end
function autotune_nested_task_failure(seen)
    x = Dagger.autotune_decide((:bad, :good))
    push!(seen, x)
    @sync Threads.@spawn fetch(Dagger.@spawn scope=autotune_local_scope() autotune_reject_bad(x))
end
function autotune_mixed_task_failure()
    @sync begin
        Threads.@spawn fetch(Dagger.@spawn throw(Dagger.AutotuneFailure()))
        Threads.@spawn error("ordinary failure")
    end
end
function autotune_handled_task_failure(seen)
    x = Dagger.autotune_decide((:a, :b))
    push!(seen, x)
    t = Dagger.@spawn error("handled failure")
    try
        fetch(t)
    catch
    end
    # A failed task that the benchmark discards is not a benchmark failure either.
    Dagger.@spawn error("discarded failure")
    return x
end
# Stands in for MPI: only `uniform_execution` matters to the guard that makes
# decisions off the main task return defaults under SPMD.
struct AutotuneFakeUniformAccel <: Dagger.Acceleration end
Dagger.uniform_execution(::AutotuneFakeUniformAccel) = true
function autotune_uniform_guard()
    Dagger.ACCELERATION[] = AutotuneFakeUniformAccel()
    for _ in 1:3
        Dagger.autotune_decide((1, 2))
        Dagger.auto_blocks((24, 24))
        Dagger.default_auto_blocks((24, 24))
    end
    # `@allocated` also counts other threads' allocations (the scheduler,
    # earlier tests' tasks); the minimum over repetitions excludes them.
    return (Dagger.autotune_decide((1, 2)),
            minimum(_ -> @allocated(Dagger.autotune_decide((1, 2))), 1:20),
            Dagger.auto_blocks((24, 24)) == Dagger.default_auto_blocks((24, 24)),
            minimum(_ -> @allocated(Dagger.auto_blocks((24, 24))), 1:20),
            minimum(_ -> @allocated(Dagger.default_auto_blocks((24, 24))), 1:20))
end
# `state.mode` selects when the non-default `:b` is fast: always (`:fast_b`),
# never (`:equal`), or only during its training trial (`:curse`), which
# simulates a lucky training measurement that confirmation does not repeat.
function autotune_adoption(state)
    x = Dagger.autotune_decide((:a, :b))
    state.calls[] += 1
    mode = state.mode[]
    fast = x === :b && (mode === :fast_b || (mode === :curse && state.calls[] <= 2))
    sleep(fast ? 0.005 : 0.03)
    return x
end
# The non-default choice runs past the deadline, inside a Dagger task that
# the benchmark either fetches (and then fails) or leaves to evaluation.
function autotune_deadline(fetch_result)
    x = Dagger.autotune_decide((0.02, 1.0))
    t = Dagger.@spawn sleep(x)
    fetch_result && fetch(t)
    return nothing
end
# The second choice's task runs past the deadline, on this process so that
# its events are visible here. `log` records the order of events.
function autotune_leftover_body(log, x)
    sleep(x)
    push!(log, (:body_done, x))
end
function autotune_leftover(log)
    x = Dagger.autotune_decide((0.02, 1.0, 0.03))
    push!(log, (:start, x))
    Dagger.@spawn scope=Dagger.ExactScope(Dagger.ThreadProc(Dagger.myid(), 1)) autotune_leftover_body(log, x)
    return nothing
end
# A trial task that blocks until the test opens `gate`.
autotune_wait_gate(gate) = (wait(gate); 1)
autotune_spawn_gated(gate) =
    Dagger.@spawn scope=Dagger.scope(worker=1, thread=1) autotune_wait_gate(gate)
# Each choice's first evaluation is slow, as if it were compiling.
function autotune_compile_like(seen)
    x = Dagger.autotune_decide((:a, :b))
    first_time = !(x in seen)
    push!(seen, x)
    sleep(first_time ? 0.3 : 0.02)
    return nothing
end
# One callsite, two semantic contexts: only `key` tells them apart. Only the
# configuration choosing differently for the two keys is accepted.
function autotune_keyed(seen)
    values = Int[]
    for k in (:first, :second)
        push!(values, Dagger.autotune_decide((1, 2); key=k))
    end
    push!(seen, Tuple(values))
    values == [2, 1] || throw(Dagger.AutotuneFailure())
    return values
end
function autotune_unkeyed(seen)
    for _ in 1:2
        push!(seen, Dagger.autotune_decide((1, 2)))
    end
end
function autotune_budget(_)
    Dagger.autotune_decide(Tuple(1:8))
    sleep(0.05)
end
# Every non-default choice is a clear winner, and there are too many to try
# them all within the budgets used below.
function autotune_budget_winner(_)
    x = Dagger.autotune_decide(1:200)
    sleep(x == 1 ? 0.1 : 0.02)
end
# Decisions made in a Julia child task cannot be traced back to the trained
# entry function, so they keep their defaults and are not learned.
function autotune_child(seen)
    A = fetch(Threads.@spawn zeros(AutoBlocks(), 24, 24))
    wait(A)
    push!(seen, (A.partitioning.blocksize,
                 fetch(Threads.@spawn Dagger.autotune_decide((:a, :b)))))
end
function autotune_layout(seen, bs, dims)
    A = ones(Blocks(bs...), dims...)
    wait(A)
    push!(seen, A)
end
autotune_owner(c) = (c isa Dagger.Chunk ? c : fetch(c; raw=true)).processor
# Owners of the tiles of `A`, checked against the layout's definition: the
# owner depends only on the tile coordinate along `axis`, and along it is
# either cyclic with period `np` or contiguous, balanced blocks.
function autotune_check_layout(A, assignment, np)
    owners = map(autotune_owner, A.chunks)
    N = ndims(owners)
    axis = assignment in (:cyclicrow, :blockrow) ? 1 : N
    line = [owners[CartesianIndex(ntuple(i -> i == axis ? k : 1, N))] for k in 1:size(owners, axis)]
    for I in CartesianIndices(owners)
        owners[I] == line[I[axis]] || return false
    end
    T = length(line)
    if assignment in (:cyclicrow, :cycliccol)
        length(unique(line[1:min(np, T)])) == min(np, T) || return false
        all(i -> line[i] == line[i + np], 1:T-np) || return false
    else
        runs = [1]
        for i in 2:T
            line[i] == line[i-1] ? (runs[end] += 1) : push!(runs, 1)
        end
        length(runs) == length(unique(line)) == min(np, T) || return false
        maximum(runs) - minimum(runs) <= 1 || return false
    end
    return true
end
# Only the non-default choice compiles during training (1 s > 10 * 0.02 s).
function autotune_new_compile(seen)
    x = Dagger.autotune_decide((:a, :b))
    first_time = !(x in seen)
    push!(seen, x)
    sleep(x === :b && first_time ? 1.0 : 0.02)
    return nothing
end
# Defined from source files that do not exist: an absolute path, and the names
# Julia gives to code entered at the REPL and with `-e`. Stack frames report
# the relative names as `./REPL[1]` and `./none`, like Base's own files.
for (name, file) in ((:autotune_sourceless, joinpath(@__DIR__, "autotune_sourceless_nonexistent.jl")),
                     (:autotune_sourceless_repl, "REPL[1]"),
                     (:autotune_sourceless_none, "none"))
    include_string(@__MODULE__, """
        function $name()
            x = Dagger.autotune_decide((:bad, :good))
            x === :good || throw(Dagger.AutotuneFailure())
            return x
        end
        """, file)
end

@testset "Application autotuning" begin
    # Restore is lazy; perform it now so it cannot add entries mid-test.
    Dagger._autotune_ensure_restored!()
    old_choices = copy(Dagger.AUTOTUNE_CHOICES)
    old_config = Dagger.AUTOTUNE_CONFIG[]
    old_enabled = Dagger.AUTOTUNE_ENABLED[]
    old_dirty = Dagger.AUTOTUNE_DIRTY[]
    empty!(Dagger.AUTOTUNE_CHOICES)
    try
        Dagger.autotune!(false)
        @test Dagger.autotune_decide((4, 5)) == 4
        @test (@inferred Dagger.autotune_decide((4, 5))) == 4
        @test (@inferred Dagger.autotune_decide([4, 5])) == 4
        @test_throws ArgumentError Dagger.autotune_decide(Int[])
        for kwargs in ((; strategy=:other), (; trials=0), (; samples=0),
                       (; warmup=-1), (; seconds=0), (; block_scales=[NaN]),
                       (; block_sizes=[(0, 2)]), (; assignments=[:cyclicrow]))
            @test_throws ArgumentError Dagger.autotune(identity, 1; kwargs...)
        end
        for kwargs in ((; margin=-0.1), (; margin=1), (; confirm_samples=-1),
                       (; max_tiles_per_proc=0), (; min_tile_elements=-1),
                       (; deadline_factor=0), (; deadline_factor=NaN),
                       (; compile_allowance=-1), (; mpi_wait_factor=-1),
                       (; mpi_wait_factor=Inf), (; mpi_wait_factor=NaN))
            @test_throws ArgumentError Dagger.autotune(identity, 1; kwargs...)
        end
        @test_throws ArgumentError Dagger.autotune(() -> Dagger.autotune(identity, 1);
            trials=1, warmup=0, samples=1)
        @test Dagger.AUTOTUNE_SESSIONS[] == 0

        @testset "Joint grid, hooks, rejection and replay" begin
            seen = Tuple{Int,Int}[]
            setups, teardowns = Ref(0), Ref(0)
            result = Dagger.autotune(autotune_pair, seen; strategy=:grid,
                trials=10, samples=2, warmup=1,
                setup=s -> (setups[] += 1), teardown=s -> (teardowns[] += 1))
            @test result.sites == 2
            @test length(result.costs) == 4
            @test count(isfinite, result.costs) == 1
            @test isfinite(result.best_cost)
            @test Set(seen) == Set(((1,10), (2,10), (1,20), (2,20)))
            @test setups[] == teardowns[] == length(seen)
            @test !Dagger.AUTOTUNE_ENABLED[]
            Dagger.autotune!(true)
            empty!(seen)
            autotune_pair(seen)
            @test seen == [(2, 10)]
            Dagger.autotune!(false)
            @test_throws Dagger.AutotuneFailure autotune_pair(seen)
        end

        @testset "Loop deduplication and random search" begin
            seen = Symbol[]
            result = Dagger.autotune(autotune_loop, seen; strategy=:grid,
                trials=10, samples=1, warmup=0, confirm_samples=0)
            @test result.sites == 1
            @test length(result.costs) == 2
            @test seen == [:a,:a,:a,:a,:a,:b,:b,:b,:b,:b]
            a, b = Symbol[], Symbol[]
            Dagger.autotune(autotune_loop, a; strategy=:random,
                trials=6, samples=1, warmup=0, confirm_samples=0, rng=MersenneTwister(42))
            Dagger.autotune(autotune_loop, b; strategy=:random,
                trials=6, samples=1, warmup=0, confirm_samples=0, rng=MersenneTwister(42))
            @test a == b
            @test :a in a && :b in a
            # The default RNG is a private copy: seeding reproduces training,
            # and training leaves the application's random stream untouched.
            a, b = Symbol[], Symbol[]
            Random.seed!(7)
            Dagger.autotune(autotune_loop, a; strategy=:random,
                trials=6, samples=1, warmup=0, confirm_samples=0)
            after = rand()
            Random.seed!(7)
            @test rand() == after
            Random.seed!(7)
            Dagger.autotune(autotune_loop, b; strategy=:random,
                trials=6, samples=1, warmup=0, confirm_samples=0)
            @test a == b
        end

        @testset "Runtime guides search" begin
            seen = Symbol[]
            result = Dagger.autotune(autotune_slow_choice, seen;
                strategy=:grid, trials=2, samples=3, warmup=1)
            @test result.best_cost < result.costs[1]
            Dagger.autotune!(true)
            autotune_slow_choice(seen)
            @test last(seen) === :fast
            Dagger.autotune!(false)
        end

        @testset "Changing paths and algorithm chains" begin
            seen = Int[]
            result = Dagger.autotune(autotune_branch, seen;
                strategy=:grid, trials=10, samples=1, warmup=0)
            @test result.sites == 2
            @test Set(seen) == Set((0, 1, 2))
            a = Dagger.autotune(autotune_chain_a, seen; trials=1, samples=1, warmup=0)
            b = Dagger.autotune(autotune_chain_b, seen; trials=1, samples=1, warmup=0)
            @test isempty(intersect(keys(a.best_choices), keys(b.best_choices)))
        end

        @testset "Replay prefers the most specific trained path" begin
            # `autotune_prec_mid` trained alone learns 2; the longer chain
            # through `autotune_prec_outer` learns 1 for the same leaf call.
            a = Dagger.autotune(autotune_prec_mid, 2; strategy=:grid,
                trials=2, samples=1, warmup=0)
            b = Dagger.autotune(autotune_prec_outer, 1; strategy=:grid,
                trials=2, samples=1, warmup=0)
            @test isfinite(a.best_cost) && isfinite(b.best_cost)
            Dagger.autotune!(true)
            @test autotune_prec_outer(nothing) == 1
            @test autotune_prec_mid(nothing) == 2
            Dagger.autotune!(false)
        end

        @testset "Replay key cache" begin
            a = autotune_keys()
            @test autotune_keys() == a
            # The cached environment prefix equals a fresh computation.
            empty!(Dagger.AUTOTUNE_ENVIRONMENTS)
            empty!(Dagger.AUTOTUNE_TRACES)
            @test autotune_keys() == a
            # The compute scope is task-local and part of the key.
            scope = Dagger.ExactScope(Dagger.ThreadProc(Dagger.myid(), 1))
            b = Dagger.with_options(() -> autotune_keys(); scope)
            @test b != a
            @test Dagger.with_options(() -> autotune_keys(); scope) == b
            # So is the processor set: a registered processor changes it.
            Dagger.add_processor_callback!(() -> AutotuneTestProc(Dagger.myid()), "__autotune_test__")
            try
                c = autotune_keys()
                @test c != a
                @test c != b
            finally
                Dagger.delete_processor_callback!("__autotune_test__")
            end
            @test autotune_keys() == a
            # A cached lookup costs little beyond sampling the stack: no
            # processor list, strings or global lock contention per call.
            @test autotune_min_allocs(autotune_keys) - autotune_min_allocs(autotune_bt) <= 20
        end

        @testset "Allocation hooks and explicit choices" begin
            seen = Tuple{Int,Int}[]
            result = Dagger.autotune(autotune_allocation, seen; strategy=:grid,
                trials=30, samples=1, warmup=0, block_sizes=[(4,4), (12,12)],
                assignments=[:arbitrary, :cyclicrow])
            @test result.sites == 2
            @test (4,4) in seen && (12,12) in seen
            @test length(result.costs) == 6
            Dagger.autotune!(true)
            # Built-in learned values replay even when candidate kwargs were
            # supplied to this session instead of configured globally.
            autotune_allocation(seen)
            @test last(seen) in seen[1:end-1]
            @test Dagger.auto_blocks((31, 31)) == Dagger.default_auto_blocks((31, 31))
            Dagger.autotune!(false)
            result = Dagger.autotune(autotune_explicit, seen;
                trials=2, samples=1, warmup=0)
            @test result.sites == 0
            @test all(==((6,6)), seen[end-length(result.costs)+1:end])
            @test Dagger.auto_blocks((24,24)) == Dagger.default_auto_blocks((24,24))
            result = Dagger.autotune(autotune_force_blocks; strategy=:grid,
                trials=4, samples=1, warmup=0, block_sizes=[(4,4)], assignments=[:arbitrary])
            @test isfinite(result.best_cost)
            Dagger.autotune!(true)
            @test autotune_force_blocks().partitioning.blocksize == (4,4)
            Dagger.autotune!(false)
            result = Dagger.autotune(autotune_force_grid; strategy=:grid,
                trials=2, samples=1, warmup=0, assignments=[:arbitrary, :blockrow])
            @test isfinite(result.best_cost)
            Dagger.autotune!(true)
            @test autotune_force_grid() isa Dagger.BlockedProcGrid
            Dagger.autotune!(false)
        end

        @testset "Async work and fatal failures" begin
            done, cleaned = Ref(false), Ref(false)
            result = Dagger.autotune(autotune_async, done; trials=1, samples=1, warmup=0,
                setup=d -> (d[] = false), teardown=d -> (cleaned[] = d[]))
            @test done[] && cleaned[]
            @test result.best_cost >= 0.01
            done[] = false
            cleaned[] = false
            @test_throws ErrorException Dagger.autotune(autotune_fatal, done;
                trials=1, samples=1, warmup=0, teardown=d -> (cleaned[] = d[]))
            @test done[] && cleaned[]
            @test Dagger.AUTOTUNE_SESSIONS[] == 0
            @test Dagger.AUTOTUNE_SESSION[] === nothing
            before = copy(Dagger.AUTOTUNE_CHOICES)
            result = Dagger.autotune(() -> throw(Dagger.AutotuneFailure());
                trials=2, samples=1, warmup=0)
            @test all(isinf, result.costs)
            @test isempty(result.best_choices)
            @test Dagger.AUTOTUNE_CHOICES == before
            result = Dagger.autotune(autotune_reject_sample, Ref(0);
                trials=1, samples=3, warmup=0)
            @test isinf(result.best_cost)
            @test Dagger.AUTOTUNE_CHOICES == before

            done[] = false
            Dagger.autotune(d -> (@test d[]), done; trials=1, samples=1, warmup=0,
                setup=autotune_async, teardown=d -> (d[] = false; autotune_async(d)))
            @test done[] # Teardown's async task was also awaited.
            cleaned[] = false
            @test_throws ErrorException Dagger.autotune(identity, done;
                trials=1, samples=1, warmup=0, setup=d -> error("setup failed"),
                teardown=d -> (cleaned[] = true))
            @test cleaned[]
        end

        @testset "Rejections raised inside Dagger tasks" begin
            @test Dagger._autotune_is_failure(Dagger.AutotuneFailure())
            @test !Dagger._autotune_is_failure(ErrorException("x"))
            t = Threads.@spawn throw(CapturedException(Dagger.AutotuneFailure(), backtrace()))
            try wait(t) catch end
            @test Dagger._autotune_is_failure(CompositeException([TaskFailedException(t)]))
            @test !Dagger._autotune_is_failure(CompositeException([]))
            for f in (autotune_task_failure, autotune_nested_task_failure)
                seen = Symbol[]
                result = Dagger.autotune(f, seen; strategy=:grid,
                    trials=2, samples=1, warmup=0)
                @test isinf(result.costs[1])
                @test isfinite(result.costs[2])
                @test Set(seen) == Set((:bad, :good))
                @test only(values(result.best_choices)) == 2
            end
            # A rejection together with an ordinary error still propagates.
            @test_throws CompositeException Dagger.autotune(autotune_mixed_task_failure;
                trials=1, samples=1, warmup=0)
            @test Dagger.AUTOTUNE_SESSIONS[] == 0
        end

        @testset "Task failures handled by the benchmark" begin
            seen = Symbol[]
            result = Dagger.autotune(autotune_handled_task_failure, seen;
                strategy=:grid, trials=2, samples=1, warmup=0)
            @test all(isfinite, result.costs)
            @test Set(seen) == Set((:a, :b))
            @test Dagger.AUTOTUNE_SESSIONS[] == 0
        end

        @testset "SPMD replay guard" begin
            # Under SPMD, a decision off the main task (here, a fresh task,
            # whose acceleration is task-local) is not a rank-uniform point:
            # it returns the default and costs nothing beyond the default
            # heuristic (no stack trace, no candidate list).
            Dagger.autotune!(true)
            try
                choice, decide_bytes, same, blocks_bytes, default_bytes =
                    fetch(Threads.@spawn autotune_uniform_guard())
                @test choice == 1
                @test decide_bytes == 0
                @test same
                @test blocks_bytes <= default_bytes
            finally
                Dagger.autotune!(false)
            end
        end

        @testset "Block candidate cache" begin
            config = Dagger._autotune_config(Dagger.AUTOTUNE_CONFIG[])
            list = Dagger._autotune_block_choices((4096, 4096), config, 4)
            @test (@inferred Dagger._autotune_block_choices((4096, 4096), config, 4)) === list
            @test first(list) == Dagger.default_auto_blocks((4096, 4096)).blocksize ||
                Dagger.num_processors() != 4
            # Processor-count and configuration changes build a new list.
            @test Dagger._autotune_block_choices((4096, 4096), config, 2) !== list
            @test first(Dagger._autotune_block_choices((4096, 4096), config, 2)) == (4096, 2048)
            other = Dagger._autotune_config(config; block_sizes=[(64, 64)])
            @test Dagger._autotune_block_choices((4096, 4096), other, 4) == [(4096, 1024), (64, 64)]
            @test other.block_sizes isa Vector{Vector{Int}}
        end

        @testset "Adoption margin and confirmation" begin
            @test Dagger._autotune_beats(0.94, 1.0, 0.05)
            @test !Dagger._autotune_beats(0.96, 1.0, 0.05)
            @test Dagger._autotune_beats(5.0, Inf, 0.05)
            @test !Dagger._autotune_beats(Inf, Inf, 0.05)
            @test !Dagger._autotune_beats(Inf, 1.0, 0.05)
            state = (mode=Ref(:fast_b), calls=Ref(0))
            train(; kwargs...) = (state.calls[] = 0;
                Dagger.autotune(autotune_adoption, state; strategy=:grid,
                    trials=2, samples=1, warmup=0, kwargs...))
            replay() = (Dagger.autotune!(true);
                try autotune_adoption(state) finally Dagger.autotune!(false) end)

            # A clearly faster choice is adopted after confirmation, which a
            # clean difference resolves in the minimum number of pairs that
            # can reach the confidence level.
            result = train()
            @test result.adopted
            @test result.confirm_best_cost < 0.95 * result.confirm_default_cost
            @test result.confirm_samples == 6
            @test state.calls[] == 2 + 2 * result.confirm_samples
            @test replay() === :b

            # Training favors :b, but confirmation does not: keep the defaults
            # and drop the previously adopted :b rather than replaying it.
            state.mode[] = :curse
            result = train()
            @test result.costs[2] < 0.95 * result.costs[1]
            @test !result.adopted
            @test !(result.confirm_best_cost < 0.95 * result.confirm_default_cost)
            @test 5 <= result.confirm_samples < 30
            @test replay() === :a
            # Confirmation can be disabled: the training margin alone decides.
            result = train(; confirm_samples=0)
            @test result.adopted
            @test isnan(result.confirm_default_cost) && isnan(result.confirm_best_cost)
            @test result.confirm_samples == 0
            @test state.calls[] == 2
            @test replay() === :b

            # Equal costs never clear the margin twice; the defaults remain.
            state.mode[] = :equal
            for _ in 1:3
                result = train(; strategy=:random, trials=4)
                @test !result.adopted
                @test replay() === :a
            end
            # A margin larger than the real gain also keeps the defaults.
            state.mode[] = :fast_b
            result = train(; margin=0.95)
            @test !result.adopted
            @test replay() === :a
        end

        @testset "Adaptive confirmation" begin
            config = Dagger._autotune_config(Dagger.AUTOTUNE_CONFIG[]; margin=0.05,
                confirm_samples=5, confirm_max_samples=30, confirm_confidence=0.95, seconds=Inf)
            # Feeds scripted (default, winner) costs; each pair takes 1 s of
            # session clock.
            function confirm(pairs, config=config)
                clock = Ref(0.0)
                i = Ref(0)
                next_pair() = (clock[] += 1; pairs[i[] += 1])
                return Dagger._autotune_confirm_round(next_pair, () -> clock[], config)
            end
            repeated(ratios, n) = [(1.0, ratios[mod1(i, length(ratios))]) for i in 1:n]

            # The bounds hold the whole round's error at the boundary (a pair
            # wins with probability 1/2) to 1 - confidence; 6 straight wins
            # are the fewest that can.
            bounds = Dagger._autotune_confirm_bounds(5, 30, 0.95)
            @test Dagger._autotune_confirm_error(bounds, 5, 30) <= 0.05
            @test bounds[5] == 6 && bounds[6] == 6
            @test issorted(bounds[5:30])

            # A clean, clear win resolves quickly and is adopted.
            adopted, d, w, n = confirm(repeated([0.5], 100))
            @test adopted && n == 6 && d == 1.0 && w == 0.5
            # Clean equal costs resolve as quickly, and are not adopted.
            adopted, _, _, n = confirm(repeated([1.0], 100))
            @test !adopted && n == 6
            # Equal costs with noise that alternates sides are not adopted;
            # the round ends once adoption is out of reach, before the cap.
            adopted, _, _, n = confirm([(1.0 + 0.1x, 1.0 - 0.1x) for x in repeat([1, -1], 50)])
            @test !adopted && n < 30
            # Random noise, 10% and 20% per evaluation: rarely adopted.
            for sigma in (0.1, 0.2)
                rng = Xoshiro(7)
                noisy() = [(exp(sigma * randn(rng)), exp(sigma * randn(rng))) for _ in 1:30]
                rate = count(_ -> first(confirm(noisy())), 1:1000) / 1000
                @test rate <= 0.03
            end
            # A noisy apparent 6% win: the first 5 pairs' medians clear the
            # margin (the old fixed round adopted this), but the pairs do not.
            pairs = repeated([0.80, 1.10, 0.85, 1.08, 0.90], 100)
            @test Dagger._autotune_beats(Statistics.median(last.(pairs[1:5])),
                Statistics.median(first.(pairs[1:5])), 0.05)
            adopted, _, w, n = confirm(pairs)
            @test !adopted && n < 30
            # A noisy but real 30% win (one pair in five lost) is adopted,
            # after more pairs than a clean one.
            adopted, _, _, n = confirm(repeated([0.6, 0.7, 1.1, 0.75, 0.65], 100))
            @test adopted && n == 15
            rng = Xoshiro(8)
            results = [confirm([(exp(0.2randn(rng)), 0.7exp(0.2randn(rng))) for _ in 1:30]) for _ in 1:200]
            @test count(first, results) / 200 >= 0.95
            @test sum(r -> r[4], results) / 200 > 6
            # The cap is respected, and a round unresolved at the cap is not
            # adopted: win every pair after which the round stays open, lose
            # the others.
            cap = 12
            capped = Dagger._autotune_config(config; confirm_max_samples=cap)
            b = Dagger._autotune_confirm_bounds(5, cap, 0.95)
            undecided, wins = Tuple{Float64,Float64}[], 0
            for i in 1:cap
                win = Dagger._autotune_confirm_step(b, 5, cap, i, wins + 1) === :continue
                wins += win
                push!(undecided, (1.0, win ? 0.5 : 1.0))
            end
            adopted, _, _, n = confirm(undecided, capped)
            @test !adopted && n == cap
            # So is the time budget: the first `confirm_samples` pairs are
            # reserved, later ones run only while another fits.
            budget = Dagger._autotune_config(config; seconds=8.0)
            adopted, _, _, n = confirm(pairs, budget)
            @test !adopted && n == 8
            budget = Dagger._autotune_config(config; seconds=5.5)
            adopted, _, _, n = confirm(repeated([0.5], 100), budget)
            @test !adopted && n == 5
            # A rejected winner ends the round.
            adopted, _, _, n = confirm([(1.0, Inf); repeated([0.5], 100)])
            @test !adopted && n == 1
            # Configuration checks.
            for kwargs in ((; confirm_max_samples=4), (; confirm_confidence=1.0),
                           (; confirm_confidence=0.4),
                           (; confirm_samples=2, confirm_max_samples=3),
                           (; confirm_max_samples=10_000))
                @test_throws ArgumentError Dagger._autotune_config(config; kwargs...)
            end
            @test Dagger._autotune_config(config; confirm_samples=0, confirm_max_samples=0).confirm_samples == 0
        end

        include("autotune_strategies.jl")
        include("autotune_layouts.jl")

        @testset "Block candidate bounds" begin
            config = Dagger._autotune_config(Dagger.AUTOTUNE_CONFIG[])
            @test config.max_tiles_per_proc == 64 && config.min_tile_elements == 16384
            ntiles(dims, bs) = prod(cld.(dims, bs))
            # Square tiles of 64..1024 would mean 9,604 to 2.4 million tiles.
            big = Dagger._autotune_block_choices((100_000, 100_000), config, 4)
            @test big == [(100_000, 25_000), (50_000, 12_500), (100_000, 50_000), (25_000, 100_000)]
            cube = Dagger._autotune_block_choices((2048, 2048, 2048), config, 4)
            @test first(cube) == (2048, 2048, 512)
            @test (512, 512, 512) in cube && !((256, 256, 256) in cube) && !((64, 64, 64) in cube)
            for (dims, list) in (((100_000, 100_000), big), ((2048, 2048, 2048), cube))
                @test all(bs -> cld(ntiles(dims, bs), 4) <= 64 && prod(bs) >= 16384, list)
            end
            # More processors admit more tiles.
            @test (256, 256, 256) in Dagger._autotune_block_choices((2048, 2048, 2048), config, 16)
            # The default heuristic is kept whatever the bounds.
            @test Dagger._autotune_block_choices((24, 24), config, 4) == [(24, 6)]
            tight = Dagger._autotune_config(config; max_tiles_per_proc=1, min_tile_elements=typemax(Int))
            @test Dagger._autotune_block_choices((4096, 4096), tight, 4) == [(4096, 1024)]
            loose = Dagger._autotune_config(config; max_tiles_per_proc=typemax(Int), min_tile_elements=0)
            @test (64, 64) in Dagger._autotune_block_choices((100_000, 100_000), loose, 4)
            # Explicitly requested sizes are not filtered.
            explicit = Dagger._autotune_config(config; block_sizes=[(4, 4)])
            @test Dagger._autotune_block_choices((24, 24), explicit, 4) == [(24, 6), (4, 4)]
        end

        @testset "Per-trial deadline" begin
            @test Dagger.AUTOTUNE_CONFIG[].deadline_factor == 10
            for fetch_result in (true, false)
                result = Dagger.autotune(autotune_deadline, fetch_result;
                    strategy=:grid, trials=2, samples=2, warmup=1, confirm_samples=0,
                    compile_allowance=0)
                @test isfinite(result.costs[1])
                @test isinf(result.costs[2])
                @test !result.adopted
            end
            # A cut-off trial's running task is waited for, untimed, before
            # teardown and the next trial, so it cannot slow them down.
            # The slow choice's last evaluation is the one cut off: a warmed
            # one is held to 10x the default's ~0.02 s.
            log = Tuple{Symbol,Float64}[]
            result = Dagger.autotune(autotune_leftover, log;
                strategy=Dagger.GridSearch(order=:lexicographic),
                trials=3, samples=1, warmup=1, confirm_samples=0, compile_allowance=0,
                teardown=l -> push!(l, (:teardown, NaN)))
            @test isinf(result.costs[2]) && isfinite(result.costs[3])
            slow = findlast(==((:start, 1.0)), log)
            @test log[slow+1] == (:body_done, 1.0)
            @test log[slow+2][1] === :teardown
            @test log[slow+3] == (:start, 0.03)
            @test Dagger.AUTOTUNE_SESSIONS[] == 0
            # A first evaluation is held to the default's first evaluation
            # (both compile), not to its warmed cost: 0.3 s > 10 * 0.02 s.
            for warmup in (0, 1)
                result = Dagger.autotune(autotune_compile_like, Set{Symbol}();
                    strategy=:grid, trials=2, samples=2, warmup, confirm_samples=0,
                    compile_allowance=0)
                @test all(isfinite, result.costs)
            end
            # When the default was already compiled, only `compile_allowance`
            # protects a new configuration's compilation.
            @test Dagger.AUTOTUNE_CONFIG[].compile_allowance == 10
            autotune_new_compile(Set{Symbol}()) # Warm the default (really compile it).
            for (allowance, accepted) in ((0, false), (3, true))
                result = Dagger.autotune(autotune_new_compile, Set{Symbol}();
                    strategy=:grid, trials=2, samples=2, warmup=1, confirm_samples=0,
                    compile_allowance=allowance)
                @test isfinite(result.costs[2]) == accepted
            end
            # Inf disables the deadline.
            result = Dagger.autotune(autotune_compile_like, Set{Symbol}();
                strategy=:grid, trials=2, samples=1, warmup=0, confirm_samples=0,
                deadline_factor=Inf)
            @test all(isfinite, result.costs)
        end

        @testset "Expiry cancels a trial's tasks in one targeted request" begin
            # Cancelling a cut-off trial task by task used to scan every task
            # once per task. Expiry is now one batch, and it leaves out tasks
            # that are finished or not submitted yet: the scheduler scans
            # every task when asked about one it does not know.
            is_interrupted(t) = try fetch(t); false catch err
                Dagger.Sch.unwrap_nested_exception(err) isa InterruptException
            end
            # (Finished before the gated tasks occupy worker 1's first thread)
            finished = Dagger.@spawn 1+1
            @test fetch(finished) == 2
            gate = Base.Event()
            others = [autotune_spawn_gated(gate) for _ in 1:2000]
            queue = Dagger.AutotuneTaskQueue(Dagger.DefaultTaskQueue())
            Dagger.with_options(; task_queue=queue) do
                for _ in 1:20
                    autotune_spawn_gated(gate)
                end
            end
            trial = copy(queue.tasks)
            # Recorded but not submitted yet, as by a concurrent `enqueue!`
            held = Dagger.LazyTaskQueue()
            Dagger.with_options(() -> autotune_spawn_gated(gate); task_queue=held)
            late = only(held.tasks).task
            @test !istaskstarted(late)
            push!(queue.tasks, finished, late)
            push!(Dagger.OPCOUNTER_CATEGORIES, :cancel_visits)
            try
                Dagger.OPCOUNTER_cancel_visits.value[] = 0
                Dagger._autotune_expire!(queue)
                visits = Dagger.OPCOUNTER_cancel_visits.value[]
                nprocs1 = length(Dagger.Sch.proc_states(Dagger.Sch.EAGER_STATE[].uid).dict)
                @test 0 < visits <= length(trial) * (4 + 4nprocs1)
                @test all(is_interrupted, trial)
                @test fetch(finished) == 2
                # Submitting it after the expiry cancels it at once
                Dagger.enqueue!(queue, held.tasks)
                @test is_interrupted(late)
            finally
                filter!(!=(:cancel_visits), Dagger.OPCOUNTER_CATEGORIES)
                notify(gate)
            end
            @test all(t -> fetch(t) == 1, others)
        end

        @testset "Semantic keys" begin
            seen = Tuple{Int,Int}[]
            result = Dagger.autotune(autotune_keyed, seen; strategy=:grid,
                trials=4, samples=1, warmup=0)
            @test result.sites == 2
            @test Set(seen) == Set(((1,1), (2,1), (1,2), (2,2)))
            @test result.adopted
            Dagger.autotune!(true)
            try
                @test autotune_keyed(seen) == [2, 1]
            finally
                Dagger.autotune!(false)
            end
            unkeyed = Int[]
            result = Dagger.autotune(autotune_unkeyed, unkeyed; strategy=:grid,
                trials=4, samples=1, warmup=0, confirm_samples=0)
            @test result.sites == 1
            @test length(result.costs) == 2
        end

        @testset "Time budget" begin
            # Compile first, so the budget measures trials.
            Dagger.autotune(autotune_budget, nothing; trials=1, samples=1, warmup=0)
            elapsed = @elapsed result = Dagger.autotune(autotune_budget, nothing;
                strategy=:random, trials=100, samples=1, warmup=0,
                seconds=0.5, confirm_samples=0)
            # Checked between trials: 0.5 s fits about ten 0.05 s trials.
            @test 2 <= length(result.costs) <= 20
            @test elapsed < 5

            # Exploration leaves time for confirmation within the budget.
            config = Dagger._autotune_config(Dagger.AUTOTUNE_CONFIG[]; confirm_samples=10)
            @test Dagger._autotune_confirm_reserve(config, 0.1, 0.02, 0.005) ≈ 10 * (0.1 + 0.02 + 0.01)
            @test Dagger._autotune_confirm_reserve(config, 0.1, 0.02, Inf) ≈ 10 * 0.12
            @test Dagger._autotune_confirm_reserve(config, Inf, 0.02, 0.0) == 0
            # Before a winner emerges, it is priced at the most it may cost.
            @test Dagger._autotune_confirm_reserve(config, 0.1, 0.1, 0.0) ≈ 10 * (0.1 + 0.095)
            nocheck = Dagger._autotune_config(config; confirm_samples=0)
            @test Dagger._autotune_confirm_reserve(nocheck, 0.1, 0.02, 0.0) == 0
            Dagger.autotune(autotune_budget_winner, nothing; trials=1, samples=1, warmup=0)
            # Confirmation costs about 10 * (0.1 + 0.02) s. Without the
            # reserve, it would start only once 2.5 s of exploration had passed.
            elapsed = @elapsed result = Dagger.autotune(autotune_budget_winner, nothing;
                strategy=:grid, trials=1000, samples=1, warmup=0,
                seconds=2.5, confirm_samples=10)
            @test result.adopted && !isnan(result.confirm_best_cost)
            @test length(result.costs) >= 2
            @test 2.0 < elapsed < 3.1
            # A confirmation round longer than the whole budget leaves no
            # time to explore beyond the default.
            result = Dagger.autotune(autotune_budget_winner, nothing;
                strategy=:grid, trials=1000, samples=1, warmup=0,
                seconds=1.0, confirm_samples=20)
            @test length(result.costs) == 1
            @test !result.adopted
        end

        @testset "Child tasks fall back to defaults" begin
            seen = Tuple{Tuple{Int,Int},Symbol}[]
            before = copy(Dagger.AUTOTUNE_CHOICES)
            result = Dagger.autotune(autotune_child, seen; strategy=:grid,
                trials=6, samples=1, warmup=0, block_sizes=[(4, 4), (12, 12)])
            @test result.sites == 0
            @test isempty(result.best_choices)
            @test !result.adopted
            @test length(result.costs) == 1
            @test all(==((Dagger.default_auto_blocks((24, 24)).blocksize, :a)), seen)
            @test Dagger.AUTOTUNE_CHOICES == before
        end

        @testset "Tuned layouts in 1, 2 and 3 dimensions" begin
            accel = Dagger.current_acceleration()
            np = length(Dagger.compatible_processors(accel))
            # Canonical order: grouped by worker, the same wherever computed.
            ps = Dagger._autotune_layout_processors(accel)
            @test length(ps) == np
            @test issorted([Dagger.processor_order_key(accel, p) for p in ps])
            @test issorted([Dagger.root_worker_id(p) for p in ps])
            T = 2np + 1
            for tiles in ((T,), (T, T), (T, 2, T))
                bs = ntuple(_ -> 2, length(tiles))
                dims = 2 .* tiles
                for assignment in (:cyclicrow, :cycliccol, :blockrow, :blockcol)
                    seen = Any[]
                    result = Dagger.autotune(autotune_layout, seen, bs, dims;
                        strategy=:grid, trials=2, samples=1, warmup=0, confirm_samples=0,
                        assignments=[:arbitrary, assignment])
                    @test result.sites == 1
                    @test length(seen) == 2
                    arbitrary, tuned = seen
                    @test collect(arbitrary) == ones(dims...)
                    @test collect(tuned) == ones(dims...)
                    @test autotune_check_layout(tuned, assignment, np)
                end
            end
        end

        @testset "Persistence validation" begin
            saved = Dagger._autotune_saved_data()
            @test !isempty(saved["entries"])
            before = copy(Dagger.AUTOTUNE_CHOICES)
            empty!(Dagger.AUTOTUNE_CHOICES)
            # Valid data restores silently.
            Dagger.AUTOTUNE_INVALID_WARNED[] = false
            @test_logs min_level=Base.CoreLogging.Warn Dagger._autotune_restore!(saved)
            @test Set(keys(Dagger.AUTOTUNE_CHOICES)) == Set(keys(saved["entries"]))
            Dagger.autotune!(true)
            autotune_pair(Tuple{Int,Int}[])
            Dagger.autotune!(false)
            n = length(saved["entries"])
            file = first(keys(first(values(saved["entries"]))["files"]))
            # Invalid entries replay defaults: one warning per process names
            # their files and the reason.
            function restore_warns(invalid, reason)
                empty!(Dagger.AUTOTUNE_CHOICES)
                Dagger.AUTOTUNE_INVALID_WARNED[] = false
                logger = Test.TestLogger(; min_level=Base.CoreLogging.Warn)
                Base.CoreLogging.with_logger(() -> Dagger._autotune_restore!(invalid), logger)
                @test isempty(Dagger.AUTOTUNE_CHOICES)
                record = only(logger.logs)
                @test startswith(record.message, "Ignoring $n saved autotuning choice")
                @test occursin(reason, record.message)
                return record.kwargs[:files]
            end
            invalid = deepcopy(saved)
            invalid["code"] = "changed"
            files = restore_warns(invalid, "different code identity")
            @test file in files
            # Once per process.
            @test_logs min_level=Base.CoreLogging.Warn Dagger._autotune_restore!(invalid)
            invalid = deepcopy(saved)
            invalid["version"] = 1
            @test file in restore_warns(invalid, "another format")
            invalid = deepcopy(saved)
            for entry in values(invalid["entries"])
                entry["files"] = Dict(name => "changed source" for name in keys(entry["files"]))
            end
            @test "$file (changed)" in restore_warns(invalid, "changed or are missing")
            # A file that cannot be found by its portable name invalidates too.
            invalid = deepcopy(saved)
            for entry in values(invalid["entries"])
                entry["files"] = Dict("@file/autotune_missing_source.jl" => "h")
                delete!(entry, "paths")
            end
            @test restore_warns(invalid, "changed or are missing") ==
                ["@file/autotune_missing_source.jl (missing)"]
            Dagger.AUTOTUNE_INVALID_WARNED[] = false
            # Choices learned in this process win over restored ones: restore
            # is lazy and may run after training.
            site = first(keys(saved["entries"]))
            Dagger.AUTOTUNE_CHOICES[site] = Dagger.AutotuneChoice(99, nothing, 1.0, Dict("f" => "h"))
            Dagger._autotune_restore!(saved)
            @test Dagger.AUTOTUNE_CHOICES[site].index == 99
            @test length(Dagger.AUTOTUNE_CHOICES) == length(saved["entries"])
            empty!(Dagger.AUTOTUNE_CHOICES)
            merge!(Dagger.AUTOTUNE_CHOICES, before)
        end
        @testset "Portable source names" begin
            # Keys never contain absolute paths: files in named projects are
            # named relative to the project, others by base name.
            lock(Dagger.AUTOTUNE_LOCK) do
                src = joinpath(pkgdir(Dagger), "src", "autotune.jl")
                @test Dagger._autotune_portable_name(src) == "Dagger/src/autotune.jl"
                @test Dagger._autotune_local_file("Dagger/src/autotune.jl", nothing) == src
                @test Dagger._autotune_portable_name("REPL[1]") == "@file/REPL[1]"
                mktempdir() do dir
                    file = joinpath(dir, "loose.jl")
                    write(file, "")
                    @test Dagger._autotune_portable_name(file) == "@file/loose.jl"
                end
                mktempdir() do dir
                    write(joinpath(dir, "Project.toml"), "name = \"AutotuneApp\"\n")
                    sub = mkpath(joinpath(dir, "src", "inner"))
                    nested = joinpath(sub, "a.jl")
                    write(nested, "")
                    @test Dagger._autotune_portable_name(nested) == "AutotuneApp/src/inner/a.jl"
                end
            end
            prefixes = Dagger._autotune_resolve_trace(backtrace(), nothing).prefixes
            @test !isempty(prefixes)
            @test !any(p -> occursin(pkgdir(Dagger), p), prefixes)
        end
        @testset "Source-less entry points are learned but not saved" begin
            # Only Base's own relative files are skipped as Base frames.
            if isdir(joinpath(Sys.BINDIR, Base.DATAROOTDIR, "julia", "base"))
                @test Dagger._autotune_base_file("./boot.jl")
            end
            @test !Dagger._autotune_base_file("./REPL[1]")
            @test !Dagger._autotune_base_file("./none")
            @test !Dagger._autotune_base_file(@__FILE__)
            for f in (autotune_sourceless, autotune_sourceless_repl, autotune_sourceless_none)
                result = Dagger.autotune(f; strategy=:grid, trials=2, samples=1, warmup=0)
                @test result.sites == 1
                @test result.adopted
                sites = collect(keys(result.best_choices))
                @test !isempty(sites)
                @test all(site -> haskey(Dagger.AUTOTUNE_CHOICES[site].files, "__source_unavailable__"), sites)
                saved = Dagger._autotune_saved_data()["entries"]
                @test !any(site -> haskey(saved, site), sites)
                Dagger.autotune!(true)
                try
                    @test f() === :good
                finally
                    Dagger.autotune!(false)
                end
            end
        end
        @testset "Code identity" begin
            # The version, and a tree hash only for registered/added installs;
            # this checkout is developed by path, so it has none.
            id = Dagger._autotune_code_id()
            @test id == "Dagger@$(pkgversion(Dagger))"
            @test Dagger._autotune_saved_data()["code"] == id
            uuid = string(Base.PkgId(Dagger).uuid)
            mktempdir() do dir
                write(joinpath(dir, "Project.toml"), "[deps]\nDagger = \"$uuid\"\n")
                # Replace rather than rewrite: Base's TOML cache can miss an
                # in-place update of the same size and mtime.
                function manifest(entry)
                    tmp = joinpath(dir, "Manifest.tmp")
                    write(tmp, """
                        manifest_format = "2.0"
                        [[deps.Dagger]]
                        uuid = "$uuid"
                        version = "$(pkgversion(Dagger))"
                        $entry
                        """)
                    mv(tmp, joinpath(dir, "Manifest.toml"); force=true)
                end
                pushfirst!(LOAD_PATH, dir)
                try
                    manifest("git-tree-sha1 = \"0123456789abcdef0123456789abcdef01234567\"")
                    @test Dagger._autotune_tree_hash() == "0123456789abcdef0123456789abcdef01234567"
                    @test Dagger._autotune_compute_code_id() ==
                        "Dagger@$(pkgversion(Dagger))+tree.0123456789abcdef0123456789abcdef01234567"
                    # A path (develop) entry records no tree hash.
                    manifest("path = \"$(escape_string(pkgdir(Dagger)))\"")
                    @test Dagger._autotune_tree_hash() === nothing
                finally
                    popfirst!(LOAD_PATH)
                end
            end
        end
        @testset "Fresh-process preferences" begin
            prefs = Dagger.Preferences
            toml = prefs.TOML
            uuid = string(Base.PkgId(Dagger).uuid)
            script = """
                using Dagger
                mode = ARGS[1]
                # "withhold" makes :good fail instead, so training keeps the default.
                const WANT = mode == "withhold" ? :bad : :good
                function application()
                    x = Dagger.autotune_decide((:bad, :good))
                    x === WANT || throw(Dagger.AutotuneFailure())
                    return x
                end
                function other()
                    x = Dagger.autotune_decide((:bad, :good))
                    x === :good || throw(Dagger.AutotuneFailure())
                    return x
                end
                # A user placement: it records that it placed an allocation.
                struct ScriptPlacement <: Dagger.AutotunePlacement end
                const PLACED = Ref(0)
                Dagger.autotune_place(::ScriptPlacement, dims, bs, procs) = (PLACED[] += 1; nothing)
                Dagger.autotune_placement_name(::ScriptPlacement) = "AutotuneScript.ScriptPlacement"
                function placed()
                    before = PLACED[]
                    wait(ones(Blocks(4, 4), 8, 8))
                    PLACED[] > before || throw(Dagger.AutotuneFailure())
                    return true
                end
                if mode in ("train", "train-exit")
                    Dagger.autotune(application; strategy=:grid, trials=2, samples=1, warmup=0)
                    # "train-exit" relies on the exit hook to save.
                    mode == "train" && Dagger.autotune_save!()
                elseif mode == "withhold"
                    # Training is this process's first use, so nothing has been
                    # restored yet; the exit hook must still save the default.
                    @assert !Dagger.AUTOTUNE_RESTORED[]
                    result = Dagger.autotune(application; strategy=:grid, trials=2, samples=1, warmup=0)
                    @assert !result.adopted
                    Dagger.autotune!(true)
                    @assert application() === :bad
                    Dagger.autotune!(false)
                elseif mode == "train-other"
                    # Saved at exit, with restore off ("fallback" checks that
                    # restore off does not apply saved choices).
                    Dagger.autotune(other; strategy=:grid, trials=2, samples=1, warmup=0)
                elseif mode == "train-placement"
                    # Registered (as a package's `__init__` would) before use.
                    Dagger.autotune_register_placement!(ScriptPlacement())
                    result = Dagger.autotune(placed; strategy=:grid, trials=2, samples=1,
                        warmup=0, assignments=[:arbitrary], placements=[ScriptPlacement()])
                    @assert result.adopted
                    Dagger.autotune_save!()
                elseif mode == "replay-placement"
                    Dagger.autotune_register_placement!(ScriptPlacement())
                    Dagger.autotune!(true)
                    @assert placed()
                elseif mode == "unregistered-placement"
                    # Restoring warns once, and the site replays its default.
                    io = IOBuffer()
                    logger = Base.CoreLogging.SimpleLogger(io, Base.CoreLogging.Warn)
                    Base.CoreLogging.with_logger(() -> Dagger.autotune!(true), logger)
                    text = String(take!(io))
                    @assert count("Warning:", text) == 1 && occursin("not registered", text) text
                    try
                        placed()
                        error("the unregistered placement was used")
                    catch err
                        @assert err isa Dagger.AutotuneFailure
                    end
                elseif mode == "replay"
                    Dagger.autotune!(true)
                    @assert application() === :good
                elseif mode == "fallback"
                    Dagger.autotune!(true)
                    try
                        application()
                        error("unexpected learned choice")
                    catch err
                        @assert err isa Dagger.AutotuneFailure
                    end
                elseif mode == "config"
                    # Valid entries apply despite an invalid one.
                    config = Dagger.AUTOTUNE_CONFIG[]
                    @assert config.strategy isa Dagger.GridSearch
                    @assert config.assignments == [:arbitrary, :cyclicrow]
                    @assert config.trials > 0
                end
                """
            # Each case runs in its own environment, first in the load path.
            # Its project names Dagger only under [extras]: that is enough for
            # Base to apply the LocalPreferences.toml next to it (preferences
            # apply from every environment naming the package, earlier ones
            # first) and for `set_preferences!` to write there (the active
            # project), while Dagger and its dependencies still load from the
            # rest of this process's load path. No manifest is fabricated, so
            # the fixture does not depend on the active manifest's contents,
            # and the developer's own LocalPreferences.toml is never written.
            function application_env(f)
                mktempdir() do dir
                    write(joinpath(dir, "Project.toml"), "[extras]\nDagger = \"$uuid\"\n")
                    target = joinpath(dir, "LocalPreferences.toml")
                    # Do not inherit restore settings from outer environments.
                    prefs.set_preferences!(target, "Dagger", "autotune_restore" => true; force=true)
                    file = joinpath(dir, "application.jl")
                    write(file, script)
                    load_path = join([dir; Base.load_path()], Sys.iswindows() ? ';' : ':')
                    cmd = addenv(`$(Base.julia_cmd()) --startup-file=no --project=$dir $file`,
                        "JULIA_LOAD_PATH" => load_path)
                    run_mode(mode) = success(pipeline(`$cmd $mode`; stdout=stdout, stderr=stderr))
                    f(run_mode, target, file)
                end
            end
            saved_data(target) = toml.parsefile(target)["Dagger"]["autotune_data"]

            application_env() do run_mode, target, file
                @test run_mode("train")
                @test !isempty(saved_data(target)["entries"])
                @test run_mode("replay")
                prefs.set_preferences!(target, "Dagger", "autotune_restore" => false; force=true)
                @test run_mode("fallback")
                prefs.set_preferences!(target, "Dagger", "autotune_restore" => true; force=true)
                # A different recorded Dagger identity invalidates the choices.
                data = saved_data(target)
                code = data["code"]
                @test code == Dagger._autotune_code_id()
                data["code"] = "Dagger@0.0.1+tree.0000000000000000000000000000000000000000"
                prefs.set_preferences!(target, "Dagger", "autotune_data" => data; force=true)
                @test run_mode("fallback")
                data["code"] = code
                prefs.set_preferences!(target, "Dagger", "autotune_data" => data; force=true)
                @test run_mode("replay")
                # Saved choices survive moving the application: keys and
                # file validation use names relative to the script directory.
                mktempdir() do moved
                    cp(dirname(file), moved; force=true)
                    mv(file, file * ".moved")
                    try
                        load_path = join([moved; Base.load_path()], Sys.iswindows() ? ';' : ':')
                        cmd = addenv(`$(Base.julia_cmd()) --startup-file=no --project=$moved $(joinpath(moved, "application.jl")) replay`,
                            "JULIA_LOAD_PATH" => load_path)
                        @test success(pipeline(cmd; stdout=stdout, stderr=stderr))
                    finally
                        mv(file * ".moved", file)
                    end
                end
                # So does changed application source on the trained path.
                open(file, "a") do io
                    write(io, "\n# changed application source\n")
                end
                @test run_mode("fallback")
            end
            application_env() do run_mode, target, file
                # Training without `autotune_save!` saves at exit.
                @test run_mode("train-exit")
                @test !isempty(saved_data(target)["entries"])
                @test run_mode("replay")
                # A session that withholds adoption replaces the saved choice
                # with the default, even though restore had not run before it
                # trained (a later restore must not bring the choice back).
                @test run_mode("withhold")
                entries = saved_data(target)["entries"]
                @test !isempty(entries) && all(e -> e["index"] == 1, values(entries))
                @test run_mode("fallback")
                # With restore off, saving keeps the saved choices that this
                # process did not learn (here, `application`'s default entry).
                prefs.set_preferences!(target, "Dagger", "autotune_restore" => false; force=true)
                @test run_mode("train-other")
                prefs.set_preferences!(target, "Dagger", "autotune_restore" => true; force=true)
                entries = saved_data(target)["entries"]
                @test sort!([e["index"] for e in values(entries)]) == [1, 2]
                # An invalid configuration entry is ignored with a warning;
                # it neither fails `using Dagger` nor discards valid entries.
                prefs.set_preferences!(target, "Dagger", "autotune_config" => Dict(
                    "strategy" => "grid", "trials" => 0,
                    "assignments" => ["arbitrary", "cyclicrow"]); force=true)
                @test run_mode("config")
            end
            # A registered user placement is saved by name and restored in a
            # fresh process that registers it again; without the
            # registration, its choice is ignored with one warning.
            application_env() do run_mode, target, file
                @test run_mode("train-placement")
                @test any(e -> get(e, "assignment", "") == "AutotuneScript.ScriptPlacement",
                    values(saved_data(target)["entries"]))
                @test run_mode("replay-placement")
                @test run_mode("unregistered-placement")
            end
            # A downstream package whose precompile workload trains must not
            # write preferences: precompilation runs exit hooks too, and an
            # image build is not the application run the choices are for.
            application_env() do _, target, file
                packages = joinpath(dirname(target), "packages")
                pkg = joinpath(packages, "AutotunePrecompileWorkload")
                mkpath(joinpath(pkg, "src"))
                write(joinpath(pkg, "Project.toml"), """
                    name = "AutotunePrecompileWorkload"
                    uuid = "5c0f6f6e-3c55-4d8e-9a43-6a1d8f4f2b71"
                    [deps]
                    Dagger = "$uuid"
                    """)
                # The default fails, so the other choice is always adopted.
                write(joinpath(pkg, "src", "AutotunePrecompileWorkload.jl"), """
                    module AutotunePrecompileWorkload
                    using Dagger
                    function work()
                        x = Dagger.autotune_decide((:bad, :good))
                        x === :good || throw(Dagger.AutotuneFailure())
                        return x
                    end
                    const RESULT = Dagger.autotune(work; strategy=:grid, trials=2, samples=1, warmup=0)
                    end
                    """)
                write(file, """
                    using AutotunePrecompileWorkload
                    @assert AutotunePrecompileWorkload.RESULT.adopted
                    """)
                dir = dirname(target)
                mktempdir() do depot
                    sep = Sys.iswindows() ? ';' : ':'
                    # Base resolves a package's dependencies only in the load
                    # path up to its own environment, so the package comes last.
                    # It compiles into a temporary depot; Dagger's own image
                    # still comes from the existing depots.
                    cmd = addenv(`$(Base.julia_cmd()) --startup-file=no --project=$dir $file`,
                        "JULIA_LOAD_PATH" => join([dir; Base.load_path(); packages], sep),
                        "JULIA_DEPOT_PATH" => join([depot; DEPOT_PATH], sep))
                    @test success(pipeline(cmd; stdout=stdout, stderr=stderr))
                end
                @test !haskey(toml.parsefile(target)["Dagger"], "autotune_data")
            end
        end
        @testset "Configuration preferences" begin
            old = Dagger.AUTOTUNE_CONFIG[]
            try
                # TOML stores symbols as strings.
                Dagger._autotune_load_config!(Dict("strategy" => "grid", "trials" => 7,
                    "assignments" => ["arbitrary", "blockrow"]))
                config = Dagger.AUTOTUNE_CONFIG[]
                @test config.strategy isa Dagger.GridSearch
                @test config.assignments == [:arbitrary, :blockrow]
                Dagger._autotune_load_config!(Dict("strategy" => "coordinate"))
                @test Dagger.AUTOTUNE_CONFIG[].strategy == Dagger.CoordinateDescent()
                Dagger._autotune_load_config!(Dict("strategy" => "grid"))
                @test config.trials == 7
                # Invalid entries are skipped with a warning; valid ones apply.
                Dagger.AUTOTUNE_CONFIG[] = old
                @test_logs (:warn, r"Ignoring invalid") (:warn, r"Ignoring invalid") Dagger._autotune_load_config!(
                    Dict("strategy" => "other", "trials" => 5, "unknown" => 1))
                config = Dagger.AUTOTUNE_CONFIG[]
                @test config.strategy === old.strategy
                @test config.trials == 5
                Dagger.AUTOTUNE_CONFIG[] = old
                @test_logs (:warn, r"expected a table") Dagger._autotune_load_config!("grid")
                @test Dagger.AUTOTUNE_CONFIG[] === old
            finally
                Dagger.AUTOTUNE_CONFIG[] = old
            end
        end
        Dagger.autotune_configure!(strategy=:grid, trials=2)
        @test Dagger.AUTOTUNE_CONFIG[].strategy isa Dagger.GridSearch
        @test Dagger.AUTOTUNE_CONFIG[].trials == 2
    finally
        empty!(Dagger.AUTOTUNE_CHOICES)
        merge!(Dagger.AUTOTUNE_CHOICES, old_choices)
        Dagger.AUTOTUNE_CONFIG[] = old_config
        Dagger.autotune!(old_enabled)
        Dagger.AUTOTUNE_DIRTY[] = old_dirty
    end
end
