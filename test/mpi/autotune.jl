# MPI tests for the application autotuner. Each mode runs as its own MPI job
# (a failure case must not share a job with later tests: it may leave Dagger's
# SPMD state desynchronized). `test/mpi/run_autotune.jl` drives every mode;
# run one directly with
#
#   julia --project=test/mpi/env test/mpi/run.jl <nranks> 2 test/mpi/autotune.jl <mode>
#
# The persistence modes run as MPMD jobs with a copy of this file and its own
# project directory per rank (see run_autotune.jl), so this file must stay
# self-contained.
#
# Modes:
#   main          replicated training, max-cost, replay, post-hoc deadline,
#                 rejections, decisions off the main task, collective enable
#   error         an ordinary error on one rank after the benchmark's Dagger work
#   error-early   an ordinary error on one rank while its peers still need it
#   diverge       rank-local divergence: debug check, outcome check, replay
#   strategies    every built-in strategy, replicated, with rank-dependent noise;
#                 a non-replicable strategy, run on rank 0
#   replicable-diverge   a rank-dependent strategy wrongly declared replicable
#   persist-train / persist-replay   MPMD, per-rank project and script paths

using Dagger, MPI, Test, Random, LinearAlgebra
const MPIExt = Base.get_extension(Dagger, :MPIExt)

const MODE = isempty(ARGS) ? "main" : ARGS[1]
Dagger.accelerate!(:mpi)
const comm = MPI.COMM_WORLD
const rank = MPI.Comm_rank(comm)
const nranks = MPI.Comm_size(comm)
const last_rank = nranks - 1

# True on every rank iff `x` is the same on every rank.
uniform(x) = MPIExt.compare_all(hash(x), comm)
say(args...) = rank == 0 && (println(args...); flush(stdout))
choices_table() = sort!([(site, c.index, c.value) for (site, c) in Dagger.AUTOTUNE_CHOICES])
tile_owners(A) = [(p.rank, p.innerProc.tid) for p in
                  (fetch(c; raw=true).processor for c in A.chunks)]

# --- Workloads. Each is a separate method so that its call path is a site. ---

# A user decision whose default is slow everywhere, plus a real allocation
# whose block size and layout are tuned too. Records what every evaluation
# actually allocated.
function workload(seen)
    x = Dagger.autotune_decide((:slow, :fast))
    A = rand(AutoBlocks(), Float64, 256, 256)
    B = A * A
    wait(B)
    push!(seen, (x, A.partitioning.blocksize, tile_owners(A), B.partitioning.blocksize))
    x === :slow && sleep(0.1)
    return nothing
end

# `:b` is fastest on rank 0 but slow on the last rank: the cost of a
# configuration is its slowest rank's time, so `:c` must win.
function maxcost(seen)
    x = Dagger.autotune_decide((:a, :b, :c))
    push!(seen, x)
    t = x === :a ? 0.12 : x === :b ? (rank == last_rank ? 0.25 : 0.005) : 0.03
    sleep(t)
end

# Only the last rank runs past the deadline, and only on the main task: no
# rank cancels anything, and the configuration is rejected on every rank.
# (The late configuration's first evaluation is held to 5x the default's first,
# which may include compilation: keep the delay well above that.)
function deadline(seen)
    x = Dagger.autotune_decide((:quick, :late))
    t0 = time_ns()
    rank == last_rank && x === :late && sleep(2.0)
    push!(seen, (x, (time_ns() - t0) / 1e9))
end

# The default is rejected on one rank only, after all Dagger work.
function reject_local(seen)
    x = Dagger.autotune_decide((:bad, :good))
    push!(seen, x)
    A = ones(Blocks(64, 64), 128, 128)
    wait(A)
    rank == last_rank && x === :bad && throw(Dagger.AutotuneFailure())
    return nothing
end

reject_bad(x) = x === :bad ? throw(Dagger.AutotuneFailure()) : x
# The default is rejected inside a task on the last rank, which every rank fetches.
function reject_task(seen)
    x = Dagger.autotune_decide((:bad, :good))
    push!(seen, x)
    return fetch(Dagger.@spawn scope=Dagger.scope(mpi_rank=last_rank) reject_bad(x))
end

decide_ab() = Dagger.autotune_decide((:a, :b))
blocks_of(dims) = Dagger.auto_blocks(dims).blocksize
# Decisions inside a Dagger task body, or on a Julia child task, are not
# rank-uniform points: they must return the default without communicating.
function off_main(seen)
    in_dagger = fetch(Dagger.@spawn scope=Dagger.scope(mpi_rank=last_rank) decide_ab())
    in_child = fetch(Threads.@spawn decide_ab())
    child_blocks = fetch(Threads.@spawn blocks_of((512, 512)))
    push!(seen, (in_dagger, in_child, child_blocks))
    return nothing
end

function local_error(seen)
    x = Dagger.autotune_decide((:a, :b))
    A = ones(Blocks(64, 64), 128, 128)
    wait(A)
    push!(seen, x)
    rank == last_rank && error("benchmark failed on rank $rank")
    return nothing
end

# The last rank fails before Dagger work that its peers then wait for.
function early_error(seen)
    x = Dagger.autotune_decide((:a, :b))
    rank == last_rank && error("early failure on rank $rank")
    A = ones(Blocks(64, 64), 256, 256)
    push!(seen, sum(collect(A)))
    return nothing
end

# A real win, with timing noise that differs between ranks: confirmation
# would run a rank-dependent number of pairs unless its decisions used the
# combined (slowest-rank) costs.
function noisy_win(rng)
    x = Dagger.autotune_decide((:a, :b))
    sleep((x === :b ? 0.01 : 0.02) * exp(0.3 * randn(rng)))
end

# Every rank fails identically, inside a helper so the logged backtrace can
# be checked for the place it was thrown.
autotune_same_error_helper() = error("benchmark failed on every rank")
function same_error(seen)
    Dagger.autotune_decide((:a, :b))
    A = ones(Blocks(64, 64), 128, 128)
    wait(A)
    autotune_same_error_helper()
end

# The default is quick; the candidate keeps the last rank busy (with no MPI
# traffic) for longer than the usual collective wait bound.
function slow_peer(seen)
    x = Dagger.autotune_decide((:fast, :slow))
    push!(seen, x)
    sleep(x === :slow && rank == last_rank ? 8.0 : 0.5)
    return nothing
end
# The same session shape with no slow rank, to compile the session first.
function quick_peer(seen)
    push!(seen, Dagger.autotune_decide((:fast, :slow)))
    sleep(0.01)
    return nothing
end

function diverging(seen)
    key = rank == last_rank ? :odd : :even
    push!(seen, Dagger.autotune_decide((1, 2); key))
end

function app(seen)
    x = Dagger.autotune_decide((:slow, :fast))
    A = ones(AutoBlocks(), Float64, 256, 256)
    wait(A)
    push!(seen, (x, A.partitioning.blocksize))
    x === :slow && sleep(0.1)
    return x
end

# Several sites, one conditional, and rank-dependent noise: the strategies'
# proposals depend on costs, which only agree because they are the slowest
# rank's.
function search_space(seen)
    a = Dagger.autotune_decide((:a1, :a2, :a3))
    b = a === :a2 ? Dagger.autotune_decide((1, 2)) : 0
    c = Dagger.autotune_decide((0.03, 0.01, 0.02); key=:c)
    push!(seen, (a, b, c))
    sleep(c * (a === :a3 ? 0.5 : 1.0) * (1 + 0.2 * rand()))
    return nothing
end

# A strategy that draws from the process's own generator: its proposals
# differ between ranks unless only rank 0 makes them.
struct LocalRandom <: Dagger.AutotuneStrategy
    replicable::Bool
end
Dagger.autotune_replicable(s::LocalRandom) = s.replicable
function Dagger.autotune_propose(::LocalRandom, state, ctx, rng)
    return Dagger.AutotuneProposal([rand(Random.default_rng(), 1:n) for n in ctx.space.counts])
end
function knobs(seen)
    push!(seen, ntuple(i -> Dagger.autotune_decide(Tuple(1:16); key=i), 4))
    sleep(0.005)
    return nothing
end

# Trial 2 measures the second candidate of the first site: several tests
# rely on that order.
quick(; kwargs...) = (; strategy=Dagger.GridSearch(order=:lexicographic), samples=1, warmup=0, kwargs...)

if MODE == "main"
@testset "MPI autotuning ($nranks ranks)" begin
    Dagger.check_uniformity!(false)

    @testset "Replicated training" begin
        seen = Any[]
        # A different generator on every rank: the session must still search
        # identically everywhere (rank 0's draw seeds every rank's stream).
        result = Dagger.autotune(workload, seen; strategy=:random, trials=4,
            samples=1, warmup=0, confirm_samples=1, rng=Random.Xoshiro(1000 + rank))
        @test result.sites >= 3        # user decision, blocks, layouts
        @test first(seen)[1] === :slow # trial 1 is the default configuration
        @test uniform(seen)
        @test uniform((result.costs, result.best_cost, sort!(collect(result.best_choices)),
                       result.sites, result.adopted, result.confirm_default_cost,
                       result.confirm_best_cost))
        @test uniform(choices_table())
        @test !isempty(Dagger.AUTOTUNE_CHOICES)

        @testset "Replay on every rank" begin
            Dagger.autotune!(true)
            replayed = Any[]
            workload(replayed)
            Dagger.autotune!(false)
            x, bs, owners, _ = only(replayed)
            @test uniform(replayed)
            if result.adopted
                # Replay allocated what training adopted: one of the trained
                # evaluations made exactly these choices.
                @test any(s -> s[1] === x && s[2] == bs && s[3] == owners, seen)
            else
                @test (x, bs) == first(seen)[1:2]
            end
            # Disabled again: defaults.
            plain = Any[]
            workload(plain)
            @test only(plain)[1] === :slow
            @test only(plain)[2] == Dagger.default_auto_blocks((256, 256)).blocksize
        end
    end

    @testset "Cost is the slowest rank's" begin
        seen = Symbol[]
        result = Dagger.autotune(maxcost, seen; quick(trials=3, confirm_samples=1)...)
        @test result.costs[2] >= 0.25
        @test result.adopted
        @test collect(values(result.best_choices)) == [3]
        @test uniform(result.costs)
    end

    @testset "Deadlines reject after the fact" begin
        seen = Any[]
        result = Dagger.autotune(deadline, seen; quick(trials=2, confirm_samples=0)...,
            deadline_factor=5, compile_allowance=0)
        @test isinf(result.costs[2])
        @test !result.adopted
        @test uniform(result.costs)
        # Nothing was cancelled: the late rank's evaluation ran to completion.
        late = filter(s -> s[1] === :late, seen)
        @test !isempty(late)
        rank == last_rank && @test all(s -> s[2] >= 2.0, late)
    end

    @testset "AutotuneFailure on one rank rejects everywhere" begin
        for f in (reject_local, reject_task)
            seen = Symbol[]
            result = Dagger.autotune(f, seen; quick(trials=2)...)
            @test isinf(result.costs[1])
            @test isfinite(result.costs[2])
            @test result.adopted
            @test uniform(result.costs)
        end
    end

    @testset "The same error on every rank is rethrown" begin
        logger = Test.TestLogger()
        err = Base.CoreLogging.with_logger(logger) do
            try
                Dagger.autotune(same_error, Any[]; quick(trials=2)...)
                nothing
            catch err
                err
            end
        end
        # The original exception, not an `AutotuneRankError`.
        @test err isa ErrorException
        @test err.msg == "benchmark failed on every rank"
        # Its original backtrace was logged on this rank first.
        logged = filter(l -> l.level == Base.CoreLogging.Error, logger.logs)
        @test length(logged) == 1
        @test occursin("same error on every rank", only(logged).message)
        ex = only(logged).kwargs[:exception]
        @test ex isa CapturedException && ex.ex === err
        @test occursin("autotune_same_error_helper", sprint(showerror, ex))
    end

    @testset "Adaptive confirmation is rank-uniform" begin
        # Each rank's noise is its own: only the combined costs agree.
        rng = Random.Xoshiro(2000 + rank)
        result = Dagger.autotune(noisy_win, rng; quick(trials=2, samples=3)...)
        @test result.confirm_samples >= 5
        @test uniform((result.adopted, result.confirm_samples, result.costs,
                       result.confirm_default_cost, result.confirm_best_cost))
    end

    @testset "Decisions off the main task use defaults" begin
        seen = Any[]
        result = Dagger.autotune(off_main, seen; quick(trials=2)...)
        @test result.sites == 0
        default_bs = Dagger.default_auto_blocks((512, 512)).blocksize
        @test all(==((:a, :a, default_bs)), seen)
        Dagger.autotune!(true)
        try
            replay = Any[]
            off_main(replay)
            @test only(replay) == (:a, :a, default_bs)
        finally
            Dagger.autotune!(false)
        end
    end

    @testset "autotune! is collective and checked" begin
        err = try
            Dagger.autotune!(rank == 0)
            nothing
        catch err
            err
        end
        @test err isa Dagger.AutotuneRankError
        @test uniform(sprint(showerror, err))
        @test !Dagger.AUTOTUNE_ENABLED[]
        # The failed call left every rank usable.
        @test Dagger.autotune!(false) == false
    end

    @testset "Layouts use the canonical processor order" begin
        ps = Dagger.compatible_processors(Dagger.current_acceleration())
        ordered = Dagger.sort_processors_canonical!(collect(Dagger.Processor, ps),
                                                     Dagger.current_acceleration())
        @test [p.rank for p in ordered] == sort!([p.rank for p in ordered])
        @test uniform(string.(ordered))
    end
end

elseif MODE == "wait"
@testset "Collective waits ($nranks ranks)" begin
    timeout = MPIExt.DEADLOCK_TIMEOUT_PERIOD
    old = timeout[]
    # Compile a session's collectives under the usual bound first. With the
    # 2 s bound below, a rank still compiling `autotune` reached the first
    # session's start gather more than 6 s after rank 0 (4 ranks, loaded
    # host), which the test then reported as a hang.
    Dagger.autotune(quick_peer, Symbol[]; quick(trials=2, confirm_samples=0)...)
    try
        # The usual bound would be 3 x 2 = 6 s; the candidate keeps rank 0
        # waiting ~8 s in its outcome. 20 x the default's ~0.5 s allows it.
        timeout[] = 2.0
        @test MPIExt.with_autotune_timeout(() -> timeout[], 0.0) == 6.0
        @test MPIExt.with_autotune_timeout(() -> timeout[], 30.0) == 30.0
        @test timeout[] == 2.0
        seen = Symbol[]
        result = Dagger.autotune(slow_peer, seen; quick(trials=2, confirm_samples=0)...,
            compile_allowance=0)
        # The slow candidate's outcome was waited for, not reported as a hang.
        @test :slow in seen
        @test isfinite(result.costs[1])
        @test !result.adopted
        @test uniform(result.costs)
        # The bound is still finite: a factor of 0 restores the usual one,
        # and the same wait is then reported as a hang. Rank 0 gives up on
        # the last rank's outcome before it is sent, so this is last in its
        # own job, and rank 0 drains that message afterwards (MPI_Finalize
        # fails on an unmatched message).
        err = try
            Dagger.autotune(slow_peer, Symbol[]; quick(trials=2, confirm_samples=0)...,
                compile_allowance=0, mpi_wait_factor=0)
            nothing
        catch err
            err
        end
        @test err !== nothing
        @test occursin("hang", sprint(showerror, err))
        rank == 0 && MPIExt.recv_yield(comm, last_rank,
            MPIExt.reserved_mpi_tag(MPIExt.MPI_TAG_AUTOTUNE_GATHER))
    finally
        timeout[] = old
    end
end

elseif MODE == "error" || MODE == "error-early"
@testset "Non-uniform ordinary error ($MODE, $nranks ranks)" begin
    seen = Any[]
    f = MODE == "error" ? local_error : early_error
    t0 = time_ns()
    err = try
        Dagger.autotune(f, seen; quick(trials=2)...)
        nothing
    catch err
        err
    end
    elapsed = (time_ns() - t0) / 1e9
    say("session ended after $(round(elapsed; digits=1)) s: ", sprint(showerror, err))
    @test err isa Dagger.AutotuneRankError
    msg = sprint(showerror, err)
    @test uniform(msg)
    @test occursin("rank $last_rank", msg)
    @test isempty(Dagger.AUTOTUNE_CHOICES)
end

elseif MODE == "diverge"
@testset "Rank-local divergence ($nranks ranks)" begin
    @testset "Debug check at the decision" begin
        Dagger.check_uniformity!(true)
        seen = Int[]
        caught = Ref{Any}(nothing)
        run() = try
            Dagger.autotune(diverging, seen; quick(trials=2)...)
        catch err
            caught[] = err
        end
        # Training with checks on warns (once, on rank 0) that it measures them.
        if rank == 0
            @test_logs (:warn, r"uniformity checks") match_mode=:any run()
        else
            run()
        end
        err = caught[]
        @test err isa Dagger.AutotuneRankError
        @test occursin("decision", sprint(showerror, err))
        @test uniform(sprint(showerror, err))
        @test isempty(seen)        # caught before the decision returned
        Dagger.check_uniformity!(false)
    end
    @testset "Outcome check without debug checks" begin
        seen = Int[]
        err = try
            Dagger.autotune(diverging, seen; quick(trials=2)...)
            nothing
        catch err
            err
        end
        @test err isa Dagger.AutotuneRankError
        @test uniform(sprint(showerror, err))
        @test isempty(Dagger.AUTOTUNE_CHOICES)
    end
    @testset "Debug check in replay" begin
        result = Dagger.autotune(app, Any[]; quick(trials=2, confirm_samples=1)...)
        @test result.adopted
        # Corrupt one rank's table: replay would silently diverge.
        if rank == last_rank
            for (site, c) in Dagger.AUTOTUNE_CHOICES
                c.value === nothing &&
                    (Dagger.AUTOTUNE_CHOICES[site] = Dagger.AutotuneChoice(1, nothing, c.cost, c.files))
            end
        end
        Dagger.check_uniformity!(true)
        Dagger.autotune!(true)
        err = try
            app(Any[])
            nothing
        catch err
            err
        end
        Dagger.autotune!(false)
        Dagger.check_uniformity!(false)
        @test err isa Dagger.AutotuneRankError
        @test uniform(sprint(showerror, err))
    end
end

elseif MODE == "strategies"
@testset "Replicated strategies ($nranks ranks)" begin
    Dagger.check_uniformity!(false)
    Random.seed!(3000 + rank)   # the noise differs on every rank
    for strategy in (Dagger.SuccessiveHalving(eta=2), Dagger.CoordinateDescent(),
                     Dagger.GridSearch(), Dagger.RandomSearch())
        seen = Any[]
        result = Dagger.autotune(search_space, seen; strategy, trials=8, samples=2,
            warmup=0, confirm_samples=2, rng=Random.Xoshiro(4000 + rank))
        @test uniform(seen)
        @test uniform((result.costs, result.best_choices |> collect |> sort!, result.adopted,
                       result.strategy, result.evaluations))
        @test uniform(choices_table())
    end
    @testset "A strategy that is not replicable runs on rank 0" begin
        Random.seed!(5000 + rank)
        seen = Any[]
        result = Dagger.autotune(knobs, seen; strategy=LocalRandom(false), trials=6,
            samples=1, warmup=0, confirm_samples=0)
        @test length(result.costs) == 6
        @test length(unique(seen)) > 1
        @test uniform(seen)
        @test uniform((result.costs, sort!(collect(result.best_choices))))
    end
end

elseif MODE == "replicable-diverge"
@testset "A diverging replicated strategy ($nranks ranks)" begin
    Random.seed!(5000 + rank)
    seen = Any[]
    err = try
        Dagger.autotune(knobs, seen; strategy=LocalRandom(true), trials=6,
            samples=1, warmup=0, confirm_samples=0)
        nothing
    catch err
        err
    end
    @test err isa Dagger.AutotuneRankError
    msg = sprint(showerror, err)
    @test occursin("different configurations", msg) && occursin("autotune_replicable", msg)
    @test uniform(msg)
    # Reported at the start barrier: the diverging configuration never ran.
    @test length(seen) == 1
    @test isempty(Dagger.AUTOTUNE_CHOICES)
end

elseif MODE == "persist-train"
@testset "Persistence: training ($nranks ranks)" begin
    seen = Any[]
    result = Dagger.autotune(app, seen; quick(trials=2, confirm_samples=1)...)
    @test result.adopted
    @test uniform(choices_table())
    # Every rank asks to save; only rank 0 writes (the others hold the same
    # choices). The exit hook must not write on other ranks either.
    Dagger.autotune_save!()
    prefs = joinpath(dirname(Base.active_project()), "LocalPreferences.toml")
    has_data = isfile(prefs) && haskey(get(Dagger.Preferences.TOML.parsefile(prefs), "Dagger", Dict()), "autotune_data")
    @test has_data == (rank == 0)
    # The keys contain no rank-local paths, though every rank runs its own
    # copy of this file from its own directory.
    @test !uniform(abspath(PROGRAM_FILE))
    @test uniform(sort!(collect(keys(Dagger.AUTOTUNE_CHOICES))))
end

elseif MODE == "persist-replay"
@testset "Persistence: replay ($nranks ranks)" begin
    prefs = joinpath(dirname(Base.active_project()), "LocalPreferences.toml")
    has_data = isfile(prefs) && haskey(get(Dagger.Preferences.TOML.parsefile(prefs), "Dagger", Dict()), "autotune_data")
    @test has_data == (rank == 0)
    @test isempty(Dagger.AUTOTUNE_CHOICES)
    Dagger.autotune!(true)
    # Restored on every rank from rank 0's preferences.
    @test !isempty(Dagger.AUTOTUNE_CHOICES)
    @test uniform(choices_table())
    seen = Any[]
    @test app(seen) === :fast
    @test uniform(seen)
    Dagger.autotune!(false)
end

else
    error("unknown mode $MODE")
end

# Leave together: a rank exiting early could abort its peers' last messages.
MPIExt.compare_all(UInt64(0), comm)
say("done: $MODE")
