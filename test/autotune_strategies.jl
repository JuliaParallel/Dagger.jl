# Search strategies (src/autotune/strategies.jl), included by autotune.jl inside
# its main testset. Most tests run the search against cost models
# (`Dagger._autotune_simulate`): fast, deterministic, and independent of the
# host's load.

# Three sites, one of them conditional on another, a loop revisiting a site,
# and one rejected configuration.
function autotune_golden(seen)
    a = Dagger.autotune_decide((1, 2, 3))
    b = a == 1 ? 0 : Dagger.autotune_decide((10, 20))
    c = 0
    for _ in 1:2
        c = Dagger.autotune_decide((100, 200, 300, 400))
    end
    push!(seen, (a, b, c))
    a == 3 && c == 400 && throw(Dagger.AutotuneFailure())
    return nothing
end
# The same decisions as a cost model.
function autotune_golden_model(seen)
    return choose -> begin
        a = choose("a", 3)
        b = a == 1 ? 0 : 10 * choose("b", 2)
        c = 100 * choose("c", 4)
        push!(seen, (a, b, c))
        a == 3 && c == 400 ? Inf : 1.0
    end
end

# The plans ce2fc5ce (before the strategy protocol) evaluated for
# `autotune_golden` with `trials=16, samples=1, warmup=0` (one evaluation per
# trial): `:random` with `rng=Xoshiro(seed)`, and `:grid`. Grid search
# re-measures (1, 0, 100) in its third trial: the plan (1, 2, 1) names `b`,
# which `a == 1` does not reach.
const AUTOTUNE_GOLDEN = Dict(
    ("random", 1) => [(1, 0, 100), (1, 0, 200), (3, 20, 400), (1, 0, 400), (3, 20, 100), (2, 10, 200), (1, 0, 300), (2, 10, 100), (1, 0, 100), (2, 20, 200), (3, 10, 400), (2, 20, 400), (3, 10, 200), (3, 20, 200), (3, 10, 200), (1, 0, 400)],
    ("random", 7) => [(1, 0, 100), (1, 0, 300), (3, 10, 400), (1, 0, 400), (3, 10, 100), (3, 20, 400), (2, 20, 400), (3, 20, 400), (1, 0, 200), (3, 20, 400), (1, 0, 100), (1, 0, 300), (1, 0, 100), (2, 20, 300), (3, 10, 200), (1, 0, 100)],
    ("random", 123) => [(1, 0, 100), (2, 20, 400), (1, 0, 300), (2, 10, 400), (2, 10, 300), (3, 10, 200), (2, 10, 300), (2, 20, 200), (1, 0, 400), (3, 10, 200), (1, 0, 100), (1, 0, 200), (3, 10, 100), (2, 10, 100), (1, 0, 200), (1, 0, 100)],
    ("grid", 0) => [(1, 0, 100), (2, 10, 100), (1, 0, 100), (3, 10, 100), (1, 0, 200), (2, 10, 200), (3, 10, 200), (1, 0, 300), (2, 10, 300), (3, 10, 300), (1, 0, 400), (2, 10, 400), (3, 10, 400), (1, 0, 100), (2, 20, 100), (3, 20, 100)])
autotune_golden_strategy(kind) =
    kind == "grid" ? Dagger.GridSearch(order=:lexicographic) : Dagger.RandomSearch(replace=true)

# A strategy for protocol tests: proposes the plans it was given, in order,
# with the given sample counts, and records what it was told.
struct ScriptedStrategy <: Dagger.AutotuneStrategy
    plans::Vector{Vector{Int}}
    samples::Vector{Int}
    finalist::Int
end
ScriptedStrategy(plans; samples=zeros(Int, length(plans)), finalist=-1) =
    ScriptedStrategy(plans, samples, finalist)
mutable struct ScriptedState
    next::Int
    observed::Vector{Dagger.AutotuneTrial}
    contexts::Vector{Dagger.AutotuneSearchContext}
end
Dagger.autotune_strategy_state(::ScriptedStrategy, config) =
    ScriptedState(1, Dagger.AutotuneTrial[], Dagger.AutotuneSearchContext[])
function Dagger.autotune_propose(s::ScriptedStrategy, state::ScriptedState, ctx, rng)
    push!(state.contexts, ctx)
    state.next > length(s.plans) && return nothing
    i = state.next
    state.next += 1
    return Dagger.AutotuneProposal(s.plans[i], s.samples[i])
end
Dagger.autotune_observe!(::ScriptedStrategy, state::ScriptedState, ctx, trial) =
    push!(state.observed, trial)
Dagger.autotune_finalist(s::ScriptedStrategy, state::ScriptedState, ctx) =
    s.finalist >= 0 ? s.finalist : Dagger._autotune_least_cost(ctx.history)

# Each site's cost is its own; `best` names the cheapest candidate per site.
function autotune_separable(counts; best, gain=0.3, noise=0.0, rng=Xoshiro(1))
    return choose -> begin
        cost = 1.0
        for (s, n) in enumerate(counts)
            i = choose("s$s", n)
            i == best[s] && (cost *= 1 - gain)
        end
        cost * exp(noise * randn(rng))
    end
end

@testset "Search strategies" begin
    @testset "Bit-compatible with the search before the protocol" begin
        for ((kind, seed), golden) in AUTOTUNE_GOLDEN
            settings() = (; strategy=autotune_golden_strategy(kind), trials=16, samples=1,
                warmup=0, confirm_samples=0, deadline_factor=Inf,
                (kind == "grid" ? (;) : (; rng=Xoshiro(seed)))...)
            seen = Tuple{Int,Int,Int}[]
            Dagger.autotune(autotune_golden, seen; settings()...)
            @test seen == golden
            # The cost model reaches the same decisions in the same order,
            # so the simulator replays the same search.
            simulated = Tuple{Int,Int,Int}[]
            Dagger._autotune_simulate(autotune_golden_model(simulated); settings()...)
            @test simulated == golden
        end
    end

    @testset "Configuration" begin
        config = Dagger._autotune_config(Dagger.AUTOTUNE_CONFIG[]; strategy=:grid)
        @test config.strategy isa Dagger.GridSearch
        @test Dagger._autotune_config(config; strategy=:random).strategy isa Dagger.RandomSearch
        s = Dagger.RandomSearch(replace=true)
        @test Dagger._autotune_config(config; strategy=s).strategy === s
        @test_throws ArgumentError Dagger._autotune_config(config; strategy=:other)
        @test_throws ArgumentError Dagger._autotune_config(config; strategy="grid")
        @test_throws ArgumentError Dagger.GridSearch(order=:other)
        @test Dagger.autotune_strategy_id(s) == repr(s)
    end

    @testset "Protocol" begin
        # Each trial's plan, samples and observations; the context.
        model = choose -> (choose("x", 3); choose("y", (2, 2)); 1.0)
        s = ScriptedStrategy([[2, 4], [3, 1], [2, 4]]; samples=[2, 0, 4])
        result, session = Dagger._autotune_simulate(model; strategy=s, trials=10,
            samples=3, warmup=1, confirm_samples=0)
        state = session.strategy_state
        history = session.history
        @test length(history) == 4
        @test result.costs == [t.cost for t in history]
        @test result.strategy == repr(s)
        # Warmups run for each new configuration, not for the third proposal,
        # which repeats the first.
        @test [length(t.samples) for t in history] == [3, 2, 3, 4]
        @test [t.first_evaluation for t in history] == [true, true, true, false]
        @test result.evaluations == 4 + 3 + 4 + 4
        @test [t.plan for t in history] == [[1, 1], [2, 4], [3, 1], [2, 4]]
        @test [t.observed for t in history] == [t.plan for t in history]
        # Observed after every trial, the default included.
        @test state.observed == history
        ctx = first(state.contexts)
        @test ctx.space.sites == ["x", "y"] && ctx.space.counts == [3, 4]
        @test ctx.space.shapes == [(3,), (2, 2)] && ctx.space.kinds == [:user, :user]
        @test ctx.trials_left == 9 && ctx.seconds_left == Inf
        @test ctx.default_cost == 1.0 && ctx.history === history
        @test [c.trials_left for c in state.contexts] == [9, 8, 7, 6]
        # The finalist decides what is considered for adoption: an equally
        # fast non-default configuration beats nothing by the margin.
        @test result.best_choices == Dict("x" => 1, "y" => 1)
        result, _ = Dagger._autotune_simulate(model;
            strategy=ScriptedStrategy([[2, 4]]; finalist=2), trials=4, samples=1, warmup=0)
        @test result.best_choices == Dict("x" => 2, "y" => 4) && !result.adopted
        result, _ = Dagger._autotune_simulate(model;
            strategy=ScriptedStrategy([[2, 4]]; finalist=0), trials=4, samples=1, warmup=0)
        @test isempty(result.best_choices) && result.best_cost == Inf

        # A conditional site: a proposal reaching an earlier trial's
        # configuration (here through an unreached branch) repeats it.
        cond = choose -> (choose("a", 2) == 2 && choose("b", 2); 1.0)
        _, session = Dagger._autotune_simulate(cond;
            strategy=ScriptedStrategy([[2], [1, 2], [2, 1]]), trials=10, samples=1, warmup=1)
        @test [t.observed for t in session.history] == [[1], [2, 1], [1, 0], [2, 1]]
        @test [t.first_evaluation for t in session.history] == [true, true, false, false]

        # Invalid proposals are errors, not silent fallbacks.
        for plans in ([[4, 1]], [[1, 5]], [[1, 1, 1]], [[-1]])
            @test_throws ArgumentError Dagger._autotune_simulate(model;
                strategy=ScriptedStrategy(plans), trials=3, samples=1, warmup=0)
        end
        @test_throws ArgumentError Dagger._autotune_simulate(model;
            strategy=ScriptedStrategy([[1]]; samples=[-1]), trials=3, samples=1, warmup=0)
        @test_throws ArgumentError Dagger._autotune_simulate(model;
            strategy=ScriptedStrategy([[1]]; finalist=5), trials=3, samples=1, warmup=0)
    end

    @testset "Sampling without replacement" begin
        grid6 = choose -> (choose("a", 2); choose("b", 3); 1.0)
        distinct(session) = unique([t.observed for t in session.history])
        for strategy in (Dagger.RandomSearch(), Dagger.GridSearch())
            # 6 configurations in 6 trials: each exactly once, then stop.
            result, session = Dagger._autotune_simulate(grid6; strategy, trials=6,
                samples=1, warmup=0, confirm_samples=0)
            @test length(session.history) == 6
            @test length(distinct(session)) == 6
            result, session = Dagger._autotune_simulate(grid6; strategy, trials=20,
                samples=1, warmup=0, confirm_samples=0)
            @test length(session.history) == 6
            # A conditional site: (1, ·) is one configuration, not three.
            cond = choose -> (choose("a", 2) == 2 && choose("b", 3); 1.0)
            result, session = Dagger._autotune_simulate(cond; strategy, trials=20,
                samples=1, warmup=0, confirm_samples=0)
            @test length(session.history) == 4
            @test length(distinct(session)) == 4
            # No decisions: nothing to explore beyond the default.
            result, session = Dagger._autotune_simulate(choose -> 1.0; strategy, trials=20,
                samples=1, warmup=0, confirm_samples=0)
            @test length(session.history) == 1
            # Seed-deterministic.
            plans(seed) = [t.plan for t in last(Dagger._autotune_simulate(grid6; strategy,
                trials=6, samples=1, warmup=0, confirm_samples=0, rng=Xoshiro(seed))).history]
            @test plans(3) == plans(3)
            @test plans(3) != plans(4)
        end
        # A large space is sampled with rejection: still no repeats.
        big = choose -> (for s in 1:5; choose("s$s", 10); end; 1.0)
        result, session = Dagger._autotune_simulate(big; trials=40, samples=1, warmup=0,
            confirm_samples=0)
        @test length(distinct(session)) == 40
        @test !session.strategy_state.enumerated
        # The shuffled grid varies every site under a trial limit (with the
        # lexicographic order, only the first site moves at first).
        many = choose -> (for s in 1:3; choose("s$s", 4); end; 1.0)
        _, session = Dagger._autotune_simulate(many; strategy=Dagger.GridSearch(),
            trials=6, samples=1, warmup=0, confirm_samples=0)
        @test all(s -> length(unique(t.observed[s] for t in session.history[2:end])) > 1, 1:3)
        _, session = Dagger._autotune_simulate(many;
            strategy=Dagger.GridSearch(order=:lexicographic), trials=4, samples=1, warmup=0,
            confirm_samples=0)
        @test all(t -> t.observed[2:3] == [1, 1], session.history)
        # The defaults.
        @test Dagger.RandomSearch() == Dagger.RandomSearch(replace=false)
        @test Dagger.GridSearch() == Dagger.GridSearch(order=:shuffled)
        @test Dagger.AUTOTUNE_CONFIG[].strategy isa Dagger.RandomSearch
    end

    @testset "Adoption by the default search" begin
        # The synthetic scenarios: four choices, 8 trials, 3% noise per
        # evaluation. Equal costs are not adopted; a real 30% win at choice 3
        # always is (sampling with replacement missed it in 12% of sessions,
        # when no trial drew it), and a 10% win nearly always.
        scenario(gain, seed) = first(Dagger._autotune_simulate(
            autotune_separable([4]; best=[3], gain, noise=0.03, rng=Xoshiro(seed));
            trials=8, rng=Xoshiro(10^6 + seed)))
        adopted3(r) = r.adopted && r.best_choices["s1"] == 3
        @test count(seed -> scenario(0.0, seed).adopted, 1:40) == 0
        @test count(seed -> adopted3(scenario(0.3, seed)), 1:20) == 20
        @test count(seed -> adopted3(scenario(0.1, seed)), 1:20) >= 17
    end

    @testset "Deadlines and budgets apply to every proposal" begin
        # The simulated clock advances by each evaluation's cost: proposals
        # past the deadline are rejected, and the budget ends exploration with
        # room for confirmation.
        slow = choose -> choose("x", 3) == 3 ? 50.0 : 1.0
        result, session = Dagger._autotune_simulate(slow;
            strategy=ScriptedStrategy([[3], [2]]), trials=10, samples=2, warmup=0,
            deadline_factor=10, compile_allowance=0)
        @test result.costs == [1.0, Inf, 1.0]
        @test length(session.history[2].samples) == 1
        flat = choose -> (choose("x", 3); 1.0)
        result, session = Dagger._autotune_simulate(flat;
            strategy=ScriptedStrategy([[i % 3 + 1] for i in 1:100]), trials=1000,
            samples=1, warmup=0, seconds=20.0, confirm_samples=5)
        # Reserve: 5 pairs of (1 + 0.95) s.
        @test length(result.costs) == 11
        @test all(c -> c.seconds_left <= 20, session.strategy_state.contexts)
    end
end
