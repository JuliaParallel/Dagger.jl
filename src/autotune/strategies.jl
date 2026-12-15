# Search strategies for `Dagger.autotune`.
#
# The search is split into a fixed driver (`_autotune_explore` in
# autotune.jl) and a strategy that it asks what to measure next: the
# strategy *proposes* a configuration, the driver evaluates it, and the
# strategy *observes* the result. The driver keeps everything that makes
# training safe and, under SPMD (MPI), rank-uniform: trial 1 always measures
# the default configuration, warmups and samples, the per-evaluation deadline,
# the `trials` and `seconds` budgets (including the time reserved for
# confirmation), the adoption margin and confirmation round, and the MPI
# outcome protocol. A strategy chooses what to measure; it never decides
# whether to adopt.
#
# Nothing here is exported or `public`; the API is `Dagger.`-qualified.

"""
    Dagger.AutotuneSpace

What a strategy can see of the configuration space, as discovered so far
(sites are discovered while the benchmark runs, so later trials can see more):
- `sites`: one identifier per decision site, in discovery order;
- `counts`: the number of candidates of each site;
- `shapes`: `size(choices)` for each site (`(count,)` unless a multi-knob
  `Dagger.autotune_decide` call passed an N-dimensional array);
- `kinds`: `:blocks`, `:assignment` or `:user`.

A configuration is a plan: one candidate index per site, by position in these
vectors (the site's *ordinal*). Indices of multi-knob sites are linear.
"""
struct AutotuneSpace
    sites::Vector{String}
    counts::Vector{Int}
    shapes::Vector{Dims}
    kinds::Vector{Symbol}
end

"""
    Dagger.AutotuneTrial

One trial (a configuration and its measurements), in `ctx.history`:
- `plan`: the candidate index of each site in this trial, by ordinal: the
  proposal plus any sites the trial drew for itself (`Dagger.autotune_new_site`);
  `0` for a site that was neither proposed nor reached;
- `observed`: the candidate index each site actually used, `0` for a site the
  trial did not reach (a site can be conditional on other choices);
- `samples`: the timed samples, `Inf` for a rejected one (a rejection ends the
  trial); under MPI, the slowest rank's;
- `cost`: their median, or `Inf` if the configuration was rejected;
- `first_evaluation`: whether the trial evaluated a configuration for the
  first time (with its warmups and compile allowance), rather than measuring
  an earlier trial's configuration again.
"""
struct AutotuneTrial
    plan::Vector{Int}
    observed::Vector{Int}
    samples::Vector{Float64}
    cost::Float64
    first_evaluation::Bool
end

"""
    Dagger.AutotuneSearchContext

What the driver tells a strategy, at a point every MPI rank reaches with the
same values:
- `space::Dagger.AutotuneSpace`;
- `history::Vector{Dagger.AutotuneTrial}`: every trial so far; `history[1]` is
  the default configuration. Read-only;
- `trials_left`: trials still allowed by `trials`, including the one being
  proposed;
- `seconds_left`: time left in the `seconds` budget, net of the time reserved
  for the confirmation round (`Inf` without a budget);
- `clock`: seconds since the session started (rank 0's clock under MPI);
- `default_cost`: the default configuration's cost (`Inf` before it is known);
- `deadline`: the current per-evaluation deadline (informational);
- `config`: the session's configuration.
"""
struct AutotuneSearchContext
    space::AutotuneSpace
    history::Vector{AutotuneTrial}
    trials_left::Int
    seconds_left::Float64
    clock::Float64
    default_cost::Float64
    deadline::Float64
    config::AutotuneConfig
end

"""
    Dagger.AutotuneProposal(plan, samples=0)

The configuration a strategy wants measured next: `plan` holds a candidate
index per site ordinal (it may be shorter than the number of sites, and `0`
leaves a site to `Dagger.autotune_new_site`), and `samples` the number of timed
samples to take (`0`: the session's `samples`).
"""
struct AutotuneProposal
    plan::Vector{Int}
    samples::Int
end
AutotuneProposal(plan::Vector{Int}) = AutotuneProposal(plan, 0)

# --- The protocol, with its defaults. ---------------------------------------

"""
    Dagger.autotune_strategy_state(strategy, config)

Create the mutable state of one session's search (default `nothing`), so that
strategy objects stay immutable and reusable.
"""
autotune_strategy_state(::AutotuneStrategy, config) = nothing

"""
    Dagger.autotune_propose(strategy, state, ctx::AutotuneSearchContext, rng) -> Union{AutotuneProposal,Nothing}

The next configuration to measure, or `nothing` to stop exploring. `rng` is
the session's generator (rank-uniform under MPI). Every strategy implements it.
"""
function autotune_propose end

"""
    Dagger.autotune_new_site(strategy, state, ordinal, n, rng) -> Int

The candidate index (in `1:n`) for a site the current proposal left open,
typically one first discovered in this trial. It is called inside the timed
evaluation, so it must be cheap and allocation-free. Defaults to `1`, the
default candidate.
"""
autotune_new_site(::AutotuneStrategy, state, ordinal::Int, n::Int, rng) = 1

"""
    Dagger.autotune_observe!(strategy, state, ctx, trial::AutotuneTrial)

Record a trial's result (`ctx.history[end] === trial`). Called after every
trial, including trial 1 (the default configuration). Defaults to nothing.
"""
autotune_observe!(::AutotuneStrategy, state, ctx, trial) = nothing

"""
    Dagger.autotune_finalist(strategy, state, ctx) -> Int

The trial (an index into `ctx.history`) whose configuration the driver
considers for adoption, or `0` for none. Defaults to the first trial with the
least finite cost. Adoption still requires the margin and confirmation round.
"""
autotune_finalist(::AutotuneStrategy, state, ctx) = _autotune_least_cost(ctx.history)

"""
    Dagger.autotune_replicable(strategy) -> Bool

Whether every MPI rank, running the strategy on its own, makes the same
proposals (default `true`): see "Search strategies" in the manual for the
rules such a strategy follows. A strategy that cannot follow them (one that
uses floating-point library code whose last bits may differ between machines,
for example) returns `false`: under MPI it then runs on rank 0 only, which
sends each proposal and the finalist to the other ranks, and decisions it
leaves open take their default candidate.
"""
autotune_replicable(::AutotuneStrategy) = true

"""
    Dagger.autotune_strategy_id(strategy) -> String

A description of the strategy and its parameters, recorded in results and
compared across MPI ranks (default `repr(strategy)`).
"""
autotune_strategy_id(s::AutotuneStrategy) = repr(s)

function _autotune_least_cost(history::Vector{AutotuneTrial})
    best, best_cost = 0, Inf
    for (i, trial) in enumerate(history)
        if trial.cost < best_cost
            best, best_cost = i, trial.cost
        end
    end
    return best
end

# Whether `plan` (by ordinal; `0` = left open) reaches `trial`'s configuration:
# it names the same candidate for every site the trial reached. Control flow
# that depends only on the choices then takes the same branches, so the two
# are the same configuration even where the plans differ on unreached sites.
function _autotune_plan_matches(plan::Vector{Int}, trial::AutotuneTrial)
    observed = trial.observed
    for (s, i) in enumerate(observed)
        i == 0 && continue
        (s <= length(plan) && plan[s] == i) || return false
    end
    return true
end
_autotune_plan_evaluated(plan::Vector{Int}, history::Vector{AutotuneTrial}) =
    any(trial -> _autotune_plan_matches(plan, trial), history)

# --- Sampling without replacement. -------------------------------------------

# The configurations not measured yet, in random order. Shared by
# `RandomSearch(replace=false)` and `GridSearch(order=:shuffled)`.
#
# A plan duplicates a trial if it names the trial's candidate at every site the
# trial reached (`_autotune_plan_matches`): it then takes the same branches and
# reaches the same configuration, even where it differs on sites that trial
# never reached. Small spaces are enumerated (a shuffled list of mixed-radix
# indices, filtered against the trials so far, and rebuilt whenever a trial
# discovers a site); large ones are sampled with rejection, where collisions
# are rare. Every step uses only `rng` and the context, so it is the same on
# every MPI rank.
mutable struct AutotuneUnvisited
    built::Bool
    counts::Vector{Int}
    enumerated::Bool
    pending::Vector{Int}
end
AutotuneUnvisited() = AutotuneUnvisited(false, Int[], false, Int[])

# Spaces up to this size (or four times the remaining trials) are enumerated.
const AUTOTUNE_ENUMERATE_MAX = 2^16
# Large spaces: draws per proposal before a duplicate is accepted.
const AUTOTUNE_REJECTION_DRAWS = 64

# The number of configurations of a space, saturating at `typemax(Int)`.
function _autotune_space_size(counts::Vector{Int})
    n = 1
    for c in counts
        n = n > typemax(Int) ÷ c ? typemax(Int) : n * c
    end
    return n
end

# The plan with mixed-radix index `index` (1-based; the first site varies fastest).
function _autotune_decode!(plan::Vector{Int}, counts::Vector{Int}, index::Int)
    i = index - 1
    for s in eachindex(counts)
        plan[s] = i % counts[s] + 1
        i ÷= counts[s]
    end
    return plan
end

# The next unmeasured plan, or `nothing` once every configuration of the known
# sites has been measured.
function _autotune_unvisited!(u::AutotuneUnvisited, ctx::AutotuneSearchContext, rng)
    counts = ctx.space.counts
    history = ctx.history
    plan = zeros(Int, length(counts))
    if !u.built || counts != u.counts
        u.built = true
        u.counts = copy(counts)
        n = _autotune_space_size(counts)
        u.enumerated = n <= max(4 * ctx.trials_left, AUTOTUNE_ENUMERATE_MAX)
        empty!(u.pending)
        if u.enumerated
            for i in 1:n
                _autotune_plan_evaluated(_autotune_decode!(plan, counts, i), history) ||
                    push!(u.pending, i)
            end
            Random.shuffle!(rng, u.pending)
        end
    end
    if u.enumerated
        # A trial since the last proposal may have reached a pending plan's
        # configuration through another plan.
        while !isempty(u.pending)
            _autotune_decode!(plan, counts, pop!(u.pending))
            _autotune_plan_evaluated(plan, history) || return plan
        end
        return nothing
    end
    for _ in 1:AUTOTUNE_REJECTION_DRAWS
        for s in eachindex(counts)
            plan[s] = rand(rng, 1:counts[s])
        end
        _autotune_plan_evaluated(plan, history) || return plan
    end
    return plan
end

# --- Built-in strategies. -----------------------------------------------------

"""
    Dagger.RandomSearch(; replace=false)

Random combinations of the decisions' candidates, drawn from the session's
`rng` (`strategy=:random`, the default). Without replacement, each trial
measures a configuration no earlier trial reached (a decision the benchmark
discovers during a trial is drawn at random as it is reached), and the search
stops once every configuration of the known decisions has been measured. With
`replace=true`, each trial instead draws every decision independently, as the
benchmark reaches it, so a configuration may be measured more than once.
"""
struct RandomSearch <: AutotuneStrategy
    replace::Bool
end
RandomSearch(; replace::Bool=false) = RandomSearch(replace)

autotune_strategy_state(s::RandomSearch, config) = s.replace ? nothing : AutotuneUnvisited()
function autotune_propose(s::RandomSearch, state, ctx::AutotuneSearchContext, rng)
    # With replacement, every site is drawn as the benchmark reaches it.
    s.replace && return AutotuneProposal(Int[])
    plan = _autotune_unvisited!(state::AutotuneUnvisited, ctx, rng)
    return plan === nothing ? nothing : AutotuneProposal(plan)
end
autotune_new_site(::RandomSearch, state, ordinal::Int, n::Int, rng) = rand(rng, 1:n)

"""
    Dagger.GridSearch(; order=:shuffled)

Every combination of the known decisions' candidates, once each
(`strategy=:grid`). Decisions discovered during a trial take their default
candidate until the grid covers them. `order=:shuffled` measures the
combinations in a random order (from the session's `rng`), so that under a
`trials` limit every decision varies; spaces too large to enumerate are
sampled at random without repeats instead. `order=:lexicographic` varies the
first discovered decision fastest, so that later ones keep their defaults
until the earlier ones are exhausted.
"""
struct GridSearch <: AutotuneStrategy
    order::Symbol
    function GridSearch(order::Symbol)
        order in (:shuffled, :lexicographic) ||
            throw(ArgumentError("GridSearch order must be :shuffled or :lexicographic"))
        return new(order)
    end
end
GridSearch(; order::Symbol=:shuffled) = GridSearch(order)

mutable struct GridSearchState
    # The plans already tried (whether or not each site was reached).
    visited::Set{Vector{Int}}
end
autotune_strategy_state(s::GridSearch, config) =
    s.order === :shuffled ? AutotuneUnvisited() : GridSearchState(Set{Vector{Int}}())

function autotune_propose(s::GridSearch, state::AutotuneUnvisited, ctx::AutotuneSearchContext, rng)
    plan = _autotune_unvisited!(state, ctx, rng)
    return plan === nothing ? nothing : AutotuneProposal(plan)
end
function autotune_propose(s::GridSearch, state::GridSearchState, ctx::AutotuneSearchContext, rng)
    counts = ctx.space.counts
    plan = ones(Int, length(counts))
    while true
        plan in state.visited || return AutotuneProposal(plan)
        # Odometer: advance the first site that has another candidate.
        carry = true
        for s in eachindex(plan)
            if plan[s] < counts[s]
                plan[s] += 1
                carry = false
                break
            end
            plan[s] = 1
        end
        carry && return nothing
    end
end
# An inactive branch still consumed the proposed combination. Recording only
# the reached sites would retry that combination forever and starve the branch
# that introduces another axis.
autotune_observe!(::GridSearch, state::GridSearchState, ctx, trial) =
    (push!(state.visited, copy(trial.plan)); nothing)

"""
    Dagger.SuccessiveHalving(; eta=3, min_samples=1)

Spend samples on promising configurations (`strategy=:halving`). Rung 0
measures `floor(trials * (eta - 1) / eta)` distinct configurations (drawn
without replacement) with `min_samples` samples each. Each later rung keeps
the best `ceil(n / eta)` of the previous rung's `n`, ranked by the median of
all their samples so far, and measures them again until each has `eta` times
as many samples. The search ends when one configuration is left; its latest
trial is the finalist, which still needs the margin and confirmation round to
be adopted. Re-measuring a configuration skips its warmups.
"""
struct SuccessiveHalving <: AutotuneStrategy
    eta::Int
    min_samples::Int
    function SuccessiveHalving(eta::Integer, min_samples::Integer)
        eta >= 2 || throw(ArgumentError("SuccessiveHalving needs eta >= 2"))
        min_samples >= 1 || throw(ArgumentError("SuccessiveHalving needs min_samples >= 1"))
        return new(Int(eta), Int(min_samples))
    end
end
SuccessiveHalving(; eta::Integer=3, min_samples::Integer=1) = SuccessiveHalving(eta, min_samples)

mutable struct HalvingState
    unvisited::AutotuneUnvisited
    # Rung 0's size (set at the first proposal) and the current rung.
    n0::Int
    rung::Int
    # One entry per measured configuration: its plan, every sample so far,
    # the highest rung it was measured in, and its latest trial.
    plans::Vector{Vector{Int}}
    samples::Vector{Vector{Float64}}
    level::Vector{Int}
    latest::Vector{Int}
    # The current rung's configurations still to measure, and the
    # configuration (0: a new one) of the proposal awaiting its trial.
    queue::Vector{Int}
    members::Vector{Int}
    pending::Int
end
autotune_strategy_state(::SuccessiveHalving, config) = HalvingState(AutotuneUnvisited(), 0, 0,
    Vector{Int}[], Vector{Float64}[], Int[], Int[], Int[], Int[], -1)
autotune_new_site(::SuccessiveHalving, state, ordinal::Int, n::Int, rng) = rand(rng, 1:n)

# A configuration's cost so far: the median of all its samples, `Inf` once
# any was rejected.
function _autotune_halving_cost(state::HalvingState, c::Int)
    xs = state.samples[c]
    (isempty(xs) || any(!isfinite, xs)) && return Inf
    return Statistics.median(xs)
end

function autotune_propose(s::SuccessiveHalving, state::HalvingState, ctx::AutotuneSearchContext, rng)
    if state.n0 == 0
        state.n0 = max(1, (ctx.config.trials * (s.eta - 1)) ÷ s.eta)
    end
    if state.rung == 0 && length(state.members) < state.n0
        plan = _autotune_unvisited!(state.unvisited, ctx, rng)
        if plan !== nothing
            state.pending = 0
            return AutotuneProposal(plan, s.min_samples)
        end
        # Fewer configurations exist than rung 0 has room for.
    end
    while isempty(state.queue)
        _autotune_halving_promote!(s, state) || return nothing
    end
    c = popfirst!(state.queue)
    state.pending = c
    # Unreached sites (zeros, or sites discovered later) take their default:
    # the trial reaches the same configuration either way.
    plan = Int[i == 0 ? 1 : i for i in state.plans[c]]
    for _ in length(plan)+1:length(ctx.space.counts)
        push!(plan, 1)
    end
    total = s.min_samples * s.eta^state.rung
    return AutotuneProposal(plan, max(1, total - length(state.samples[c])))
end

# Promote the best of the current rung to the next; `false` when the search
# is over (at most one configuration left).
function _autotune_halving_promote!(s::SuccessiveHalving, state::HalvingState)
    members = state.members
    # Stable: ties keep the earlier configuration.
    ranked = sort(members; by=c -> _autotune_halving_cost(state, c))
    keep = cld(length(ranked), s.eta)
    ranked = filter(c -> isfinite(_autotune_halving_cost(state, c)), ranked[1:min(keep, end)])
    length(ranked) <= 1 && return false
    state.rung += 1
    state.members = ranked
    state.queue = copy(ranked)
    return true
end

function autotune_observe!(s::SuccessiveHalving, state::HalvingState, ctx, trial::AutotuneTrial)
    c = state.pending
    state.pending = -1
    c < 0 && return nothing  # the default configuration
    if c == 0
        push!(state.plans, copy(trial.plan))
        push!(state.samples, copy(trial.samples))
        push!(state.level, 0)
        push!(state.latest, length(ctx.history))
        push!(state.members, length(state.plans))
    else
        append!(state.samples[c], trial.samples)
        state.level[c] = state.rung
        state.latest[c] = length(ctx.history)
    end
    return nothing
end

# The configuration measured in the highest rung with the lowest cost so far.
function autotune_finalist(s::SuccessiveHalving, state::HalvingState, ctx)
    best, best_level, best_cost = 0, -1, Inf
    for c in eachindex(state.plans)
        cost = _autotune_halving_cost(state, c)
        isfinite(cost) || continue
        level = state.level[c]
        if level > best_level || (level == best_level && cost < best_cost)
            best, best_level, best_cost = c, level, cost
        end
    end
    return best == 0 ? 0 : state.latest[best]
end

"""
    Dagger.CoordinateDescent(; sweeps=2)

Improve one decision at a time (`strategy=:coordinate`). Starting from the
default configuration, try every other candidate of one coordinate with every
other decision held at the current configuration, and move to the best of
them if it beats the current configuration by the session's `margin`. Each
decision site is a coordinate; so is each axis of a multi-dimensional
`Dagger.autotune_decide` choice. Coordinates the current configuration does not
reach are skipped, and sites discovered on the way join the sweep. The search
ends after `sweeps` sweeps, or after a sweep without a move. The finalist is
the current configuration, so the search adopts nothing unless a move was
made. Cost: about the sum of the candidate counts per sweep, against their
product for a grid.
"""
struct CoordinateDescent <: AutotuneStrategy
    sweeps::Int
    function CoordinateDescent(sweeps::Integer)
        sweeps >= 1 || throw(ArgumentError("CoordinateDescent needs sweeps >= 1"))
        return new(Int(sweeps))
    end
end
CoordinateDescent(; sweeps::Integer=2) = CoordinateDescent(sweeps)

mutable struct CoordinateState
    # The current configuration: its trial and cost.
    incumbent::Int
    cost::Float64
    sweep::Int
    moved::Bool
    # The coordinate being tried (site ordinal and axis; 0 before the first),
    # its candidates' plans, and the best of them measured so far.
    site::Int
    axis::Int
    queue::Vector{Vector{Int}}
    best::Int
    best_cost::Float64
end
autotune_strategy_state(::CoordinateDescent, config) =
    CoordinateState(1, Inf, 1, false, 0, 0, Vector{Int}[], 0, Inf)

# The incumbent's full plan: its trial's realized plan, with defaults for
# unreached sites and for sites discovered since.
function _autotune_coordinate_plan(state::CoordinateState, ctx)
    plan = Int[i == 0 ? 1 : i for i in ctx.history[state.incumbent].plan]
    for _ in length(plan)+1:length(ctx.space.counts)
        push!(plan, 1)
    end
    return plan
end

# Settle the coordinate just tried: move if its best candidate beats the
# incumbent by the margin.
function _autotune_coordinate_settle!(state::CoordinateState, ctx)
    if state.best != 0 && _autotune_beats(state.best_cost, state.cost, ctx.config.margin)
        state.incumbent, state.cost = state.best, state.best_cost
        state.moved = true
    end
    state.best, state.best_cost = 0, Inf
    return
end

function autotune_propose(s::CoordinateDescent, state::CoordinateState, ctx::AutotuneSearchContext, rng)
    if state.site == 0
        state.cost = ctx.history[1].cost
    end
    while true
        while !isempty(state.queue)
            plan = popfirst!(state.queue)
            # A configuration measured before (the incumbent's neighbor
            # along another coordinate, or an unreached branch) is not
            # measured again: its trial stands for it.
            i = findfirst(t -> _autotune_plan_matches(plan, t), ctx.history)
            if i === nothing
                return AutotuneProposal(plan)
            end
            _autotune_coordinate_candidate!(state, i, ctx.history[i].cost)
        end
        state.site == 0 || _autotune_coordinate_settle!(state, ctx)
        _autotune_coordinate_next!(s, state, ctx) || return nothing
    end
end

function _autotune_coordinate_candidate!(state::CoordinateState, trial::Int, cost::Float64)
    if cost < state.best_cost
        state.best, state.best_cost = trial, cost
    end
    return
end

# Advance to the next coordinate the incumbent reaches and fill the queue
# with its candidates; `false` when the search is over.
function _autotune_coordinate_next!(s::CoordinateDescent, state::CoordinateState, ctx)
    space = ctx.space
    observed = ctx.history[state.incumbent].observed
    while true
        site, axis = state.site, state.axis + 1
        if site == 0 || axis > length(space.shapes[site])
            site, axis = site + 1, 1
        end
        if site > length(space.sites)
            # End of a sweep.
            (state.moved && state.sweep < s.sweeps) || return false
            state.sweep += 1
            state.moved = false
            site, axis = 1, 1
        end
        state.site, state.axis = site, axis
        # Coordinates the incumbent does not reach cannot change it.
        (site <= length(observed) && observed[site] != 0) || continue
        shape = space.shapes[site]
        shape[axis] > 1 || continue
        plan = _autotune_coordinate_plan(state, ctx)
        current = CartesianIndices(shape)[plan[site]]
        for v in 1:shape[axis]
            v == current[axis] && continue
            index = Base.setindex(Tuple(current), v, axis)
            candidate = copy(plan)
            candidate[site] = LinearIndices(shape)[index...]
            push!(state.queue, candidate)
        end
        return true
    end
end

function autotune_observe!(s::CoordinateDescent, state::CoordinateState, ctx, trial::AutotuneTrial)
    # Trial 1 is the default (the incumbent); later trials are candidates.
    length(ctx.history) > 1 && _autotune_coordinate_candidate!(state, length(ctx.history), trial.cost)
    return nothing
end

autotune_finalist(::CoordinateDescent, state::CoordinateState, ctx) = state.incumbent

# Strategy names accepted by `strategy=` and the `autotune_config` preference.
_autotune_strategy(s::AutotuneStrategy) = s
function _autotune_strategy(s::Symbol)
    s === :random && return RandomSearch()
    s === :grid && return GridSearch()
    s === :halving && return SuccessiveHalving()
    s === :coordinate && return CoordinateDescent()
    throw(ArgumentError("strategy must be :random, :grid, :halving, :coordinate, or a Dagger.AutotuneStrategy"))
end
_autotune_strategy(s) = throw(ArgumentError("strategy must be :random, :grid, :halving, :coordinate, or a Dagger.AutotuneStrategy"))

# --- Simulation. ----------------------------------------------------------------

"""
    Dagger._autotune_simulate(model; overhead=0.0, rng=Random.Xoshiro(0), kwargs...) -> (result, session)

Run the search and adoption of `Dagger.autotune` against a cost model instead of
a benchmark: fast and deterministic, for testing and comparing strategies.
`model(choose)` returns one evaluation's cost in seconds (`Inf` rejects the
configuration), calling `choose(site::String, n::Int)` (or
`choose(site, shape::Dims)` for a multi-knob site) for each decision and using
the candidate index it returns. Each evaluation advances the session's clock by
its cost plus `overhead`, so `seconds` budgets and deadlines apply as they would
in real time. Keywords are those of `Dagger.autotune` (`rng` included). Nothing
is recorded in the learned choices; `session.history` holds every trial.
"""
function _autotune_simulate(model; overhead::Real=0.0,
        rng::AbstractRNG=Random.Xoshiro(0), kwargs...)
    config = _autotune_config(AUTOTUNE_CONFIG[]; kwargs...)
    root = which(_autotune_simulate, Tuple{Any})
    session = AutotuneSession(root, "", config, rng, false, String[], Dict{String,Int}(),
        Dict{String,Int}(), Dict{String,Int}(), Dict{String,AutotuneValue}(),
        Dict{String,String}(), ReentrantLock())
    session.virtual = true
    no_files = Dict{String,String}()
    choose = (site, shape) -> _autotune_session_choice!(session, String(site), no_files,
        reshape(1:prod(shape), shape), :user)
    evaluate = deadline -> begin
        cost = Float64(model(choose))
        session.total = cost + overhead
        session.clock += cost + overhead
        cost > deadline ? Inf : cost
    end
    result, _ = _autotune_train!(session, evaluate)
    return result, session
end
