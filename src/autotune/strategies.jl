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

# Strategy names accepted by `strategy=` and the `autotune_config` preference.
_autotune_strategy(s::AutotuneStrategy) = s
function _autotune_strategy(s::Symbol)
    s === :random && return RandomSearch()
    s === :grid && return GridSearch()
    throw(ArgumentError("strategy must be :random, :grid, or a Dagger.AutotuneStrategy"))
end
_autotune_strategy(s) = throw(ArgumentError("strategy must be :random, :grid, or a Dagger.AutotuneStrategy"))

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
