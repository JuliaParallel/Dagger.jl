# The autotuning API is public but unexported: use it as `Dagger.autotune`,
# `Dagger.autotune!`, `Dagger.AutotuneResult`, etc.
import Statistics

"""Throw from a benchmark to reject its current configuration with infinite cost."""
struct AutotuneFailure <: Exception end
Base.showerror(io::IO, ::AutotuneFailure) = print(io, "autotuning configuration rejected")

"""
    AutotuneRankError(msg)

Thrown on every rank, with the same message, when autotuning under SPMD (MPI)
execution cannot continue uniformly: the ranks disagreed (a different
configuration or `Dagger.autotune!` flag, or diverging decisions), or some but not
all ranks failed with an ordinary error. The session ends without adopting
anything. Dagger's SPMD state may no longer be consistent across ranks
afterwards, so applications should treat it as fatal.
"""
struct AutotuneRankError <: Exception
    msg::String
end
Base.showerror(io::IO, err::AutotuneRankError) = print(io, "AutotuneRankError: ", err.msg)

# Collective hooks for SPMD accelerations (MPI), declared here so that every
# backend extension adds methods to the same generics (AGENTS.md lesson 17).
# The defaults describe a single participant, so the autotuner's SPMD protocol
# reduces to local operations. They are only called from the main task, at
# points every rank reaches in the same order (see `_autotune_on_main_task`).
"Rank of this process among the acceleration's SPMD peers."
autotune_rank(::Acceleration) = 0
# `wait` is the shortest time (in seconds) a rank must be willing to wait for
# its peers before calling the collective a hang: evaluations make peers wait
# for each other's benchmark, so the bound must scale with the application.
"Gather one value per rank to rank 0: a vector in rank order there, `nothing` elsewhere."
autotune_gather(::Acceleration, value, wait::Float64=0.0) = Any[value]
"Broadcast rank 0's `value` to every rank (others pass anything) and return it."
autotune_bcast(::Acceleration, value, wait::Float64=0.0) = value
"End the whole SPMD job after a non-uniform failure (opt-in, `mpi_abort=true`)."
autotune_abort(::Acceleration) = nothing

# Under SPMD (`uniform_execution()`), every rank runs the same program and
# makes its autotuning decisions on its own, so a decision may only differ
# from the default where every rank is guaranteed to reach it, in the same
# order: on the root task, outside any Dagger task. That is the rule
# `take_ref_id!` already applies to allocations. A Dagger task body runs on its
# owner rank only, and Julia child tasks interleave differently on each rank,
# so their decisions return defaults, and communicate nothing.
@inline _autotune_on_main_task() = current_task() === Base.roottask && !in_task()

# A benchmark that fetches a Dagger task receives that task's `AutotuneFailure`
# wrapped in `DTaskFailedException` (whose `ex` may be a captured/remote
# exception), and Julia tasks and `@sync` add `TaskFailedException` and
# `CompositeException` around that. Look through all of them:
# `Sch.unwrap_nested_exception` removes the single-exception wrappers, and a
# composite rejects only when every member does, since an ordinary error must
# still propagate.
_autotune_is_failure(err) = _autotune_is_unwrapped_failure(Sch.unwrap_nested_exception(err))
_autotune_is_unwrapped_failure(::AutotuneFailure) = true
_autotune_is_unwrapped_failure(err::CompositeException) =
    !isempty(err.exceptions) && all(_autotune_is_failure, err.exceptions)
_autotune_is_unwrapped_failure(err) = false

# Replay asks for the block-size candidates on every `AutoBlocks` allocation.
# They depend only on the configuration, the dimensions and the processor
# count, so each list is built once. Every configuration owns its cache, so
# changing the configuration discards stale lists; the processor count is part
# of the key. Callers must not mutate a returned list.
struct AutotuneBlockCache
    lock::ReentrantLock
    lists::Dict{Tuple{Int,Tuple{Vararg{Int}}},Vector}
end
AutotuneBlockCache() = AutotuneBlockCache(ReentrantLock(), Dict{Tuple{Int,Tuple{Vararg{Int}}},Vector}())
const AUTOTUNE_MAX_BLOCK_LISTS = 256

"""
    Dagger.AutotuneStrategy

Supertype of `Dagger.autotune` search strategies: see `Dagger.RandomSearch`,
`Dagger.GridSearch`, and "Search strategies" in the manual for the protocol
(`Dagger.autotune_propose` and friends, in src/autotune/strategies.jl).
"""
abstract type AutotuneStrategy end

include("autotune/layouts.jl")

struct AutotuneConfig
    # Read only while training, so an abstract field costs nothing in replay.
    strategy::AutotuneStrategy
    trials::Int
    samples::Int
    warmup::Int
    seconds::Float64
    # Concrete storage: a `Vector{Tuple{Vararg{Int}}}` made every candidate
    # loop dispatch dynamically on the abstract tuple type.
    block_sizes::Vector{Vector{Int}}
    block_scales::Vector{Float64}
    assignments::Vector{Symbol}
    margin::Float64
    confirm_samples::Int
    confirm_max_samples::Int
    confirm_confidence::Float64
    max_tiles_per_proc::Int
    min_tile_elements::Int
    deadline_factor::Float64
    compile_allowance::Float64
    # Layouts (see autotune/layouts.jl): an upper bound on automatic block
    # sizes (0: none), a block-size candidate generator replacing
    # `block_sizes`/`block_scales` (`nothing`: built from them), and user
    # placements tuned alongside `assignments`, with the combined list the
    # `:assignment` decision chooses from when there are any.
    max_tile_elements::Int
    block_candidates::Union{Nothing,AutotuneBlockCandidates}
    placements::Vector{AutotunePlacement}
    assignment_choices::Vector{Union{Symbol,AutotunePlacement}}
    block_cache::AutotuneBlockCache
end
include("autotune/strategies.jl")
const AUTOTUNE_CONFIG = Ref(AutotuneConfig(RandomSearch(), 32, 3, 1, Inf,
    Vector{Int}[], [0.5, 1.0, 2.0],
    [:arbitrary, :cyclicrow, :cycliccol, :blockrow, :blockcol], 0.05, 5, 30, 0.95, 64, 16384,
    10.0, 10.0, 0, nothing, AutotunePlacement[], Union{Symbol,AutotunePlacement}[],
    AutotuneBlockCache()))
const AUTOTUNE_ENABLED = Threads.Atomic{Bool}(false)
const AUTOTUNE_SESSIONS = Threads.Atomic{Int}(0)
const AUTOTUNE_LOCK = ReentrantLock()

# A built-in decision's value, recorded with its choice: replayed by value.
const AutotuneValue = Union{Nothing,Symbol,Tuple{Vararg{Int}},AutotunePlacement}
struct AutotuneChoice
    index::Int
    value::AutotuneValue
    cost::Float64
    files::Dict{String,String}
end
const AUTOTUNE_CHOICES = Dict{String,AutotuneChoice}()
const AUTOTUNE_FILE_HASHES = Dict{String,Tuple{Float64,Int64,String}}()
const AUTOTUNE_DIRTY = Ref(false)
# Saved choices are restored on first use, not in `__init__`: see
# `_autotune_ensure_restored!`.
const AUTOTUNE_RESTORED = Threads.Atomic{Bool}(false)
# Whether this process has warned about saved choices that failed validation.
const AUTOTUNE_INVALID_WARNED = Threads.Atomic{Bool}(false)
const AUTOTUNE_ATEXIT = Threads.Atomic{Bool}(false)
# Identity of the running Dagger code; see `_autotune_code_id`.
const AUTOTUNE_CODE_ID = Ref{Union{Nothing,String}}(nothing)
const AUTOTUNE_CODE_ID_READY = Threads.Atomic{Bool}(false)

# Version of the saved-data format, including the content of decision keys.
# 2: the processor set is a digest in a cached environment prefix.
# 3: portable frame names (no absolute paths or file hashes in keys); `files`
#    maps portable names to content hashes, and `paths` holds location hints.
const AUTOTUNE_DATA_VERSION = 3

# `contexts` maps (environment, kind, context) to the keys of every prefix. For
# built-in kinds the context is the dimensions tuple itself; for `:user`
# decisions it is the printed key and candidates (never the caller's object,
# which may be mutable).
struct AutotuneTrace
    prefixes::Vector{String}
    files::Dict{String,String}
    found_root::Bool
    contexts::Dict{Tuple{String,Symbol,Any},Vector{String}}
end
const AutotuneIP = Union{Ptr{Cvoid},Base.InterpreterIP}
const AUTOTUNE_TRACES = Dict{Tuple{Union{Nothing,Method},Vector{AutotuneIP}},AutotuneTrace}()
const AUTOTUNE_MAX_TRACES = 1024
# Environment prefix of every key (code, Julia, CPU, backend, processors) per
# scheduler compatible-processor cache entry: see `_autotune_environment`.
const AUTOTUNE_ENVIRONMENTS = IdDict{Sch.CompatEntry,String}()
const AUTOTUNE_MAX_ENVIRONMENTS = 64

mutable struct AutotuneSession
    root::Method
    # `root`'s source file, absolute when it exists. Computed once per session:
    # decisions run inside timed trials, so they must not stat it each time.
    rootfile::String
    config::AutotuneConfig
    rng::AbstractRNG
    explore::Bool
    sites::Vector{String}
    counts::Dict{String,Int}
    plan::Dict{String,Int}
    observed::Dict{String,Int}
    values::Dict{String,AutotuneValue}
    files::Dict{String,String}
    lock::ReentrantLock
    # SPMD (uniform) sessions: every rank runs the same search, and each
    # evaluation ends with a collective outcome. See `_autotune_evaluate_uniform`.
    uniform::Bool
    accel::Acceleration
    abort::Bool
    started::UInt64
    # Number of the last collective, to detect a rank that skipped one.
    seq::Int
    # The session clock and the evaluation's wall time (setup to teardown), as
    # agreed by every rank at the last outcome. The search reads these, never
    # rank-local clocks, so that every rank takes the same branches.
    clock::Float64
    total::Float64
    # Main-task decisions in the current evaluation, and a digest of their
    # sites and choices: compared across ranks at the outcome.
    decisions::Int
    digest::UInt64
    # A divergence found by the start barrier, reported at the outcome.
    divergence::String
    # How long an evaluation's collectives wait for slow peers before calling
    # it a hang: `wait_factor` times `default_total`, the default
    # configuration's first evaluation (slowest rank, setup to teardown; `NaN`
    # until measured). See `_autotune_collective_wait`.
    wait_factor::Float64
    default_total::Float64
    # The search (see autotune/strategies.jl): the strategy's state, each
    # site's ordinal (its index in `sites`), kind and shape, every trial so
    # far, and the number of evaluations run.
    strategy_state::Any
    ordinals::Dict{String,Int}
    kinds::Vector{Symbol}
    shapes::Vector{Dims}
    history::Vector{AutotuneTrial}
    evaluations::Int
    # A simulated session (`_autotune_simulate`): its evaluations advance
    # `clock` instead of taking real time.
    virtual::Bool
    # Under SPMD, a failure of a strategy that runs on rank 0 only, reported
    # to every rank at the next strategy call (see `_autotune_strategy_call`).
    strategy_error::Any
end
AutotuneSession(root, rootfile, config, rng, explore, sites, counts, plan, observed, values, files, lock) =
    AutotuneSession(root, rootfile, config, rng, explore, sites, counts, plan, observed, values,
        files, lock, false, current_acceleration(), false, time_ns(), 0, 0.0, 0.0, 0, UInt64(0), "",
        AUTOTUNE_MPI_WAIT_FACTOR, NaN)
AutotuneSession(root, rootfile, config, rng, explore, sites, counts, plan, observed, values,
        files, lock, uniform, accel, abort, started, seq, clock, total, decisions, digest,
        divergence, wait_factor, default_total) =
    AutotuneSession(root, rootfile, config, rng, explore, sites, counts, plan, observed, values,
        files, lock, uniform, accel, abort, started, seq, clock, total, decisions, digest,
        divergence, wait_factor, default_total, nothing, Dict{String,Int}(), Symbol[], Dims[],
        AutotuneTrial[], 0, false, nothing)
# The default `mpi_wait_factor`: twice the default `deadline_factor`. Under MPI
# a configuration past its deadline still runs to completion (there is no
# cancellation), and its peers wait for it in the outcome collective; this
# leaves room for candidates up to twice the deadline before the wait is
# called a hang, while still bounding it.
const AUTOTUNE_MPI_WAIT_FACTOR = 20.0
const AUTOTUNE_SESSION = ScopedValue{Union{Nothing,AutotuneSession}}(nothing)
# The global gate keeps the disabled allocation path free of TLS, traces and
# candidate construction. Other tasks do not explore an unrelated session.
@inline _autotune_active() = AUTOTUNE_ENABLED[] || AUTOTUNE_SESSIONS[] > 0

"""
    autotune!(enabled::Bool)

Enable learned choices in normal application execution. This only exploits;
unknown call paths retain their defaults. `false` restores normal heuristics.
Does not affect an explicit `Dagger.autotune` session.

Under SPMD (MPI) execution this is collective: every rank must call it at the
same point of the program, on its main task, with the same `enabled`, or every
rank throws an [`Dagger.AutotuneRankError`](@ref). The first `Dagger.autotune!(true)` restores
rank 0's saved choices on every rank (other ranks need no preferences file),
keeping only the entries every rank can validate.
"""
function autotune!(enabled::Bool)
    accel = current_acceleration()
    if uniform_execution(accel)
        _autotune_enable_uniform!(accel, enabled)
    else
        AUTOTUNE_UNIFORM_REPLAY[] = false
        enabled && _autotune_ensure_restored!()
    end
    AUTOTUNE_ENABLED[] = enabled
    return enabled
end

# Replay under SPMD is a local lookup on every rank (no messages per decision),
# so it is only correct while every rank holds the same table and facts: set
# by the collective `autotune!(true)`, and required by replayed decisions.
const AUTOTUNE_UNIFORM_REPLAY = Threads.Atomic{Bool}(false)
# Whether a collective `autotune!(true)` has restored saved choices yet.
const AUTOTUNE_UNIFORM_RESTORED = Threads.Atomic{Bool}(false)
# This process's SPMD rank, recorded at every collective entry point.
const AUTOTUNE_SPMD_RANK = Threads.Atomic{Int}(-1)

function _autotune_enable_uniform!(accel, enabled::Bool)
    if !_autotune_on_main_task()
        throw(ArgumentError("under SPMD (MPI) execution, autotune! must be called on the main task, outside any Dagger task"))
    end
    AUTOTUNE_SPMD_RANK[] = autotune_rank(accel)
    gathered = autotune_gather(accel, (enabled, _autotune_local_facts()))
    verdict = nothing
    if autotune_rank(accel) == 0
        differ = [r - 1 for (r, g) in enumerate(gathered) if g[1] != enabled]
        msg = isempty(differ) ? "" :
            "autotune!($enabled) on rank 0 but autotune!($(!enabled)) on rank(s) $(join(differ, ", ")); it is collective"
        # Only rank 0 reads saved choices: other ranks may not even have
        # them (a node-local environment). Every rank validates them below.
        restore = isempty(msg) && enabled && !AUTOTUNE_UNIFORM_RESTORED[]
        data = restore ? _autotune_saved_preference() : nothing
        verdict = (msg, [g[2] for g in gathered], restore, data)
    end
    msg, facts, restore, data = autotune_bcast(accel, verdict)
    isempty(msg) || throw(AutotuneRankError(msg::String))
    _autotune_set_facts!(accel, facts)
    if restore
        AUTOTUNE_UNIFORM_RESTORED[] = true
        _autotune_restore_uniform!(accel, data)
    end
    AUTOTUNE_UNIFORM_REPLAY[] = enabled
    return
end

# The saved choices to restore, or `nothing` when restore is disabled or the
# preference cannot be read.
function _autotune_saved_preference()
    try
        Preferences.load_preference(@__MODULE__, "autotune_restore", true) || return nothing
        return Preferences.load_preference(@__MODULE__, "autotune_data", nothing)
    catch err
        @warn "Could not restore autotuning preferences" exception=(err, catch_backtrace())
        return nothing
    end
end

# Restore rank 0's saved choices on every rank. Each rank validates every
# entry against its own sources (by portable name: paths may differ between
# ranks), and only entries valid on every rank are restored, so that replay
# tables stay identical. As in a single process, choices learned in this
# process take precedence (they are identical on every rank too).
function _autotune_restore_uniform!(accel, data)
    parsed = @lock AUTOTUNE_LOCK _autotune_parse_data(data)
    gathered = autotune_gather(accel, sort!(collect(keys(parsed))))
    common = nothing
    if autotune_rank(accel) == 0
        common = gathered[1]
        for valid in Iterators.drop(gathered, 1)
            common = intersect(common, valid)
        end
    end
    common = autotune_bcast(accel, common)
    @lock AUTOTUNE_LOCK for site in common
        haskey(AUTOTUNE_CHOICES, site) && continue
        AUTOTUNE_CHOICES[site] = parsed[site]
    end
    return
end

function _autotune_config(base::AutotuneConfig; strategy=base.strategy,
        trials=base.trials, samples=base.samples, warmup=base.warmup,
        seconds=base.seconds, block_sizes=base.block_sizes,
        block_scales=base.block_scales, assignments=base.assignments,
        margin=base.margin, confirm_samples=base.confirm_samples,
        confirm_max_samples=base.confirm_max_samples, confirm_confidence=base.confirm_confidence,
        max_tiles_per_proc=base.max_tiles_per_proc, min_tile_elements=base.min_tile_elements,
        deadline_factor=base.deadline_factor, compile_allowance=base.compile_allowance,
        max_tile_elements=base.max_tile_elements, block_candidates=base.block_candidates,
        placements=base.placements)
    sizes = Vector{Int}[collect(Int, s) for s in block_sizes]
    scales = Float64[block_scales...]
    assigns = Symbol[assignments...]
    block_candidates === nothing || block_candidates isa AutotuneBlockCandidates ||
        throw(ArgumentError("block_candidates must be a Dagger.AutotuneBlockCandidates or nothing"))
    all(p -> p isa AutotunePlacement, placements) ||
        throw(ArgumentError("placements must be Dagger.AutotunePlacement objects"))
    return _autotune_make_config(_autotune_strategy(strategy), trials, samples, warmup,
        seconds, sizes, scales, assigns, margin, confirm_samples, confirm_max_samples,
        confirm_confidence, max_tiles_per_proc, min_tile_elements, deadline_factor,
        compile_allowance, max_tile_elements, block_candidates,
        AutotunePlacement[placements...])
end
# Validate and build a configuration. Positional, and not specialized on the
# strategy's type: the `autotune_config` preference is applied in `__init__`
# through this one call, which the precompile workload compiles, whatever
# strategy the preference names (a keyword call would compile again for each
# strategy type).
function _autotune_make_config(@nospecialize(strategy::AutotuneStrategy), trials, samples,
        warmup, seconds, sizes::Vector{Vector{Int}}, scales::Vector{Float64},
        assigns::Vector{Symbol}, margin, confirm_samples, confirm_max_samples,
        confirm_confidence, max_tiles_per_proc, min_tile_elements, deadline_factor,
        compile_allowance, max_tile_elements,
        # Declared, not `Any`: an untyped argument would make the constructor
        # call below dispatch dynamically and compile per strategy type.
        @nospecialize(block_candidates::Union{Nothing,AutotuneBlockCandidates}),
        placements::Vector{AutotunePlacement})
    trials > 0 || throw(ArgumentError("trials must be positive"))
    samples > 0 || throw(ArgumentError("samples must be positive"))
    warmup >= 0 || throw(ArgumentError("warmup must be nonnegative"))
    seconds > 0 || throw(ArgumentError("seconds must be positive"))
    0 <= margin < 1 || throw(ArgumentError("margin must be in [0, 1)"))
    confirm_samples >= 0 || throw(ArgumentError("confirm_samples must be nonnegative"))
    0.5 <= confirm_confidence < 1 || throw(ArgumentError("confirm_confidence must be in [0.5, 1)"))
    confirm_max_samples <= AUTOTUNE_CONFIRM_MAX ||
        throw(ArgumentError("confirm_max_samples must be at most $AUTOTUNE_CONFIRM_MAX"))
    if confirm_samples > 0
        confirm_max_samples >= confirm_samples ||
            throw(ArgumentError("confirm_max_samples must be at least confirm_samples"))
        # Every pair a win must be able to resolve the round by the cap.
        _autotune_confirm_resolvable(confirm_max_samples, confirm_confidence) ||
            throw(ArgumentError("confirm_max_samples=$confirm_max_samples is too few to reach confirm_confidence=$confirm_confidence"))
    end
    max_tiles_per_proc > 0 || throw(ArgumentError("max_tiles_per_proc must be positive"))
    min_tile_elements >= 0 || throw(ArgumentError("min_tile_elements must be nonnegative"))
    max_tile_elements == 0 || max_tile_elements >= max(1, min_tile_elements) ||
        throw(ArgumentError("max_tile_elements must be 0 (no bound) or at least min_tile_elements"))
    deadline_factor > 0 || throw(ArgumentError("deadline_factor must be positive (Inf disables it)"))
    compile_allowance >= 0 || throw(ArgumentError("compile_allowance must be nonnegative"))
    all(s -> all(>(0), s), sizes) || throw(ArgumentError("block sizes must be positive"))
    all(s -> isfinite(s) && s > 0, scales) || throw(ArgumentError("block scales must be finite and positive"))
    !isempty(assigns) && first(assigns) == :arbitrary ||
        throw(ArgumentError("assignments must start with :arbitrary (the fallback)"))
    all(a -> a in AUTOTUNE_BUILTIN_PLACEMENTS, assigns) ||
        throw(ArgumentError("unsupported assignment"))
    assigns = unique(assigns)
    # User placements are saved by name, so names must identify them.
    names = String[autotune_placement_name(p)::String for p in placements]
    allunique(names) || throw(ArgumentError("placements must have distinct names"))
    any(n -> Symbol(n) in AUTOTUNE_BUILTIN_PLACEMENTS, names) &&
        throw(ArgumentError("a placement may not be named like a built-in assignment"))
    choices = isempty(placements) ? Union{Symbol,AutotunePlacement}[] :
        Union{Symbol,AutotunePlacement}[assigns; placements]
    return AutotuneConfig(strategy, trials, samples, warmup, Float64(seconds),
        unique(sizes), unique(scales), assigns, Float64(margin),
        Int(confirm_samples), Int(confirm_max_samples), Float64(confirm_confidence),
        Int(max_tiles_per_proc), Int(min_tile_elements),
        Float64(deadline_factor), Float64(compile_allowance), Int(max_tile_elements),
        block_candidates, placements, choices, AutotuneBlockCache())
end

"""
    autotune_configure!(; kwargs...)

Set process-wide defaults for later `Dagger.autotune` sessions and for replay. Accepts
the configuration keywords of `Dagger.autotune` (`strategy`, `trials`, `samples`,
`warmup`, `seconds`, `block_sizes`, `block_scales`, `assignments`, `margin`,
`confirm_samples`, `confirm_max_samples`, `confirm_confidence`,
`max_tiles_per_proc`, `min_tile_elements`, `max_tile_elements`,
`block_candidates`, `placements`,
`deadline_factor`, `compile_allowance`), but not the per-session `rng`, `setup`
or `teardown`.
Unspecified keywords keep their current values.
"""
function autotune_configure!(; kwargs...)
    lock(AUTOTUNE_LOCK) do
        AUTOTUNE_CONFIG[] = _autotune_config(AUTOTUNE_CONFIG[]; kwargs...)
    end
    return nothing
end

_autotune_digest(x) = bytes2hex(SHA.sha256(x))

"""
    _autotune_code_id() -> Union{String,Nothing}

Identity of the running Dagger code, recorded with saved choices: the package
version plus, for a registered or `add`ed install, the `git-tree-sha1` of
Dagger's entry in the manifest that provides it. A `develop`ed checkout has no
tree hash, so its local edits do not invalidate saved choices. Computed on
first use rather than in `__init__`, and never from the source tree, which may
be absent (relocated depot, container image, PackageCompiler app). Never
throws: `nothing` means the identity is unknown, which disables persistence
while leaving in-process tuning working.
"""
function _autotune_code_id()
    AUTOTUNE_CODE_ID_READY[] && return AUTOTUNE_CODE_ID[]
    @lock AUTOTUNE_LOCK begin
        if !AUTOTUNE_CODE_ID_READY[]
            AUTOTUNE_CODE_ID[] = try
                _autotune_compute_code_id()
            catch err
                @warn "Could not identify Dagger's version; autotuning choices will not be saved or restored" exception=(err, catch_backtrace())
                nothing
            end
            AUTOTUNE_CODE_ID_READY[] = true
        end
    end
    return AUTOTUNE_CODE_ID[]
end
function _autotune_compute_code_id()
    version = pkgversion(@__MODULE__)
    tree = _autotune_tree_hash()
    version === nothing && tree === nothing && return nothing
    id = "Dagger"
    version === nothing || (id *= "@" * string(version))
    tree === nothing || (id *= "+tree." * tree)
    return id
end
# Reads the manifests with Base's loader internals (no Pkg): the first
# environment in the load path that provides Dagger is the one it was loaded
# from. Returns `nothing` for a `develop`ed path or a checkout that is itself
# the active project, neither of which records a tree hash.
function _autotune_tree_hash()
    uuid = string(Base.PkgId(@__MODULE__).uuid)
    for env in Base.load_path()
        project = Base.env_project_file(env)
        project isa String || continue
        get(Base.parsed_toml(project), "uuid", nothing) == uuid && return nothing
        manifest = Base.project_file_manifest_path(project)
        manifest === nothing && continue
        entries = get(Base.get_deps(Base.parsed_toml(manifest)), "Dagger", nothing)
        entries isa AbstractVector || continue
        for entry in entries
            entry isa AbstractDict && get(entry, "uuid", nothing) == uuid || continue
            tree = get(entry, "git-tree-sha1", nothing)
            return tree isa String ? tree : nothing
        end
    end
    return nothing
end
# Caller holds `AUTOTUNE_LOCK`.
function _autotune_file_hash(file::String)
    info = stat(file)
    previous = get(AUTOTUNE_FILE_HASHES, file, nothing)
    if previous !== nothing && previous[1] == info.mtime && previous[2] == info.size
        return previous[3]
    end
    digest = isfile(file) ? _autotune_digest(read(file)) : ""
    AUTOTUNE_FILE_HASHES[file] = (info.mtime, info.size, digest)
    return digest
end

# A path is a stack sampled at a decision, not a task ID or an iteration
# count. Repeated loop iterations therefore intern the same site. Keys are
# returned for every prefix of the stack, from the innermost frame alone to the
# whole stack. Replay must try every prefix because the trained entry function
# can now be called from any application wrapper; it tries the longest first,
# because the longest trained prefix is the most specific (a chain trained as a
# whole wins over one of its algorithms trained alone).
#
# Only cache lookups run under `AUTOTUNE_LOCK`; tracing, fingerprinting and
# hashing run outside it, so concurrent replayed allocations do not serialize.
function _autotune_path_keys(kind, context, choices, session)
    # Only a session can make choices worth saving at exit.
    session === nothing || _autotune_register_atexit!()
    # Resolving stack frames on every allocation costs milliseconds on short
    # GPU workloads. Raw return addresses are only an in-process cache key;
    # persistent identity still uses source and callsite fingerprints.
    trace_key = (session === nothing ? nothing : session.root, backtrace())
    accel = current_acceleration()
    entry = Sch.compat_entry(accel, get_compute_scope(), procs(Sch.eager_context()))
    # Mutable user objects must not become cache keys; print them instead.
    context_key = kind === :user ? string(repr(context), ':', repr(choices)) : context
    local trace, env, keys
    lock(AUTOTUNE_LOCK)
    try
        trace = get(AUTOTUNE_TRACES, trace_key, nothing)
        env = get(AUTOTUNE_ENVIRONMENTS, entry, nothing)
        keys = trace === nothing || env === nothing ? nothing :
            get(trace.contexts, (env, kind, context_key), nothing)
    finally
        unlock(AUTOTUNE_LOCK)
    end
    keys === nothing || return keys, trace.files, trace.found_root
    if env === nothing
        env = _autotune_environment(accel, entry)
    end
    if trace === nothing
        trace = _autotune_resolve_trace(trace_key[2], session)
    end
    context_id = string(env, ':', kind, ':', repr(context), ':',
        kind === :user ? repr(choices) * ":" : "")
    keys = [_autotune_digest(context_id * prefix) for prefix in trace.prefixes]
    lock(AUTOTUNE_LOCK)
    try
        if !haskey(AUTOTUNE_ENVIRONMENTS, entry)
            length(AUTOTUNE_ENVIRONMENTS) >= AUTOTUNE_MAX_ENVIRONMENTS && empty!(AUTOTUNE_ENVIRONMENTS)
            AUTOTUNE_ENVIRONMENTS[entry] = env
        end
        # Another task may have resolved the same stack meanwhile; keep one.
        # (No `get!` closure: it would box the reassigned `trace`.)
        existing = get(AUTOTUNE_TRACES, trace_key, nothing)
        if existing === nothing
            length(AUTOTUNE_TRACES) >= AUTOTUNE_MAX_TRACES && empty!(AUTOTUNE_TRACES)
            AUTOTUNE_TRACES[trace_key] = trace
        else
            trace = existing
        end
        # Dynamic dimensions/candidate collections must not grow a cache forever.
        length(trace.contexts) >= 64 && empty!(trace.contexts)
        trace.contexts[(env, kind, context_key)] = keys
    finally
        unlock(AUTOTUNE_LOCK)
    end
    return keys, trace.files, trace.found_root
end

# The machine-dependent prefix of a decision key. It depends on the compute
# scope (task-local) and on the processor set, which changes when workers or
# processor callbacks are added or removed. `Sch.compat_entry` already tracks
# exactly that: it returns the same entry while the acceleration, the scope and
# the context's processors are unchanged, and a new one after any of them or a
# processor callback changes. Caching per entry therefore invalidates whenever
# the processor fingerprint could change.
function _autotune_environment(accel, entry::Sch.CompatEntry)
    ps = sort!([string(p) for p in entry.compat])
    return string(something(_autotune_code_id(), ""), ':', VERSION, ':', _autotune_facts(accel),
        ':', typeof(accel), ':', _autotune_digest(join(ps, ',')))
end

# The hardware a choice was learned on. One process describes itself; under
# SPMD, rank 0 alone would describe only its own node, so every rank's facts
# are gathered at each collective entry point (a session's start and
# `autotune!`) and the whole vector, in rank order, is the environment. The
# processor digest above already covers every rank's processors. Add device
# names here when they participate in decisions: they are gathered the same way.
_autotune_local_facts() = String[string(Sys.ARCH), Sys.CPU_NAME]
# `(accel, facts)` from the last collective entry point.
const AUTOTUNE_RANK_FACTS = Ref{Any}(nothing)
function _autotune_facts(accel)
    if uniform_execution(accel)
        gathered = AUTOTUNE_RANK_FACTS[]
        gathered !== nothing && gathered[1] == accel && return gathered[2]::String
    end
    return join(_autotune_local_facts(), ':')
end
function _autotune_set_facts!(accel, all_facts)
    facts = join((join(f, ':') for f in all_facts), ',')
    previous = AUTOTUNE_RANK_FACTS[]
    previous !== nothing && previous[1] == accel && previous[2] == facts && return
    @lock AUTOTUNE_LOCK begin
        AUTOTUNE_RANK_FACTS[] = (accel, facts)
        # Environment prefixes cached under the previous facts are stale.
        empty!(AUTOTUNE_ENVIRONMENTS)
    end
    return
end

# Whether an (inlined, so module-less) frame's file is one of Base's sources.
# Stack frames name those with relative "./" paths, but they give every other
# relative source name the same prefix: `./REPL[1]` for code entered at the
# REPL, `./none` for `-e`, or an `include_string` name. Those are user frames.
const AUTOTUNE_BASE_FILES = Dict{String,Bool}()
function _autotune_base_file(file::String)
    startswith(file, "./") || return false
    return @lock AUTOTUNE_LOCK begin
        known = get(AUTOTUNE_BASE_FILES, file, nothing)
        if known === nothing
            base = joinpath(Sys.BINDIR, Base.DATAROOTDIR, "julia", "base")
            known = if isdir(base)
                isfile(joinpath(base, file))
            else
                # Without Base's sources, recognize the names Julia gives to
                # code entered interactively instead.
                !(file == "./none" || startswith(file, "./REPL["))
            end
            length(AUTOTUNE_BASE_FILES) >= 1024 && empty!(AUTOTUNE_BASE_FILES)
            AUTOTUNE_BASE_FILES[file] = known
        end
        known
    end
end

# Decision keys must be identical wherever the same program runs: on every
# MPI rank (which compute their keys independently and must agree), and after
# the application or a depot moves. So a frame's identity is its *portable*
# source name, function and line, never an absolute path or a file's contents:
#
# - a file inside a named project (a package, or an application with a named
#   `Project.toml`) is `"<name>/<path relative to the project>"`;
# - otherwise, a file under the directory of the running script
#   (`PROGRAM_FILE`) is `"@program/<relative path>"`;
# - otherwise its base name, `"@file/<name>"` (also for source-less frames such
#   as `REPL[1]`).
#
# Content hashes remain a validity check on saved choices (keyed by these
# names), not part of the identity. The module is deliberately absent: inlined
# frames have none, and the same source must have the same identity whether it
# was inlined or not. The package name in the path stands in for it.
#
# Caches, each guarded by `AUTOTUNE_LOCK`: a file's portable name, the local
# file behind every portable name seen in this process, and the named project
# root (if any) enclosing a directory.
const AUTOTUNE_PORTABLE_NAMES = Dict{String,String}()
const AUTOTUNE_LOCAL_FILES = Dict{String,String}()
const AUTOTUNE_PROJECT_ROOTS = Dict{String,Union{Nothing,Tuple{String,String}}}()
const AUTOTUNE_MAX_FILE_CACHE = 4096

# The nearest enclosing directory with a named project file. Caller holds
# `AUTOTUNE_LOCK`.
function _autotune_project_root(dir::String)
    cached = get(AUTOTUNE_PROJECT_ROOTS, dir, false)
    cached === false || return cached
    root = nothing
    for name in Base.project_names
        project = joinpath(dir, name)
        isfile(project) || continue
        pkg = try
            get(Base.parsed_toml(project), "name", nothing)
        catch
            nothing
        end
        if pkg isa String && !isempty(pkg)
            root = (dir, pkg)
            break
        end
    end
    if root === nothing
        parent = dirname(dir)
        root = parent == dir ? nothing : _autotune_project_root(parent)
    end
    length(AUTOTUNE_PROJECT_ROOTS) >= AUTOTUNE_MAX_FILE_CACHE && empty!(AUTOTUNE_PROJECT_ROOTS)
    AUTOTUNE_PROJECT_ROOTS[dir] = root
    return root
end
_autotune_relpath(file, dir) = join(splitpath(relpath(file, dir)), '/')
_autotune_under(file, dir) = startswith(file, rstrip(dir, '/') * '/')
function _autotune_program_dir()
    isempty(PROGRAM_FILE) && return nothing
    path = abspath(PROGRAM_FILE)
    return isfile(path) ? dirname(path) : nothing
end

# `file` is the absolute path of an existing file, or a frame's raw name for a
# source-less one. Caller holds `AUTOTUNE_LOCK`.
function _autotune_portable_name(file::String)
    name = get(AUTOTUNE_PORTABLE_NAMES, file, nothing)
    name === nothing || return name
    if isabspath(file) && isfile(file)
        root = _autotune_project_root(dirname(file))
        program = _autotune_program_dir()
        name = if root !== nothing
            string(root[2], '/', _autotune_relpath(file, root[1]))
        elseif program !== nothing && _autotune_under(file, program)
            string("@program/", _autotune_relpath(file, program))
        else
            string("@file/", basename(file))
        end
        if length(AUTOTUNE_LOCAL_FILES) >= AUTOTUNE_MAX_FILE_CACHE
            empty!(AUTOTUNE_LOCAL_FILES)
        end
        AUTOTUNE_LOCAL_FILES[name] = file
    else
        name = string("@file/", basename(file))
    end
    length(AUTOTUNE_PORTABLE_NAMES) >= AUTOTUNE_MAX_FILE_CACHE && empty!(AUTOTUNE_PORTABLE_NAMES)
    AUTOTUNE_PORTABLE_NAMES[file] = name
    return name
end

# The local file behind a portable name in a saved choice, for validation, or
# `nothing` when it cannot be found. `hint` is the absolute path the file had
# where the choice was saved; it is used only if it still names a file with
# the same portable name. Caller holds `AUTOTUNE_LOCK`.
function _autotune_local_file(name::String, hint)
    file = get(AUTOTUNE_LOCAL_FILES, name, nothing)
    file === nothing || return file
    candidates = String[]
    if startswith(name, "@program/")
        program = _autotune_program_dir()
        program === nothing || push!(candidates, joinpath(program, name[length("@program/")+1:end]))
    elseif !startswith(name, "@file/") && occursin('/', name)
        pkg, rel = split(name, '/'; limit=2)
        for (id, mod) in Base.loaded_modules
            id.name == pkg || continue
            dir = pkgdir(mod)
            dir === nothing || push!(candidates, joinpath(dir, rel))
        end
        active = Base.active_project()
        active === nothing || push!(candidates, joinpath(dirname(active), rel))
    end
    hint isa String && push!(candidates, hint)
    for candidate in candidates
        isfile(candidate) || continue
        candidate = abspath(candidate)
        _autotune_portable_name(candidate) == name && return candidate
    end
    return nothing
end

function _autotune_resolve_trace(bt, session)
    frames = stacktrace(bt)
    io = IOBuffer()
    prefixes = String[]
    files = Dict{String,String}()
    found_root = false
    for frame in frames
        frame.from_c && continue
        file = String(frame.file)
        file == (@__FILE__) && continue
        linfo = frame.linfo
        if linfo isa Core.CodeInstance
            linfo = linfo.def
        end
        m = linfo isa Core.MethodInstance ? linfo.def : nothing
        # Skip generic interpreter/loader frames, retaining the user's and
        # Dagger's algorithm frames (including inlined allocation callsites).
        if m isa Method
            first(Base.fullname(m.module)) in (:Base, :Core) && continue
        elseif _autotune_base_file(file)
            continue
        end
        file = isfile(file) ? abspath(file) : file
        # Inlined frames have linfo=nothing. Use the same source identity for
        # inline and physical frames: optimizer decisions differ between the
        # benchmark wrapper and normal execution (and across fresh processes).
        name = @lock AUTOTUNE_LOCK begin
            portable = _autotune_portable_name(file)
            isfile(file) && (files[portable] = _autotune_file_hash(file))
            portable
        end
        print(io, name, ':', frame.func, ':', frame.line, ';')
        push!(prefixes, String(take!(copy(io))))
        if session !== nothing
            if m === session.root || (frame.func === session.root.name && file == session.rootfile)
                found_root = true
                break
            end
        end
    end
    return AutotuneTrace(prefixes, files, found_root, Dict{Tuple{String,Symbol,Any},Vector{String}}())
end

"""
    autotune_decide(choices; key=nothing)

Choose one value from a nonempty, indexable collection. During training this
is a new degree of freedom, scored using the total runtime of the benchmark.
Repeated calls on the same path share a choice. Outside training it returns
the learned value when enabled, otherwise `first(choices)`. `key` distinguishes
semantic contexts that are not represented by the call path or candidate list.
Only candidate indices and fingerprints are persisted; values are never
serialized or evaluated from preferences.
"""
Base.@noinline function autotune_decide(choices; key=nothing)
    isempty(choices) && throw(ArgumentError("autotune_decide requires at least one choice"))
    _autotune_active() || return first(choices)
    uniform_execution() && !_autotune_on_main_task() && return first(choices)
    # The registry also stores built-in tuple/symbol layouts. Keep those
    # unrelated value types out of inference for custom thresholds/kernels.
    return _autotune_decide(choices, :user, key)::eltype(choices)
end

function _autotune_decide(choices, kind, context)
    session = AUTOTUNE_SESSION[]
    session === nothing && !AUTOTUNE_ENABLED[] && return first(choices)
    # Callers have already returned the default for a decision off the main
    # task under SPMD; here, `uniform` means a rank-uniform main-task decision.
    uniform = session === nothing ? uniform_execution() : session.uniform
    # SPMD replay uses only the table that the collective `autotune!(true)`
    # made identical on every rank (and the facts it gathered).
    session === nothing && uniform && !AUTOTUNE_UNIFORM_REPLAY[] && return first(choices)
    # Registry and fingerprint caches are shared and locked internally; a
    # session has its own lock so concurrently called sites cannot race
    # discovery or plan selection.
    keys, files, found_root = _autotune_path_keys(kind, context, choices, session)
    if session !== nothing
        idx = 1
        # A Julia child task's stack omits its spawning frame. Such decisions
        # fall back rather than learning a key that cannot be replayed later.
        if !isempty(keys) && found_root
            idx = _autotune_session_choice!(session, last(keys), files, choices, kind)
        end
        uniform && _autotune_note_decision!(session, keys, idx, kind, context)
        return choices[firstindex(choices) + idx - 1]
    end
    uniform || _autotune_ensure_restored!()
    learned = nothing
    lock(AUTOTUNE_LOCK)
    try
        # Longest prefix first: prefer the most specific trained path (e.g. a
        # chain over an isolated algorithm; see `_autotune_path_keys`).
        # Missing sites and changed choices fall back safely.
        for site in Iterators.reverse(keys)
            candidate = get(AUTOTUNE_CHOICES, site, nothing)
            if candidate !== nothing && (candidate.value !== nothing || 1 <= candidate.index <= length(choices))
                learned = candidate
                break
            end
        end
    finally
        unlock(AUTOTUNE_LOCK)
    end
    # Debug only: replay is a local lookup on every rank, so a rank whose
    # table or key differs would silently choose differently.
    if uniform && CHECK_UNIFORMITY[]
        _autotune_check_decision(current_acceleration(), keys,
            learned === nothing ? 1 : learned.index, kind, context)
    end
    learned === nothing && return first(choices)
    learned.value === nothing || return learned.value
    return choices[firstindex(choices) + learned.index - 1]
end

function _autotune_session_choice!(session, site, files, choices, kind)
    return lock(session.lock) do
        ordinal = get(session.ordinals, site, 0)
        if ordinal == 0
            session.counts[site] = length(choices)
            push!(session.sites, site)
            push!(session.kinds, kind)
            push!(session.shapes, choices isa AbstractArray ? size(choices) : (length(choices),))
            ordinal = length(session.sites)
            session.ordinals[site] = ordinal
        end
        merge!(session.files, files)
        i = get(session.plan, site, 0)
        if i == 0
            # Left open by the proposal (typically a site this trial
            # discovered): the strategy picks, while exploring.
            i = session.explore ? _autotune_new_site(session, ordinal, length(choices)) : 1
            session.plan[site] = i
        end
        session.observed[site] = i
        session.values[site] = kind === :user ? nothing : choices[firstindex(choices) + i - 1]
        i
    end
end

# Record a main-task decision of an SPMD session. Every rank computes its own
# keys and draws from its own (identically seeded) generator, so the search
# stays uniform only while every rank makes the same decisions in the same
# order: the outcome of each evaluation compares the count and digest. With
# uniformity checks on, each decision is also compared as it is made, so a
# divergence is reported where it happens.
function _autotune_note_decision!(session, keys, idx, kind, context)
    session.decisions += 1
    site = isempty(keys) ? "" : last(keys)
    session.digest = hash(idx, hash(site, session.digest))
    CHECK_UNIFORMITY[] && _autotune_check_decision(session.accel, keys, idx, kind, context)
    return
end

# Debug check (`check_uniformity!(true)`): compare one decision's key and
# choice across ranks, throwing the same `AutotuneRankError` on every rank if
# they differ. Costs a gather and a broadcast per decision, and nothing (one
# flag test at the caller) when checks are off.
function _autotune_check_decision(accel, keys, idx, kind, context)
    site = isempty(keys) ? "" : last(keys)
    gathered = autotune_gather(accel, (site, idx, string(kind, ' ', repr(context))))
    msg = nothing
    if autotune_rank(accel) == 0
        msg = ""
        if !all(g -> g[1] == gathered[1][1] && g[2] == gathered[1][2], gathered)
            msg = "autotuning decision diverged across ranks (uniformity check): " *
                join(("rank $(r - 1): $(g[3]) at site $(first(g[1], 12)), choice $(g[2])"
                      for (r, g) in enumerate(gathered)), "; ")
        end
    end
    msg = autotune_bcast(accel, msg)::String
    isempty(msg) || throw(AutotuneRankError(msg))
    return
end

function _autotune_block_choices(dims::Dims{N}, config::AutotuneConfig, np::Int) where N
    cache = config.block_cache
    key = (np, dims)
    lock(cache.lock)
    try
        list = get(cache.lists, key, nothing)
        list === nothing || return list::Vector{NTuple{N,Int}}
        list = _autotune_build_block_choices(dims, config, np)
        # Dynamic dimensions must not grow the cache forever.
        length(cache.lists) >= AUTOTUNE_MAX_BLOCK_LISTS && empty!(cache.lists)
        cache.lists[key] = list
        return list
    finally
        unlock(cache.lock)
    end
end
# Built on a cache miss only: the generator may be any user type.
function _autotune_build_block_choices(dims::Dims{N}, config::AutotuneConfig, np::Int) where N
    generator = _autotune_block_generator(config)
    list = autotune_block_candidates(generator, dims, np, _autotune_tile_bounds(config))
    baseline = _default_blocksize(dims, np)
    if !(list isa Vector{NTuple{N,Int}} && !isempty(list) && first(list) == baseline)
        throw(ArgumentError("autotune_block_candidates($(repr(generator)), $dims, $np, ...) must return a Vector{NTuple{$N,Int}} whose first element is the default block size $baseline"))
    end
    all(bs -> all(>(0), bs), list) ||
        throw(ArgumentError("autotune_block_candidates($(repr(generator)), $dims, $np, ...) returned a nonpositive block size"))
    return generator isa Union{DefaultBlockCandidates,ExplicitBlockCandidates} ? list : unique(list)
end
_autotune_tile_bounds(config::AutotuneConfig) =
    AutotuneTileBounds(config.max_tiles_per_proc, config.min_tile_elements, config.max_tile_elements)
# The generator of a configuration: `block_candidates`, or the one that
# `block_sizes` (explicit sizes) or `block_scales` (automatic candidates)
# describe.
function _autotune_block_generator(config::AutotuneConfig)
    config.block_candidates === nothing || return config.block_candidates
    isempty(config.block_sizes) || return ExplicitBlockCandidates(config.block_sizes)
    return DefaultBlockCandidates(config.block_scales)
end
function autotune_blocks(dims::Dims{N}) where N
    # See `_autotune_on_main_task`: no candidate list or tracing off it.
    uniform_execution() && !_autotune_on_main_task() && return default_auto_blocks(dims)
    session = AUTOTUNE_SESSION[]
    session === nothing && !AUTOTUNE_ENABLED[] && return default_auto_blocks(dims)
    config = session === nothing ? AUTOTUNE_CONFIG[] : session.config
    # Count processors once; the default heuristic needs the same count.
    choices = _autotune_block_choices(dims, config, num_processors())
    return Blocks(_autotune_decide(choices, :blocks, dims)::NTuple{N,Int})
end

# The processors a tuned layout distributes tiles over, in the acceleration's
# canonical order. Scope-aware: named layouts must include GPU processors (the
# historical symbolic-grid API filters to ThreadProc; do not send GPU trials to
# CPUs). The order matters as much as the set: it is identical on every rank
# and groups each worker's or rank's processors together, so `:blockrow` gives
# each owner one contiguous band. Sorting by `string` interleaved them (MPI
# processor strings order by thread before rank, and rank 10 before rank 2): at
# 4 ranks x 2 threads with 4 tile rows, `:cyclicrow` used only thread 1 of
# every rank.
_autotune_layout_processors(accel) =
    sort_processors_canonical!(collect(Processor, compatible_processors(accel)), accel)

function autotune_procgrid(dims::Dims{N}, bs::Dims{N}, accel) where N
    # Checked first, like `autotune_blocks`.
    uniform_execution(accel) && !_autotune_on_main_task() &&
        return _build_procgrid(:arbitrary, dims, bs, accel)
    session = AUTOTUNE_SESSION[]
    if N == 0 || (session === nothing && !AUTOTUNE_ENABLED[])
        return _build_procgrid(:arbitrary, dims, bs, accel)
    end
    config = session === nothing ? AUTOTUNE_CONFIG[] : session.config
    # The built-in list unless there are user placements. Either way the
    # choice can be a user placement: replay returns learned values.
    choice = isempty(config.placements) ?
        _autotune_decide(config.assignments, :assignment, dims) :
        _autotune_decide(config.assignment_choices, :assignment, dims)
    choice isa AutotunePlacement && return _autotune_place_tiles(choice, dims, bs, accel)
    assignment = choice::Symbol
    assignment === :arbitrary && return _build_procgrid(:arbitrary, dims, bs, accel)
    ps = _autotune_layout_processors(accel)
    isempty(ps) && return _build_procgrid(:arbitrary, dims, bs, accel)
    np = length(ps)
    axis = assignment in (:cyclicrow, :blockrow) ? 1 : N
    if assignment in (:cyclicrow, :cycliccol)
        shape = ntuple(i -> i == axis ? np : 1, N)
        return CyclicProcGrid(ps, shape)
    end
    shape = ntuple(i -> i == axis ? cld(dims[i], bs[i]) : 1, N)
    count, extra = divrem(shape[axis], np)
    return BlockedProcGrid(ps, [count + (i <= extra) for i in 1:np], shape, axis)
end

# A user placement's processor grid. One dynamic call per allocation.
#
# Deviation from the design (which has `autotune_place` return any
# `AbstractProcGrid{N}`): the grid is returned as a `CyclicProcGrid` (or a
# `BlockedProcGrid` a placement built itself). `build_procgrid`'s inferred
# return type is then still `Union{Nothing,BlockedProcGrid{N},
# CyclicProcGrid{N}}` for every allocation; an abstract grid type here would
# make every allocation's procgrid dynamically typed, tuning or not.
@noinline function _autotune_place_tiles(p::AutotunePlacement, dims::Dims{N}, bs::Dims{N},
        accel) where N
    ps = _autotune_layout_processors(accel)
    grid = isempty(ps) ? nothing : autotune_place(p, dims, bs, ps)
    grid === nothing && return _build_procgrid(:arbitrary, dims, bs, accel)
    name = autotune_placement_name(p)
    used = if grid isa Union{CyclicProcGrid{N},BlockedProcGrid{N}}
        grid.procs
    elseif grid isa DenseProcGrid{N}
        grid.grid
    elseif grid isa AbstractArray{<:Processor,N}
        grid
    else
        throw(ArgumentError("autotune_place for placement \"$name\" must return nothing, an AbstractArray{<:Processor,$N} or a built-in processor grid, not $(typeof(grid))"))
    end
    isempty(used) && throw(ArgumentError("autotune_place for placement \"$name\" returned no processors"))
    for proc in used
        proc in ps || throw(ArgumentError("autotune_place for placement \"$name\" chose $proc, which is not one of the processors it was given"))
    end
    grid isa Union{CyclicProcGrid{N},BlockedProcGrid{N}} && return grid
    # A cyclic grid of the array's own shape over its processors (column
    # major) assigns tile `I` to `array[mod1.(I, size(array))]`: the same
    # tiles as a dense grid of that array.
    array = grid isa DenseProcGrid{N} ? grid.grid : grid
    return CyclicProcGrid(collect(Processor, vec(array)), size(array))
end

"""
    AutotuneResult

Measurements from `Dagger.autotune`, in seconds:
- `costs`: the median cost of each trial; `costs[1]` is the default
  configuration (every decision at its first candidate).
- `best_cost`, `best_choices`: the best trial and its candidate indices.
- `sites`: the number of unique call paths discovered.
- `adopted`: whether the best configuration replaced the defaults. If not,
  replay uses the defaults on these call paths.
- `confirm_default_cost`, `confirm_best_cost`: the confirmation round's medians
  for the default and best configurations, or `NaN` when it did not run.
- `confirm_samples`: the number of default/best pairs the confirmation round
  evaluated (0 when it did not run).
- `strategy`: the search strategy and its parameters
  (`Dagger.autotune_strategy_id`).
- `evaluations`: the number of times the benchmark ran, warmups and the
  confirmation round included.
"""
struct AutotuneResult
    costs::Vector{Float64}
    best_cost::Float64
    best_choices::Dict{String,Int}
    sites::Int
    adopted::Bool
    confirm_default_cost::Float64
    confirm_best_cost::Float64
    confirm_samples::Int
    strategy::String
    evaluations::Int
end

# Whether `cost` beats `baseline` by the adoption margin. A rejected baseline
# loses to any configuration that was not rejected.
_autotune_beats(cost, baseline, margin) =
    isfinite(baseline) ? cost <= (1 - margin) * baseline : isfinite(cost)

# The best of many noisy trials is biased low (the winner's curse), so its
# training cost alone cannot justify replacing the defaults. Measure both
# configurations again, in pairs that alternate them so that drift (load, GC,
# clocks) affects them alike, until the pairs resolve whether the winner is
# faster by the margin: a sequential sign test on the pairs' time ratios. A
# pair is a win when `winner <= (1 - margin) * default`. The round adopts the
# winner once the wins are too many to be chance if the median ratio were
# `1 - margin` or more, and rejects it once the losses are as conclusive the
# other way, or once neither can happen by `confirm_max_samples` pairs (or by
# the time budget). Equivalently: a distribution-free confidence interval for
# the median ratio lies entirely below `1 - margin` (adopt) or entirely above
# it (reject); an interval still containing it at the cap is not adopted.
#
# The test needs no distributional assumption (GC pauses and other heavy
# tails count once per pair, however large), so noisy work simply takes more
# pairs. The decision uses only comparisons of costs and integer counts, so
# under SPMD it is the same on every rank: each cost is the slowest rank's
# time, which every rank receives in the evaluation's outcome broadcast.

# Probability that Bin(n, 1/2) >= k, by halving and adding only (no library
# functions whose last bit may differ between machines), so that every rank
# obtains identical bounds.
const AUTOTUNE_CONFIRM_MAX = 1000
function _autotune_binomial_tails(nmax::Int)
    # tails[n+1][k+1] = P(Bin(n, 1/2) >= k), k in 0:n+1
    pmf = [1.0]
    tails = Vector{Vector{Float64}}(undef, nmax + 1)
    for n in 0:nmax
        if n > 0
            next = zeros(n + 1)
            for i in 0:n-1
                next[i+1] += pmf[i+1] / 2
                next[i+2] += pmf[i+1] / 2
            end
            pmf = next
        end
        t = zeros(n + 2)
        for k in n:-1:0
            t[k+1] = t[k+2] + pmf[k+1]
        end
        tails[n+1] = t
    end
    return tails
end

# Can `nmax` straight wins reach `confidence`, even with only one look?
_autotune_confirm_resolvable(nmax, confidence) = nmax >= 1 && 0.5^nmax <= 1 - confidence

# The win counts that resolve the round: `bounds[n]` wins (or losses) out of
# `n` pairs adopt (or reject) the winner. Each look uses the same per-look
# level, the largest whose overall chance of adopting, over every look from
# `nmin` to `nmax` pairs and with the early rejections in place, is at most
# `1 - confidence` when a pair is a win with probability 1/2 (a median ratio
# of exactly `1 - margin`). Repeated looks would otherwise inflate the error.
function _autotune_confirm_bounds(nmin::Int, nmax::Int, confidence::Float64)
    tails = _autotune_binomial_tails(nmax)
    bound(n, level) = findfirst(k -> tails[n+1][k+1] <= level, 0:n+1) - 1
    bounds_at(level) = [n < nmin ? n + 1 : bound(n, level) for n in 1:nmax]
    passes(level) = _autotune_confirm_error(bounds_at(level), nmin, nmax) <= 1 - confidence
    # Candidate per-look levels: the tail probabilities, where the bounds
    # change. Bisect for the largest that passes; the result is always one
    # that was checked (level 0, which never adopts, passes trivially).
    levels = sort!(unique!([t for n in nmin:nmax for t in tails[n+1]]))
    lo, hi = 1, length(levels) + 1
    while hi - lo > 1
        mid = (lo + hi) >> 1
        passes(levels[mid]) ? (lo = mid) : (hi = mid)
    end
    return bounds_at(levels[lo])
end
# The chance of ever adopting when each pair is a win with probability 1/2.
function _autotune_confirm_error(bounds, nmin, nmax)
    dist = [1.0]  # dist[k+1]: still running with k wins
    err = 0.0
    for n in 1:nmax
        next = zeros(n + 1)
        for k in 0:n-1
            next[k+1] += dist[k+1] / 2
            next[k+2] += dist[k+1] / 2
        end
        if n >= nmin
            for k in 0:n
                if k >= bounds[n]
                    err += next[k+1]
                    next[k+1] = 0.0
                elseif n - k >= bounds[n]
                    next[k+1] = 0.0
                end
            end
        end
        dist = next
    end
    return err
end

# The round's state after `n` pairs, `wins` of them wins: `:adopt`, `:reject`,
# or `:continue`.
function _autotune_confirm_step(bounds, nmin, nmax, n, wins)
    n < nmin && return :continue
    wins >= bounds[n] && return :adopt
    n - wins >= bounds[n] && return :reject
    # Reject as soon as adoption is out of reach within the cap.
    any(m -> wins + (m - n) >= bounds[m], n+1:nmax) || return :reject
    return :continue
end

# Run the confirmation round. `next_pair()` evaluates the default and then the
# winner and returns their costs; `clock()` is the session clock. Returns
# `(adopted, default_median, winner_median, pairs)`.
function _autotune_confirm_round(next_pair, clock, config)
    nmin, nmax = config.confirm_samples, config.confirm_max_samples
    bounds = _autotune_confirm_bounds(nmin, nmax, config.confirm_confidence)
    theta = 1 - config.margin
    default_times, winner_times = Float64[], Float64[]
    wins = 0
    state = :continue
    pair_time = 0.0
    while state === :continue && length(default_times) < nmax
        n = length(default_times)
        # The first `confirm_samples` pairs were reserved from the budget;
        # later ones run only while the budget allows another pair.
        if n >= nmin && isfinite(config.seconds) && clock() + pair_time > config.seconds
            break
        end
        t0 = clock()
        d, w = next_pair()
        pair_time = clock() - t0
        push!(default_times, d)
        push!(winner_times, w)
        # A rejected winner cannot be adopted.
        isfinite(w) || (state = :reject; break)
        wins += w <= theta * d
        state = _autotune_confirm_step(bounds, nmin, nmax, n + 1, wins)
    end
    return (state === :adopt, Statistics.median(default_times),
        Statistics.median(winner_times), length(default_times))
end

# Each plan is forced completely; sites the plan does not name take their
# default. `evaluate(deadline)` runs one evaluation (see `_autotune_train!`).
function _autotune_confirm!(session, evaluate, winner, deadline)
    session.explore = false
    next_pair = function ()
        empty!(session.plan)
        empty!(session.observed)
        d = _autotune_evaluate!(session, evaluate, Inf)
        empty!(session.plan)
        merge!(session.plan, winner)
        empty!(session.observed)
        w = _autotune_evaluate!(session, evaluate, deadline)
        return d, w
    end
    return _autotune_confirm_round(next_pair, () -> _autotune_clock(session), session.config)
end

# Records every Dagger task submitted while a benchmark phase runs, so that
# evaluation can wait for it or, past the deadline, cancel it. Julia child
# tasks of the benchmark inherit the queue and may enqueue concurrently.
mutable struct AutotuneTaskQueue <: AbstractTaskQueue
    upper_queue::AbstractTaskQueue
    tasks::Vector{DTask}
    lock::ReentrantLock
    @atomic expired::Bool
end
AutotuneTaskQueue(upper::AbstractTaskQueue) = AutotuneTaskQueue(upper, DTask[], ReentrantLock(), false)
function enqueue!(queue::AutotuneTaskQueue, pair::DTaskPair)
    @lock queue.lock push!(queue.tasks, pair.task)
    enqueue!(queue.upper_queue, pair)
    # Work submitted after the deadline is cancelled as soon as it exists.
    (@atomic queue.expired) && _autotune_cancel!(pair.task)
    return
end
function enqueue!(queue::AutotuneTaskQueue, pairs::Vector{DTaskPair})
    @lock queue.lock for pair in pairs
        push!(queue.tasks, pair.task)
    end
    enqueue!(queue.upper_queue, pairs)
    (@atomic queue.expired) && _autotune_cancel!(DTask[pair.task for pair in pairs])
    return
end
# Only a submitted, unfinished task needs cancelling. Filtering the others out
# first also keeps a batch cancellation targeted: the scheduler scans every
# task when asked about one it does not know.
_autotune_cancellable(task::DTask) = istaskstarted(task) && !isready(task)
function _autotune_cancel!(task::DTask)
    _autotune_cancellable(task) || return
    try
        # Cooperative (graceful) cancellation: the scheduler abandons the
        # task, but a kernel that is already running is not interrupted.
        cancel!(task; warn=false)
    catch err
        @debug "Could not cancel an autotuning trial's task" exception=(err, catch_backtrace())
    end
    return
end
# Cancel many tasks in one scheduler request, rather than one request each.
# Each cancelled task fails with its own `InterruptException`, even when it
# depends on another one in the batch; a cut-off trial is rejected whichever
# error its benchmark sees.
function _autotune_cancel!(tasks::Vector{DTask})
    filter!(_autotune_cancellable, tasks)
    isempty(tasks) && return
    try
        cancel!(tasks; warn=false)
    catch err
        @debug "Could not cancel an autotuning trial's tasks" exception=(err, catch_backtrace())
    end
    return
end
function _autotune_expire!(queue::AutotuneTaskQueue)
    @atomic queue.expired = true
    # A task recorded after this copy is cancelled by its own `enqueue!`, which
    # checks `expired` after recording and submitting it.
    _autotune_cancel!(@lock queue.lock copy(queue.tasks))
    return
end
# Wait for every recorded task, including tasks enqueued while waiting. Past
# the deadline, cancel each one that has not finished instead of waiting it out.
function _autotune_wait_all(queue::AutotuneTaskQueue)
    i = 0
    while true
        task = @lock queue.lock (i < length(queue.tasks) ? queue.tasks[i += 1] : nothing)
        task === nothing && return
        (@atomic queue.expired) && _autotune_cancel!(task)
        wait(task)
    end
end
function _autotune_finish!(queue::AutotuneTaskQueue)
    _autotune_wait_all(queue)
    (@atomic queue.expired) && _autotune_wait_running(queue.tasks)
    cleanup_tasks_accel!(current_acceleration(), queue.tasks)
    return
end

# Graceful cancellation completes a DTask at once, but a body that was already
# running keeps running, and keeps its processor busy. Left alone, it would
# compete with the next evaluation and skew its measurement. So after a trial
# is cut off, wait (untimed, before teardown) until no processor still runs
# one of its bodies: `DoTaskSpec` removes a task from its processor state's
# `tasks` when the body returns. (The `Task` itself may be pooled and reused,
# so it cannot be waited on.)
function _autotune_wait_running(tasks::Vector{DTask})
    isempty(tasks) && return
    state = Sch.EAGER_STATE[]
    state === nothing && return
    sch_uid = state.uid
    tids = Int[Int(task.uid) for task in tasks]
    for wid in procs()
        # Not a self-`remotecall`: see AGENTS.md lesson 28.
        if wid == myid()
            _autotune_wait_running_local(sch_uid, tids)
        else
            remotecall_fetch(_autotune_wait_running_local, wid, sch_uid, tids)
        end
    end
    return
end
function _autotune_wait_running_local(sch_uid::UInt64, tids::Vector{Int})
    states = MemPool.@lock_read Sch.PROCESSOR_TASK_STATE_LOCK begin
        get(Sch.PROCESSOR_TASK_STATE, sch_uid, nothing)
    end
    states === nothing && return
    delay, waited, warned = 0.001, 0.0, false
    # Sleep rather than yield between checks (AGENTS.md lesson 12).
    while _autotune_any_running(states, tids)
        if !warned && waited >= 60
            @warn "Autotuning is waiting for a cut-off trial's running tasks to finish"
            warned = true
        end
        sleep(delay)
        waited += delay
        delay = min(2delay, 0.05)
    end
    return
end
function _autotune_any_running(states, tids::Vector{Int})
    return MemPool.lock_read(states.lock) do
        for pstate in values(states.dict)
            istate = pstate.state
            running = lock(istate.queue) do _
                any(tid -> haskey(istate.tasks, tid), tids)
            end
            running && return true
        end
        return false
    end
end

# The smallest deadline that is enforced: a timer cannot fire much sooner, and
# for very short benchmarks a ratio alone would reject ordinary jitter.
const AUTOTUNE_MIN_DEADLINE = 0.01
_autotune_deadline(config, base) = max(AUTOTUNE_MIN_DEADLINE, config.deadline_factor * base)

# Run setup or teardown, untimed. They can submit asynchronous Dagger work too:
# finish it before the timer starts, and keep teardown after all submitted work.
function _autotune_run_untimed(phase, args, upper)
    queue = AutotuneTaskQueue(upper)
    try
        with_options(; task_queue=queue) do
            phase === nothing || phase(args...)
        end
        for task in queue.tasks
            fetch(task; move_value=false)
        end
    finally
        _autotune_finish!(queue)
    end
    return
end

# Wait for all work submitted by f, including discarded asynchronous outputs,
# before stopping the clock or running teardown. Drain on failure as well.
# Only exceptions escaping f decide the outcome: a benchmark may handle (or
# deliberately discard) a failed task, so those tasks are waited, not fetched.
# An evaluation exceeding `deadline` seconds is rejected; when the deadline
# passes, the Dagger tasks it submitted are cancelled rather than awaited
# (except under SPMD: see `_autotune_evaluate_uniform`).
function _autotune_evaluate(session, f, args, setup, teardown, deadline::Float64=Inf)
    session.uniform && return _autotune_evaluate_uniform(session, f, args, setup, teardown, deadline)
    t0 = time_ns()
    cost = _autotune_evaluate_local(f, args, setup, teardown, deadline)
    session.total = Float64(time_ns() - t0) / 1e9
    return cost
end
function _autotune_evaluate_local(f, args, setup, teardown, deadline::Float64)
    upper = get_options(:task_queue, DefaultTaskQueue())
    queue = AutotuneTaskQueue(upper)
    cost = Inf
    try
        _autotune_run_untimed(setup, args, upper)
        timer = nothing
        try
            start = time_ns()
            if isfinite(deadline)
                timer = Timer(deadline) do _
                    _autotune_expire!(queue)
                end
            end
            with_options(; task_queue=queue) do
                f(args...)
            end
            _autotune_wait_all(queue)
            elapsed = Float64(time_ns() - start) / 1e9
            # Late is rejected even when the timer has not fired yet.
            cost = (@atomic(queue.expired) || elapsed > deadline) ? Inf : elapsed
        catch err
            # A benchmark blocked on a task cancelled at the deadline fails
            # with whatever error that produces; the trial is rejected either way.
            @atomic(queue.expired) || _autotune_is_failure(err) || rethrow()
        finally
            timer === nothing || close(timer)
        end
    finally
        # A failure can leave other submitted tasks running. Teardown must
        # not free their storage; errors here were checked above or f failed.
        try
            _autotune_finish!(queue)
        finally
            _autotune_run_untimed(teardown, args, upper)
        end
    end
    return cost
end

# One evaluation under SPMD (MPI). Every rank runs it, in the same order, and
# they agree on its result before the search reads it:
#
# 1. Setup runs on every rank. Errors are recorded, not thrown: a rank that
#    left now would strand the others in the collectives below.
# 2. A start barrier: no rank starts its clock before every rank has finished
#    setup (and the previous teardown and GC), or the slowest rank's leftovers
#    would be charged to the next sample (AGENTS.md lesson 31). It also checks
#    that the ranks are at the same collective and have issued the same Dagger
#    task IDs, and skips the benchmark everywhere if any rank's setup failed.
# 3. The benchmark runs and its tasks are awaited. There is no deadline timer:
#    cancelling on one rank but not another (each rank's timer fires at its own
#    time) would desynchronize Dagger's SPMD state. A slow configuration runs
#    to completion and is rejected after the fact.
# 4. Teardown, then the outcome: rank 0 gathers every rank's status and time,
#    and broadcasts one verdict (`_autotune_verdict`). The cost is the slowest
#    rank's time.
function _autotune_evaluate_uniform(session, f, args, setup, teardown, deadline::Float64)
    t0 = time_ns()
    upper = get_options(:task_queue, DefaultTaskQueue())
    session.decisions = 0
    session.digest = UInt64(0)
    session.divergence = ""
    status, err, elapsed = :ok, nothing, Inf
    try
        _autotune_run_untimed(setup, args, upper)
    catch e
        status, err = :error, CapturedException(e, catch_backtrace())
    end
    if _autotune_start_barrier!(session, status === :ok, _autotune_collective_wait(session, t0))
        queue = AutotuneTaskQueue(upper)
        try
            start = time_ns()
            with_options(; task_queue=queue) do
                f(args...)
            end
            _autotune_wait_all(queue)
            elapsed = Float64(time_ns() - start) / 1e9
        catch e
            if _autotune_is_failure(e)
                status = :failure
            else
                status, err = :error, CapturedException(e, catch_backtrace())
            end
        end
        try
            _autotune_finish!(queue)
        catch e
            status === :error || ((status, err) = (:error, CapturedException(e, catch_backtrace())))
        end
    elseif status === :ok
        status = :skipped
    end
    try
        _autotune_run_untimed(teardown, args, upper)
    catch e
        status === :error || ((status, err) = (:error, CapturedException(e, catch_backtrace())))
    end
    total = Float64(time_ns() - t0) / 1e9
    cost = _autotune_outcome!(session, status, elapsed, total, err, deadline,
        _autotune_collective_wait(session, t0))
    # The first evaluation of a session measures the default configuration.
    isnan(session.default_total) && (session.default_total = session.total)
    return cost
end

# The wait bound for an evaluation's collectives: `wait_factor` times the
# default configuration's measured evaluation time, which every rank agrees
# on. The MPI hooks use the larger of this and their usual bound, so short
# applications keep the usual hang detection and long ones get time in
# proportion. Before the default has been measured (its first evaluation), a
# rank uses its own time in the evaluation so far, the only measurement of
# the default there is; the bound need not be uniform, only finite.
function _autotune_collective_wait(session, t0)
    base = session.default_total
    isnan(base) && (base = Float64(time_ns() - t0) / 1e9)
    return session.wait_factor * base
end

# The next collective's number. Every payload carries it, and rank 0 checks it.
_autotune_next_seq!(session) = (session.seq += 1)

# A digest of the configuration about to be measured, in discovery order.
function _autotune_plan_hash(session)
    h = UInt64(0)
    for site in session.sites
        h = hash(get(session.plan, site, 0), h)
    end
    return h
end

function _autotune_start_barrier!(session, ok::Bool, wait::Float64)
    accel = session.accel
    seq = _autotune_next_seq!(session)
    gathered = autotune_gather(accel, (seq, ok, ID_COUNTER[], _autotune_plan_hash(session)), wait)
    verdict = nothing
    if autotune_rank(accel) == 0
        problems = String[]
        _autotune_check_seq!(problems, gathered)
        ids = [g[3] for g in gathered]
        all(==(ids[1]), ids) ||
            push!(problems, "the ranks have issued different numbers of Dagger tasks ($(join(ids, ", ")))")
        # A replicated strategy that is not rank-uniform proposes different
        # configurations: report it before measuring, not only through the
        # decisions at the outcome.
        plans = [g[4] for g in gathered]
        all(==(plans[1]), plans) ||
            push!(problems, "the ranks are about to measure different configurations: " *
                "the search strategy ($(autotune_strategy_id(session.config.strategy))) is not " *
                "rank-uniform; a strategy that cannot be must declare " *
                "`Dagger.autotune_replicable(strategy) = false`")
        verdict = (all(g -> g[2], gathered) && isempty(problems), join(problems, "; "))
    end
    proceed, divergence = autotune_bcast(accel, verdict, wait)::Tuple{Bool,String}
    session.divergence = divergence
    return proceed
end

function _autotune_check_seq!(problems, gathered)
    seqs = [g[1] for g in gathered]
    if !all(==(seqs[1]), seqs)
        push!(problems, "the ranks are at different autotuning collectives ($(join(seqs, ", ")))")
    end
    return problems
end

# A short, rank-independent description of an error, for comparing failures
# across ranks and reporting them.
function _autotune_error_summary(err)
    ex = err isa CapturedException ? err.ex : err
    msg = sprint(showerror, ex; context=:limit => true)
    return length(msg) > 300 ? first(msg, 300) * "…" : msg
end

function _autotune_outcome!(session, status, elapsed, total, err, deadline, wait::Float64)
    accel = session.accel
    seq = _autotune_next_seq!(session)
    summary = err === nothing ? "" : _autotune_error_summary(err)
    gathered = autotune_gather(accel, (seq, status, elapsed, total, session.decisions,
        session.digest, ID_COUNTER[], summary), wait)
    verdict = nothing
    if autotune_rank(accel) == 0
        clock = Float64(time_ns() - session.started) / 1e9
        verdict = _autotune_verdict(gathered, deadline, clock, session.divergence)
    end
    kind, cost, maxtotal, clock, msg = autotune_bcast(accel, verdict, wait)::Tuple{Symbol,Float64,Float64,Float64,String}
    session.total = maxtotal
    session.clock = clock
    if kind === :error
        # Every rank failed with the same error: each throws its own, of the
        # same type as without SPMD. Rethrowing it here, after the outcome
        # collective, replaces its backtrace with this one, so first log the
        # one captured where it was thrown.
        @error "Autotuning evaluation failed with the same error on every rank (this is rank $(autotune_rank(accel))); rethrowing it" exception=err
        throw(err.ex)
    elseif kind === :nonuniform
        session.abort && autotune_abort(accel)
        throw(AutotuneRankError(msg))
    end
    return cost
end

# Rank 0 combines one evaluation's outcomes into a verdict for every rank:
# `(kind, cost, total, clock, message)`, where `kind` is
# - `:ok`: cost = the slowest rank's time, or `Inf` (a rejection) past the
#   deadline;
# - `:reject`: `AutotuneFailure` on some rank, and no other problem;
# - `:error`: every rank failed with the same ordinary error;
# - `:nonuniform`: anything else that cannot be continued uniformly (some
#   ranks failed, or the ranks diverged), reported by `message`.
function _autotune_verdict(gathered, deadline, clock, divergence)
    nr = length(gathered)
    total = maximum(g -> g[4], gathered)
    problems = String[]
    isempty(divergence) || push!(problems, divergence)
    _autotune_check_seq!(problems, gathered)
    statuses = [g[2] for g in gathered]
    if isempty(problems) && any(==(:error), statuses)
        summaries = [g[8] for g in gathered]
        if all(==(:error), statuses) && all(==(summaries[1]), summaries)
            return (:error, Inf, total, clock, "")
        end
        failed = [r - 1 for r in 1:nr if statuses[r] === :error]
        what = length(failed) == nr ? "on every rank, but not with the same error" :
            "on rank(s) $(join(failed, ", ")) but not on every rank"
        push!(problems, "the benchmark failed $what: " *
            join(("rank $(r - 1): $(summaries[r])" for r in 1:nr if statuses[r] === :error), "; "))
    elseif isempty(problems)
        counts = [g[5] for g in gathered]
        digests = [g[6] for g in gathered]
        ids = [g[7] for g in gathered]
        if !all(==(counts[1]), counts) || !all(==(digests[1]), digests)
            push!(problems, "the ranks made different autotuning decisions " *
                "(decisions per rank: $(join(counts, ", ")); same count but different " *
                "call paths or choices if equal). Every rank must reach the same " *
                "decisions in the same order on its main task")
        end
        all(==(ids[1]), ids) ||
            push!(problems, "the ranks have issued different numbers of Dagger tasks ($(join(ids, ", ")))")
    end
    if !isempty(problems)
        return (:nonuniform, Inf, total, clock, join(problems, "; "))
    end
    # An `AutotuneFailure` on any rank rejects the configuration everywhere,
    # like an infinite cost would.
    any(==(:failure), statuses) && return (:reject, Inf, total, clock, "")
    cost = maximum(g -> g[3], gathered)
    return (:ok, cost > deadline ? Inf : cost, total, clock, "")
end

# The smallest per-evaluation time spent outside the timer so far, from the
# last evaluation's wall time (`session.total`: under SPMD, the slowest rank's,
# so that every rank computes the same value). The minimum excludes
# evaluations that also compiled setup or teardown.
_autotune_overhead(overhead, total, measurement) = isfinite(measurement) ?
    min(overhead, max(0.0, total - measurement)) : overhead

# Seconds since the session started, as every rank agrees (rank 0's clock at
# the last outcome) under SPMD; the local clock otherwise.
_autotune_clock(session) = session.uniform || session.virtual ? session.clock :
    Float64(time_ns() - session.started) / 1e9

# Exploration time to hold back so that the confirmation round fits in a finite
# `seconds` budget: it alternates `confirm_samples` evaluations of the default
# and of the winner, which costs no more than the best configuration so far,
# and no more than the most a winner can cost and still be confirmed. Without
# a measured default there is no confirmation round.
function _autotune_confirm_reserve(config, default_cost, best_cost, overhead)
    (config.confirm_samples > 0 && isfinite(default_cost)) || return 0.0
    winner = min(best_cost, (1 - config.margin) * default_cost)
    extra = isfinite(overhead) ? 2overhead : 0.0
    return config.confirm_samples * (default_cost + winner + extra)
end

# One evaluation of the benchmark, counted.
_autotune_evaluate!(session, evaluate, deadline::Float64) =
    (session.evaluations += 1; evaluate(deadline)::Float64)

# What the strategy sees before proposing a trial or after observing one. Every
# input is rank-uniform under SPMD (discovery order, the agreed clock, costs
# from the collective outcomes), so replicated strategies stay in step.
function _autotune_search_context(session, trials_left::Int, reserve::Float64)
    config = session.config
    space = AutotuneSpace(copy(session.sites), Int[session.counts[s] for s in session.sites],
        copy(session.shapes), copy(session.kinds))
    clock = _autotune_clock(session)
    seconds_left = isfinite(config.seconds) ? max(0.0, config.seconds - clock - reserve) : Inf
    history = session.history
    default_cost = isempty(history) ? Inf : history[1].cost
    return AutotuneSearchContext(space, history, trials_left, seconds_left, clock,
        default_cost, _autotune_deadline(config, default_cost), config)
end

# Under SPMD, a strategy that is not replicable runs on rank 0 only, and the
# other ranks receive its proposals and finalist by broadcast, at sequential
# points outside the timer (one message per trial).
_autotune_rank0_strategy(session) =
    session.uniform && !autotune_replicable(session.config.strategy)

# Call the strategy (`f()`): on every rank for a replicated strategy, on rank 0
# only for a rank-0 strategy, whose result (or failure) every rank receives.
# A failure on rank 0 must reach the others, or they would wait at the next
# collective until it is reported as a hang.
function _autotune_strategy_call(f, session)
    _autotune_rank0_strategy(session) || return f()
    accel = session.accel
    payload = nothing
    if autotune_rank(accel) == 0
        payload = try
            err = session.strategy_error
            err === nothing || throw(err)
            (true, f())
        catch err
            @error "The autotuning search strategy failed on rank 0" exception=(err, catch_backtrace())
            (false, _autotune_error_summary(err))
        end
    end
    ok, value = autotune_bcast(accel, payload, _autotune_collective_wait(session, time_ns()))
    ok || throw(AutotuneRankError("the autotuning search strategy failed on rank 0: $value"))
    return value
end

# Tell the strategy about a finished trial. A rank-0 strategy's failure here
# is reported at its next call, which every rank makes.
function _autotune_observe!(session, ctx, record)
    strategy, state = session.config.strategy, session.strategy_state
    _autotune_rank0_strategy(session) || return autotune_observe!(strategy, state, ctx, record)
    autotune_rank(session.accel) == 0 || return
    try
        session.strategy_error === nothing && autotune_observe!(strategy, state, ctx, record)
    catch err
        session.strategy_error = CapturedException(err, catch_backtrace())
    end
    return
end

# The site's candidate when the proposal left it open.
function _autotune_new_site(session, ordinal::Int, n::Int)
    # A rank-0 strategy cannot pick here, inside the timed evaluation, without
    # a message per decision: its next proposal can include the site.
    _autotune_rank0_strategy(session) && return 1
    i = autotune_new_site(session.config.strategy, session.strategy_state, ordinal, n,
        session.rng)::Int
    1 <= i <= n || throw(ArgumentError("autotune_new_site returned $i for a site with $n candidates"))
    return i
end

function _autotune_next_proposal(session, ctx::AutotuneSearchContext)
    prop = _autotune_strategy_call(session) do
        autotune_propose(session.config.strategy, session.strategy_state, ctx, session.rng)
    end
    prop === nothing && return nothing
    prop isa AutotuneProposal ||
        throw(ArgumentError("autotune_propose must return an AutotuneProposal or nothing, got $(typeof(prop))"))
    return prop
end

# Write a proposal into the session's plan, after checking it.
function _autotune_apply_proposal!(session, prop::AutotuneProposal)
    plan = prop.plan
    length(plan) <= length(session.sites) ||
        throw(ArgumentError("autotune_propose named $(length(plan)) sites, but only $(length(session.sites)) are known"))
    prop.samples >= 0 || throw(ArgumentError("autotune_propose asked for $(prop.samples) samples"))
    for (o, i) in enumerate(plan)
        n = session.counts[session.sites[o]]
        0 <= i <= n || throw(ArgumentError("autotune_propose chose candidate $i of $n at site $o"))
    end
    empty!(session.plan)
    for (o, i) in enumerate(plan)
        i == 0 || (session.plan[session.sites[o]] = i)
    end
    return
end

# A session dictionary by ordinal (`0` where absent).
function _autotune_by_ordinal(session, d::Dict{String,Int})
    v = zeros(Int, length(session.sites))
    for (site, i) in d
        v[session.ordinals[site]] = i
    end
    return v
end

# The exploration trials, in a function of their own rather than in the
# closure `_autotune_train!` passes to `with`: `_autotune_train!` also assigns
# these results, and a closure capturing a reassigned local boxes it
# (`Core.Box`), making every use of it dynamically typed.
#
# `evaluate(deadline)` runs the benchmark once and returns its cost (`Inf`
# when rejected): `_autotune_evaluate` in `autotune`, a cost model in
# `_autotune_simulate`. The strategy (`config.strategy`) proposes each trial
# after the first, which always measures the default configuration.
#
# Under SPMD every branch here reads only values all ranks agree on (costs from
# the collective outcome, `_autotune_clock`, `session.total`), so every rank
# runs the same trials in the same order.
function _autotune_explore(session, evaluate)
    config = session.config
    strategy = config.strategy
    if !_autotune_rank0_strategy(session) || autotune_rank(session.accel) == 0
        session.strategy_state = autotune_strategy_state(strategy, config)
    end
    history = session.history
    # The values each trial chose at the sites it reached, for the finalist.
    trial_values = Dict{String,AutotuneValue}[]
    # The best cost so far, for the confirmation reserve.
    best_cost = Inf
    # The default configuration's first evaluation, which compiled it.
    default_first = Inf
    # Time an evaluation spends outside the timer (setup, teardown, waiting).
    overhead = Inf
    for trial in 1:config.trials
        reserve = 0.0
        if trial > 1 && isfinite(config.seconds)
            reserve = _autotune_confirm_reserve(config, history[1].cost, best_cost, overhead)
            _autotune_clock(session) + reserve >= config.seconds && break
        end
        empty!(session.observed)
        session.explore = trial > 1
        samples = config.samples
        # Whether this trial measures a configuration an earlier trial
        # already evaluated (and compiled): then without warmup.
        repeat = false
        if trial == 1
            empty!(session.plan)
        else
            ctx = _autotune_search_context(session, config.trials - trial + 1, reserve)
            prop = _autotune_next_proposal(session, ctx)
            prop === nothing && break
            _autotune_apply_proposal!(session, prop)
            prop.samples > 0 && (samples = prop.samples)
            repeat = _autotune_plan_evaluated(prop.plan, history)
        end
        # Trial 1 measures the default configuration, without a
        # deadline. Later evaluations are cut off at `deadline_factor`
        # times its cost. A configuration's first evaluation also
        # compiles it, so it is held to the default's first evaluation
        # (which compiled the default, unless the application had
        # already run) and is always allowed `compile_allowance`.
        default_cost = trial == 1 ? Inf : history[1].cost
        deadline = _autotune_deadline(config, default_cost)
        first_deadline = repeat ? deadline : max(config.compile_allowance,
            _autotune_deadline(config, max(default_first, default_cost)))
        evaluations = 0
        # Discover new sites and compile each configuration untimed.
        rejected = false
        for _ in 1:(repeat ? 0 : config.warmup)
            measurement = _autotune_evaluate!(session, evaluate,
                evaluations == 0 ? first_deadline : deadline)
            trial == 1 && (overhead = _autotune_overhead(overhead, session.total, measurement))
            trial == 1 && evaluations == 0 && (default_first = measurement)
            evaluations += 1
            if !isfinite(measurement)
                rejected = true
                break
            end
        end
        measurements = Float64[]
        if !rejected
            for _ in 1:samples
                measurement = _autotune_evaluate!(session, evaluate,
                    evaluations == 0 ? first_deadline : deadline)
                trial == 1 && (overhead = _autotune_overhead(overhead, session.total, measurement))
                trial == 1 && evaluations == 0 && (default_first = measurement)
                evaluations += 1
                push!(measurements, measurement)
                if !isfinite(measurement)
                    rejected = true
                    break
                end
            end
        end
        cost = rejected ? Inf : Statistics.median(measurements)
        best_cost = min(best_cost, cost)
        record = AutotuneTrial(_autotune_by_ordinal(session, session.plan),
            _autotune_by_ordinal(session, session.observed), measurements, cost, !repeat)
        push!(history, record)
        push!(trial_values, Dict{String,AutotuneValue}(site => session.values[site]
            for site in keys(session.observed)))
        ctx = _autotune_search_context(session, config.trials - trial, 0.0)
        _autotune_observe!(session, ctx, record)
    end
    costs = Float64[t.cost for t in history]
    # A name of its own: the closure must not capture the reassigned `ctx`
    # (`Core.Box`).
    final_ctx = _autotune_search_context(session, 0, 0.0)
    finalist = _autotune_strategy_call(session) do
        autotune_finalist(strategy, session.strategy_state, final_ctx)
    end
    finalist isa Int || throw(ArgumentError("autotune_finalist must return an Int, got $(typeof(finalist))"))
    0 <= finalist <= length(history) ||
        throw(ArgumentError("autotune_finalist returned $finalist for $(length(history)) trials"))
    finalist == 0 && return costs, Dict{String,Int}(), Dict{String,AutotuneValue}(), Inf
    observed = history[finalist].observed
    best = Dict{String,Int}(session.sites[o] => i for (o, i) in enumerate(observed) if i != 0)
    return costs, best, trial_values[finalist], history[finalist].cost
end

# Start an SPMD session (every rank calls `autotune` at the same point). Each
# rank runs the whole search itself, from the same plans, so check that every
# rank tunes the same benchmark with the same configuration, and replace each
# rank's generator with one seeded from rank 0's: a benchmark may legitimately
# see a different default RNG on each rank. Every rank draws once, so a
# supplied `rng` advances identically everywhere. Also gather the hardware
# facts that become part of every key.
function _autotune_start_uniform!(session, f, args)
    accel = session.accel
    config = session.config
    seed = rand(session.rng, UInt64)
    root = session.root
    root_id = string(@lock(AUTOTUNE_LOCK, _autotune_portable_name(session.rootfile)), ':',
        root.name, ':', root.line)
    config_id = repr((autotune_strategy_id(config.strategy), config.trials, config.samples, config.warmup,
        config.seconds, config.block_sizes, config.block_scales, config.assignments,
        config.margin, config.confirm_samples, config.confirm_max_samples,
        config.confirm_confidence, config.max_tiles_per_proc,
        config.min_tile_elements, config.deadline_factor, config.compile_allowance,
        config.max_tile_elements, config.block_candidates,
        [autotune_placement_name(p) for p in config.placements], session.abort))
    AUTOTUNE_SPMD_RANK[] = autotune_rank(accel)
    seq = _autotune_next_seq!(session)
    gathered = autotune_gather(accel, (seq, root_id, config_id, seed, _autotune_local_facts()))
    verdict = nothing
    if autotune_rank(accel) == 0
        problems = _autotune_check_seq!(String[], gathered)
        differ = [r - 1 for (r, g) in enumerate(gathered)
                  if g[2] != gathered[1][2] || g[3] != gathered[1][3]]
        isempty(differ) || push!(problems, "autotune was called with a different benchmark or " *
            "configuration on rank(s) $(join(differ, ", ")) than on rank 0")
        verdict = (join(problems, "; "), seed, [g[5] for g in gathered])
    end
    msg, shared_seed, facts = autotune_bcast(accel, verdict)::Tuple{String,UInt64,Vector{Vector{String}}}
    isempty(msg) || throw(AutotuneRankError(msg))
    session.rng = Random.Xoshiro(shared_seed)
    _autotune_set_facts!(accel, facts)
    if CHECK_UNIFORMITY[] && autotune_rank(accel) == 0
        # AGENTS.md lesson 53: checks inflated a short benchmark 19x.
        @warn "Autotuning with uniformity checks enabled (`check_uniformity!(true)`): the measured costs include the checks' cross-rank traffic, so they may not reflect production runs"
    end
    session.started = time_ns()
    return
end

"""
    autotune(f, args...; setup=nothing, teardown=nothing, kwargs...) -> AutotuneResult

Repeatedly benchmark application code and learn a complete configuration of
`AutoBlocks()`/implicit block sizes, `assignment=:arbitrary`, and explicit
`Dagger.autotune_decide` calls. `setup(args...)` and `teardown(args...)` run outside the
timer for every invocation, including warmups; teardown also runs on failure.
Submitted Dagger tasks are awaited before timing ends. Other asynchronous work
must be synchronized by `f`.

Keywords:
- `strategy=:random`: how to explore. `:random`, `:grid`, `:halving`
  (successive halving) or `:coordinate` (coordinate descent), or a strategy
  object such as `Dagger.GridSearch(order=:lexicographic)` (see "Search
  strategies" in the manual).
- `trials=32`, `samples=3`, and `warmup=1` untimed evaluations per
  configuration. A trial's cost is the median of its samples.
- `seconds=Inf`: a time budget, checked between trials. It includes the
  confirmation round, below.
- `rng=copy(Random.default_rng())`: a private copy, so `Random.seed!` makes
  training reproducible without training consuming the application's random
  stream.
- `block_scales=[0.5,1,2]`: scaled versions of the default block size, among the
  automatic block-size candidates.
- `block_sizes=[]`: explicit block-size tuples. When nonempty, they *replace*
  the automatic candidates; the default heuristic's block size is always kept.
- `assignments=[:arbitrary,:cyclicrow,:cycliccol,:blockrow,:blockcol]`.
- `max_tiles_per_proc=64`, `min_tile_elements=16384`, `max_tile_elements=0`
  (no bound): bounds on automatic block-size candidates. The default heuristic
  and explicit `block_sizes` are exempt.
- `block_candidates=nothing`: a `Dagger.AutotuneBlockCandidates` generator,
  replacing the candidates `block_sizes` and `block_scales` describe.
- `placements=[]`: user placements (`Dagger.AutotunePlacement`), tuned
  alongside `assignments`.
- `margin=0.05`, `confirm_samples=5`, `confirm_max_samples=30`,
  `confirm_confidence=0.95`: the adoption rule, below.
- `deadline_factor=10`, `compile_allowance=10.0`: the per-evaluation deadline,
  below.

All but `rng`, `setup` and `teardown` can also be set process-wide with
`Dagger.autotune_configure!` or the `autotune_config` preference. Training doesn't
change the global enable flag.

Adoption: trial 1 measures the default configuration. The best configuration
replaces it only if its cost is at most `(1 - margin)` times the default's in
training, and a confirmation round then shows that it is that much faster.
The round evaluates pairs of the default and the best configuration, in
alternation, until the pairs settle the question: the best configuration is
adopted once a distribution-free confidence bound (at level
`confirm_confidence`, over the whole round) for the median of its time ratio
to the default lies below `1 - margin`, and rejected once that bound lies
above it, or once neither can happen within `confirm_max_samples` pairs. It
runs at least `confirm_samples` pairs (`0` skips confirmation and adopts on the
training margin alone). A clear, consistent difference resolves in about 6
pairs; noisy measurements take more, and a difference that the noise does not
resolve by the cap is not adopted. With a finite `seconds`, exploration stops
early enough for `confirm_samples` pairs to fit in the budget, estimating
their cost from the measured costs of the default and of the best
configuration so far, plus the time trial 1 spent in setup and teardown. Time
is held back even if no winner emerges. Like the budget itself, the estimate
is checked between trials, so it can be exceeded by about one trial or a
misestimate. Further pairs run only while the budget allows; a round the
budget ends unresolved does not adopt. A rejected default loses to any configuration that was
not rejected, without confirmation. When nothing is adopted, the call paths
this session trained replay the defaults, overriding choices learned earlier on
them or on a shorter part of them. A session in which every configuration was
rejected changes nothing.

Deadline: after trial 1, an evaluation that takes longer than `deadline_factor`
times the default's cost (at least 10 ms) rejects its configuration. When the
deadline passes, the Dagger tasks submitted by that evaluation are cancelled
instead of awaited, and an error escaping `f` as a result counts as the
rejection. A configuration's first evaluation compiles it, so it is instead
held to `deadline_factor` times the default's first evaluation, and never to
less than `compile_allowance` seconds. `deadline_factor=Inf` disables the
deadline. Cancellation is cooperative: a task body that is already
running, and work on the calling task itself, run to completion. Before
teardown and the next evaluation, training waits (untimed) for such bodies,
so they cannot slow down later measurements.

Ordinary errors propagate; throwing `Dagger.AutotuneFailure()` rejects a configuration,
also from inside a Dagger task that `f` fetches. Failed Dagger tasks whose errors
do not escape `f` are ignored. Explicit `Blocks(...)` and named assignments such
as `:cyclicrow` are respected; `assignment=:arbitrary` means "no preference" and
is tuned whether passed explicitly or by default. Repeated sites in loops share
a decision; distinct call chains have independent decisions. Custom candidate
lists must match during replay; built-in block sizes and placements replay
without repeating session keywords.

Under SPMD (MPI) execution, every rank calls `Dagger.autotune` at the same point, on
its main task, and runs the same search: decisions on the main task are made
identically on every rank (one shared seed), and each evaluation's cost is the
slowest rank's time. Decisions inside Dagger tasks or Julia child tasks use
their defaults. There is no cancellation: an evaluation past its deadline runs
to completion and is then rejected. `Dagger.AutotuneFailure` on any rank rejects the
configuration on every rank. If the ranks disagree (different arguments or
decisions), or some but not all ranks fail with an ordinary error, every rank
throws the same [`Dagger.AutotuneRankError`](@ref) and the session ends; with
`mpi_abort=true`, the whole job is aborted instead. Ranks wait for each other
at the start and end of every evaluation; such a wait is reported as a hang
after the larger of 3 times MPI's deadlock timeout
(`JULIA_DAGGER_MPI_TIMEOUT_PERIOD`) and `mpi_wait_factor` (default 20) times
the default configuration's first evaluation, so that slow candidates are not
mistaken for hangs and real hangs are still reported.
"""
function autotune(f, args...; setup=nothing, teardown=nothing,
        rng::AbstractRNG=copy(Random.default_rng()), mpi_abort::Bool=false,
        mpi_wait_factor::Real=AUTOTUNE_MPI_WAIT_FACTOR, kwargs...)
    # A finite factor: an infinite wait would turn a real hang into silence.
    isfinite(mpi_wait_factor) && mpi_wait_factor >= 0 ||
        throw(ArgumentError("mpi_wait_factor must be finite and nonnegative"))
    AUTOTUNE_SESSION[] === nothing || throw(ArgumentError("nested autotune sessions are unsupported"))
    accel = current_acceleration()
    uniform = uniform_execution(accel)
    if uniform && !_autotune_on_main_task()
        throw(ArgumentError("under SPMD (MPI) execution, autotune must be called on the main task, outside any Dagger task"))
    end
    config = _autotune_config(AUTOTUNE_CONFIG[]; kwargs...)
    root = which(f, Tuple{map(typeof, args)...})
    rootfile = String(root.file)
    files = Dict{String,String}()
    if isfile(rootfile)
        rootfile = abspath(rootfile)
    else
        # A source-less entry point (e.g. the REPL) cannot be validated in a
        # later process, so its choices are kept in memory only.
        files["__source_unavailable__"] = ""
        # Stack frames name a relative source such as `REPL[1]` `./REPL[1]`.
        isabspath(rootfile) || startswith(rootfile, "./") || (rootfile = "./" * rootfile)
    end
    session = AutotuneSession(root, rootfile, config, rng, false, String[], Dict{String,Int}(),
        Dict{String,Int}(), Dict{String,Int}(), Dict{String,AutotuneValue}(), files,
        ReentrantLock(), uniform, accel, mpi_abort, time_ns(), 0, 0.0, 0.0, 0, UInt64(0), "",
        Float64(mpi_wait_factor), NaN)
    uniform && _autotune_start_uniform!(session, f, args)
    evaluate = deadline -> _autotune_evaluate(session, f, args, setup, teardown, deadline)
    Threads.atomic_add!(AUTOTUNE_SESSIONS, 1)
    try
        result, best_values = _autotune_train!(session, evaluate)
        _autotune_commit!(session, result, best_values)
        return result
    finally
        Threads.atomic_sub!(AUTOTUNE_SESSIONS, 1)
    end
end

# Search, then decide whether to adopt the finalist. `evaluate(deadline)` runs
# the benchmark once and returns its cost. Returns the result and the
# finalist's values at its sites.
function _autotune_train!(session, evaluate)
    config = session.config
    adopted = false
    confirm_default = confirm_best = NaN
    confirm_pairs = 0
    costs, best, best_values, best_cost = with(AUTOTUNE_SESSION => session) do
        _autotune_explore(session, evaluate)
    end
    # Trial 1 measured the default configuration. A winner replaces it
    # only if it beats it by `margin` in training and again in an
    # independent confirmation round (unless the default was rejected).
    default_cost = isempty(costs) ? Inf : costs[1]
    is_default = all(==(1), values(best))
    if isfinite(best_cost) && !is_default &&
            _autotune_beats(best_cost, default_cost, config.margin)
        if isfinite(default_cost) && config.confirm_samples > 0
            adopted, confirm_default, confirm_best, confirm_pairs = with(AUTOTUNE_SESSION => session) do
                _autotune_confirm!(session, evaluate, best, _autotune_deadline(config, default_cost))
            end
        else
            adopted = true
        end
    end
    result = AutotuneResult(costs, best_cost, best, length(session.sites), adopted,
        confirm_default, confirm_best, confirm_pairs,
        autotune_strategy_id(config.strategy), session.evaluations)
    return result, best_values
end

# Record what a session concluded in the process's learned choices.
function _autotune_commit!(session, result::AutotuneResult, best_values)
    default_cost = isempty(result.costs) ? Inf : result.costs[1]
    best_cost = result.best_cost
    lock(AUTOTUNE_LOCK)
    try
        # Every path this session trained replays what it concluded: the
        # winner where adopted, the default (index 1) everywhere else. An
        # explicit default entry, rather than a deletion, is needed twice
        # over. Replay tries the longest trained prefix first, so without
        # an entry here a shorter prefix trained on its own (the same leaf
        # under an inner function) would take over this path. And restore
        # is lazy and keeps only choices absent from the process, so it
        # would bring a deleted saved choice back. A session in which every
        # configuration failed measured nothing, the default included, and
        # leaves earlier choices alone.
        if isfinite(default_cost) || isfinite(best_cost)
            default_files = copy(session.files)
            # Restore rejects a nonfinite cost, and the default may have failed.
            marker_cost = isfinite(default_cost) ? default_cost : best_cost
            for site in session.sites
                AUTOTUNE_CHOICES[site] = AutotuneChoice(1, nothing, marker_cost, default_files)
            end
            AUTOTUNE_DIRTY[] |= !isempty(session.sites)
        end
        if result.adopted
            # Replace the complete winner together; independent per-site
            # minima can produce a configuration that was never measured.
            for (site, idx) in result.best_choices
                AUTOTUNE_CHOICES[site] = AutotuneChoice(idx, best_values[site], best_cost, copy(session.files))
            end
            AUTOTUNE_DIRTY[] |= !isempty(result.best_choices)
        end
    finally
        unlock(AUTOTUNE_LOCK)
    end
    return
end

function _autotune_saved_data()
    entries = Dict{String,Any}()
    for (site, choice) in AUTOTUNE_CHOICES
        # Source-less definitions (e.g. the REPL) can be learned in memory,
        # but cannot be safely validated in a subsequent Julia session.
        (isempty(choice.files) || haskey(choice.files, "__source_unavailable__")) && continue
        # Likewise placements that a later session could not look up by name.
        value = choice.value
        if value isa AutotunePlacement
            isequal(_autotune_registered_placement(autotune_placement_name(value)), value) || continue
        end
        entry = Dict{String,Any}("index" => choice.index, "cost" => choice.cost, "files" => choice.files)
        # Where each file was found when saving: a hint for validation if the
        # portable name cannot be resolved otherwise (never part of a key).
        paths = Dict{String,String}()
        for name in keys(choice.files)
            file = get(AUTOTUNE_LOCAL_FILES, name, nothing)
            file === nothing || (paths[name] = file)
        end
        isempty(paths) || (entry["paths"] = paths)
        if choice.value isa Symbol
            entry["assignment"] = String(choice.value)
        elseif choice.value isa AutotunePlacement
            entry["assignment"] = autotune_placement_name(choice.value)
        elseif choice.value isa Tuple
            entry["blocks"] = collect(choice.value)
        end
        entries[site] = entry
    end
    return Dict("version" => AUTOTUNE_DATA_VERSION, "code" => something(_autotune_code_id(), ""), "entries" => entries)
end

"""
    autotune_save!()

Write learned indices and source fingerprints to Dagger's `autotune_data`
local preference. Also called on Julia exit when training changed the data,
except in a process that is precompiling (e.g. a package's precompile workload).
Saved choices are restored on first use (enabling replay, a replayed
decision, or saving) unless `autotune_restore=false`; choices learned in the
current process take precedence over restored ones. Under SPMD (MPI)
execution only rank 0 writes, and only the collective `Dagger.autotune!(true)`
restores. With
`autotune_restore=false`, saving still keeps the saved choices this process
did not learn. A changed Dagger version
or installed tree, or changed application source on a trained path,
invalidates saved choices.
"""
function autotune_save!()
    accel = current_acceleration()
    uniform = uniform_execution(accel)
    if uniform
        # Every rank holds the same choices, and the ranks may share one
        # environment: only rank 0 writes. The rank recorded at the last
        # collective serves the exit hook even if MPI was finalized first.
        rank = AUTOTUNE_SPMD_RANK[] >= 0 ? AUTOTUNE_SPMD_RANK[] : autotune_rank(accel)
        rank == 0 || return nothing
    else
        # Merge saved choices first, or saving would discard those not yet restored.
        _autotune_ensure_restored!()
    end
    if _autotune_code_id() === nothing
        @warn "Dagger's version is unknown; learned autotuning choices were not saved" maxlog=1
        return nothing
    end
    lock(AUTOTUNE_LOCK) do
        data = _autotune_saved_data()
        # `autotune_restore=false` means "do not apply saved choices in this
        # process", not "erase them". Nothing was restored to merge above, so
        # keep the saved entries this process did not learn, as they are.
        # Under SPMD, restoring is collective and cannot happen here (rank 0
        # alone would change its replay table), so merge the same way.
        if uniform || !Preferences.load_preference(@__MODULE__, "autotune_restore", true)
            _autotune_keep_saved!(data, Preferences.load_preference(@__MODULE__, "autotune_data", nothing))
        end
        Preferences.set_preferences!(@__MODULE__, "autotune_data" => data; force=true)
        AUTOTUNE_DIRTY[] = false
    end
    return nothing
end

# Add `saved`'s entries to `data` where this process has no choice of its own.
# Saved data in another format or from another Dagger would not be restored
# by any process running this code, so it is not kept either.
function _autotune_keep_saved!(data, saved)
    saved isa AbstractDict || return data
    get(saved, "version", 0) == AUTOTUNE_DATA_VERSION || return data
    get(saved, "code", "") == data["code"] || return data
    entries = data["entries"]
    saved_entries = get(saved, "entries", nothing)
    saved_entries isa AbstractDict || return data
    for (site, entry) in saved_entries
        (haskey(entries, site) || haskey(AUTOTUNE_CHOICES, site)) && continue
        entries[site] = entry
    end
    return data
end

function _autotune_atexit()
    AUTOTUNE_DIRTY[] || return
    # Precompilation runs exit hooks too. A package whose precompile workload
    # trains must not write the active environment's preferences: building
    # an image is not the application run the choices are meant for.
    ccall(:jl_generating_output, Cint, ()) == 1 && return
    try
        autotune_save!()
    catch err
        @warn "Could not save autotuning preferences" exception=(err, catch_backtrace())
    end
end
_autotune_register_atexit!() =
    (AUTOTUNE_ATEXIT[] || Threads.atomic_xchg!(AUTOTUNE_ATEXIT, true) || atexit(_autotune_atexit); nothing)

# Restore once per process, on first use rather than in `__init__`: it needs
# the code identity and hashes the source files of every saved path. Training
# may already have run, so restored entries never replace choices learned in
# this process.
function _autotune_ensure_restored!()
    AUTOTUNE_RESTORED[] && return nothing
    @lock AUTOTUNE_LOCK begin
        if !AUTOTUNE_RESTORED[]
            # Set first: a failed restore is not retried on every decision.
            AUTOTUNE_RESTORED[] = true
            try
                if Preferences.load_preference(@__MODULE__, "autotune_restore", true)
                    _autotune_restore!(Preferences.load_preference(@__MODULE__, "autotune_data", nothing))
                end
            catch err
                @warn "Could not restore autotuning preferences" exception=(err, catch_backtrace())
            end
        end
    end
    return nothing
end

_autotune_restore!(data) = @lock AUTOTUNE_LOCK _autotune_restore_locked!(data)
function _autotune_restore_locked!(data)
    for (site, choice) in _autotune_parse_data(data, AUTOTUNE_CHOICES)
        AUTOTUNE_CHOICES[site] = choice
    end
end

# The valid entries of saved data, skipping the sites in `skip`. Caller holds
# `AUTOTUNE_LOCK`. Entries that fail validation are reported once per process
# (`_autotune_warn_invalid`); nothing is collected while every entry is valid.
function _autotune_parse_data(data, skip=nothing)
    parsed = Dict{String,AutotuneChoice}()
    data isa AbstractDict || return parsed
    entries = get(data, "entries", nothing)
    entries isa AbstractDict || return parsed
    if get(data, "version", 0) != AUTOTUNE_DATA_VERSION
        _autotune_warn_invalid(entries, skip, "they were saved in another format (version $(repr(get(data, "version", nothing))), now $AUTOTUNE_DATA_VERSION)")
        return parsed
    end
    code = _autotune_code_id()
    code === nothing && return parsed
    if get(data, "code", "") != code
        _autotune_warn_invalid(entries, skip, "they were trained with a different code identity (Dagger version or source tree: saved $(repr(get(data, "code", nothing))), now $(repr(code)))")
        return parsed
    end
    invalid = nothing
    count = 0
    for (site, entry) in entries
        skip !== nothing && haskey(skip, site) && continue
        choice = _autotune_parse_entry(site, entry)
        if choice isa AutotuneChoice
            parsed[site] = choice
        elseif choice !== nothing
            invalid === nothing && (invalid = Dict{String,String}())
            name, reason = choice
            invalid[name] = reason
            count += 1
        end
    end
    invalid === nothing || _autotune_warn_invalid(count, invalid, _autotune_invalid_reason(invalid))
    return parsed
end
const AUTOTUNE_UNREGISTERED = "not registered"
function _autotune_invalid_reason(invalid::Dict{String,String})
    reasons = String[]
    any(!=(AUTOTUNE_UNREGISTERED), values(invalid)) &&
        push!(reasons, "the source files they were trained against changed or are missing")
    any(==(AUTOTUNE_UNREGISTERED), values(invalid)) &&
        push!(reasons, "they use placements that are not registered in this process (see `Dagger.autotune_register_placement!`)")
    return join(reasons, "; or ")
end
# An entry's choice, `(file, "changed" | "missing")` for the first of its files
# that no longer validates, or `nothing` if it is malformed.
function _autotune_parse_entry(site, entry)
    try
        files = Dict{String,String}(entry["files"])
        isempty(files) && return nothing
        hints = get(entry, "paths", nothing)
        for (name, digest) in files
            hint = hints isa AbstractDict ? get(hints, name, nothing) : nothing
            file = _autotune_local_file(name, hint)
            file === nothing && return (name, "missing")
            _autotune_file_hash(file) == digest || return (name, "changed")
        end
        index, cost = Int(entry["index"]), Float64(entry["cost"])
        index > 0 && isfinite(cost) || return nothing
        value = if haskey(entry, "assignment")
            name = String(entry["assignment"])
            a = Symbol(name)
            if a in AUTOTUNE_BUILTIN_PLACEMENTS
                a
            else
                # Never evaluated from preferences: only a placement this
                # process registered under that name.
                p = _autotune_registered_placement(name)
                p === nothing && return ("placement \"$name\"", AUTOTUNE_UNREGISTERED)
                p
            end
        elseif haskey(entry, "blocks")
            bs = Tuple(Int.(entry["blocks"]))
            all(>(0), bs) || return nothing
            bs
        else
            nothing
        end
        return AutotuneChoice(index, value, cost, files)
    catch err
        @warn "Ignoring invalid autotuning entry" site exception=(err, catch_backtrace())
        return nothing
    end
end

# Saved choices that fail validation replay defaults, which is otherwise
# indistinguishable from never having trained: say so, once per process.
function _autotune_warn_invalid(entries::AbstractDict, skip, reason)
    AUTOTUNE_INVALID_WARNED[] && return
    files = Dict{String,String}()
    count = 0
    for (site, entry) in entries
        skip !== nothing && haskey(skip, site) && continue
        count += 1
        names = entry isa AbstractDict ? get(entry, "files", nothing) : nothing
        names isa AbstractDict && for name in keys(names)
            files[String(name)] = ""
        end
    end
    count == 0 || _autotune_warn_invalid(count, files, reason)
    return
end
function _autotune_warn_invalid(count::Int, files::Dict{String,String}, reason)
    Threads.atomic_xchg!(AUTOTUNE_INVALID_WARNED, true) && return
    names = sort!([isempty(why) ? name : "$name ($why)" for (name, why) in files])
    length(names) > 10 && (names = push!(names[1:10], "… and $(length(names) - 10) more"))
    @warn "Ignoring $count saved autotuning choice$(count == 1 ? "" : "s"): $reason. Their call sites use defaults until retrained." files=names
    return
end

# Called from `__init__`: reset state a precompile workload may have left in
# the image. Nothing here may read the source tree, which can be absent, or
# compute the code identity; restore and the exit hook are lazy too.
function autotune_init!()
    empty!(AUTOTUNE_CHOICES)
    empty!(AUTOTUNE_FILE_HASHES)
    empty!(AUTOTUNE_BASE_FILES)
    empty!(AUTOTUNE_PORTABLE_NAMES)
    empty!(AUTOTUNE_LOCAL_FILES)
    empty!(AUTOTUNE_PROJECT_ROOTS)
    empty!(AUTOTUNE_TRACES)
    empty!(AUTOTUNE_ENVIRONMENTS)
    AUTOTUNE_ENABLED[] = false
    AUTOTUNE_DIRTY[] = false
    AUTOTUNE_RESTORED[] = false
    AUTOTUNE_INVALID_WARNED[] = false
    AUTOTUNE_ATEXIT[] = false
    AUTOTUNE_CODE_ID[] = nothing
    AUTOTUNE_CODE_ID_READY[] = false
    AUTOTUNE_UNIFORM_REPLAY[] = false
    AUTOTUNE_UNIFORM_RESTORED[] = false
    AUTOTUNE_RANK_FACTS[] = nothing
    AUTOTUNE_SPMD_RANK[] = -1
    try
        # Absent in the common case: then nothing is parsed, so loading Dagger
        # compiles nothing here (the parser for a `Dict{Any,Any}` default cost
        # ~0.2 s of every `using Dagger`).
        prefs = Preferences.load_preference(@__MODULE__, "autotune_config", nothing)
        prefs === nothing || _autotune_load_config!(prefs)
    catch err
        @warn "Could not load autotuning configuration preferences" exception=(err, catch_backtrace())
    end
    return nothing
end

# Apply the `autotune_config` preference. TOML stores symbols as strings. An
# invalid entry must neither fail `using Dagger` nor discard the valid ones:
# apply the whole table if it validates, otherwise each entry on its own,
# warning about (and skipping) those that do not.
#
# This runs in `__init__` whenever the preference is set, so it must not
# compile anything there: every setting is passed, converted to its field's
# type, in one fixed positional call (a splat of the table's own keys compiled
# a new keyword call for every combination of keys and value types; a keyword
# call would also compile again for each strategy type), and the precompile
# workload runs it for the table type TOML produces.
const AUTOTUNE_CONFIG_KEYS = ("strategy", "trials", "samples", "warmup", "seconds",
    "block_sizes", "block_scales", "assignments", "margin", "confirm_samples",
    "confirm_max_samples", "confirm_confidence",
    "max_tiles_per_proc", "min_tile_elements", "deadline_factor", "compile_allowance",
    "max_tile_elements")
function _autotune_config_from(base::AutotuneConfig, prefs::AbstractDict)
    for k in keys(prefs)
        String(k) in AUTOTUNE_CONFIG_KEYS || throw(ArgumentError("unknown autotune_config key \"$k\""))
    end
    get_int(k, default) = haskey(prefs, k) ? Int(prefs[k])::Int : default
    get_float(k, default) = haskey(prefs, k) ? Float64(prefs[k])::Float64 : default
    strategy = haskey(prefs, "strategy") ?
        _autotune_strategy(Symbol(prefs["strategy"]::AbstractString)) : base.strategy
    block_sizes = haskey(prefs, "block_sizes") ?
        Vector{Int}[Int[x for x in bs] for bs in prefs["block_sizes"]] : base.block_sizes
    block_scales = haskey(prefs, "block_scales") ?
        Float64[x for x in prefs["block_scales"]] : base.block_scales
    assignments = haskey(prefs, "assignments") ?
        Symbol[Symbol(a::AbstractString) for a in prefs["assignments"]] : base.assignments
    return _autotune_make_config(strategy, get_int("trials", base.trials),
        get_int("samples", base.samples), get_int("warmup", base.warmup),
        get_float("seconds", base.seconds), block_sizes, block_scales, assignments,
        get_float("margin", base.margin),
        get_int("confirm_samples", base.confirm_samples),
        get_int("confirm_max_samples", base.confirm_max_samples),
        get_float("confirm_confidence", base.confirm_confidence),
        get_int("max_tiles_per_proc", base.max_tiles_per_proc),
        get_int("min_tile_elements", base.min_tile_elements),
        get_float("deadline_factor", base.deadline_factor),
        get_float("compile_allowance", base.compile_allowance),
        get_int("max_tile_elements", base.max_tile_elements), base.block_candidates,
        base.placements)
end
function _autotune_load_config!(@nospecialize(prefs))
    if !(prefs isa AbstractDict)
        @warn "Ignoring the `autotune_config` preference: expected a table" prefs
        return nothing
    end
    isempty(prefs) && return nothing
    config = AUTOTUNE_CONFIG[]
    try
        config = _autotune_config_from(config, prefs)
    catch
        for k in sort!(collect(keys(prefs)))
            try
                config = _autotune_config_from(config, Dict{String,Any}(String(k) => prefs[k]))
            catch err
                @warn "Ignoring invalid `autotune_config` preference entry" key=k value=prefs[k] exception=err
            end
        end
    end
    AUTOTUNE_CONFIG[] = config
    return nothing
end
