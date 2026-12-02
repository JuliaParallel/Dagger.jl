abstract type DataDepsScheduler end

### DAG Analysis ###

Base.length(spec::DAGSpec) = nv(spec.g)
Base.isempty(spec::DAGSpec) = length(spec) == 0

function dag_add_task!(dspec::DAGSpec, tspec::DTaskSpec, task::DTask)
    # Check if this task depends on any other tasks within the DAG,
    # which we are not yet ready to handle (a within-DAG dependency: bail out)
    _any_arg(_arg -> _depends_on_dag_task(dspec, value(_arg)), tspec.fargs) && return false

    add_vertex!(dspec.g)
    id = nv(dspec.g)

    # Record function signature
    dspec.id_to_functype[id] = chunktype(tspec.fargs[1])
    argtypes = sizehint!(DatadepsArgSpec[], length(tspec.fargs))
    _foreach_arg(_arg -> _push_argspecs!(argtypes, raw_position(_arg), value(_arg)), tspec.fargs)
    dspec.id_to_argtypes[id] = argtypes
    dspec.id_to_scope[id] = @something(tspec.options.compute_scope,
                                       tspec.options.scope,
                                       DefaultScope())

    # FIXME: Record syncdeps
    dspec.id_to_uid[id] = task.uid
    dspec.uid_to_id[task.uid] = id
    dspec.id_to_spec[id] = tspec
    dspec.id_to_task[id] = task

    return true
end

# Visit a task's arguments. A typed spec's arguments are a heterogeneous `Tuple`,
# whose elements a `for` loop sees as `Any`; `map` unrolls it, so each call is
# specialized on that argument's type (cf. `map_or_ntuple` in `distribute_task!`).
# `f::F` forces specializing on the closure: Julia does not specialize on a
# function argument that is only passed along, so `map` was a dynamic call whose
# result was boxed.
_foreach_arg(f::F, fargs::Vector{Argument}) where {F} = foreach(f, fargs)
_foreach_arg(f::F, fargs::Tuple) where {F} = (map(f, fargs); nothing)
_any_arg(f::F, fargs::Vector{Argument}) where {F} = any(f, fargs)
_any_arg(f::F, fargs::Tuple) where {F} = any(map(f, fargs))

# Function barriers for `dag_add_task!`: `value(_arg)` is not inferrable for an
# untyped spec, so each argument is handled by a method specialized on its
# concrete type. Destructuring `unwrap_inout`'s result and iterating its deps on
# an `Any` cost a generic `indexed_iterate`/`getfield` dispatch per dependency,
# and was most of what was left of building a `DAGSpec` once aliasing was
# prefetched.
function _depends_on_dag_task(dspec::DAGSpec, v)
    arg, deps = unwrap_inout(v)
    arg isa DTask || return false
    isempty(deps) && return false
    return haskey(dspec.uid_to_id, arg.uid)
end
function _push_argspecs!(argtypes::Vector{DatadepsArgSpec}, pos, v)
    arg, deps = unwrap_inout(v)
    for (dep_mod, readdep, writedep) in deps
        if arg isa DTask
            #= TODO: Re-enable this when we can handle within-DAG dependencies
            if arg.uid in keys(dspec.uid_to_id)
                # Within-DAG dependency
                arg_id = dspec.uid_to_id[arg.uid]
                push!(dspec.id_to_argtypes[arg_id], DatadepsArgSpec(pos, DTaskDAGID{arg_id}, dep_mod, UnknownAliasing()))
                add_edge!(dspec.g, arg_id, id)
                continue
            end
            =#

            # External DTask, so fetch this and track it as a raw value
            arg = fetch(arg; raw=true)
        end
        # FIXME: Generate syncdeps and add edges
        _push_argspec!(argtypes, pos, arg, dep_mod)
    end
    return
end
# A second barrier: the result of `fetch(...; raw=true)` is not inferrable either.
_push_argspec!(argtypes::Vector{DatadepsArgSpec}, pos, arg, dep_mod) =
    push!(argtypes, DatadepsArgSpec(pos, typeof(arg), dep_mod, aliasing(arg, dep_mod)))
function dag_build_edges!(dag_spec::DAGSpec)
    # Naively build edges based on exact argument comparisons (no aliasing)
    arg_writes = Dict{Any,Int}()
    for idx in 1:nv(dag_spec.g)
        task_spec = dag_spec.id_to_spec[idx]

        # Get the raw arguments for this task
        task_raw_args = Vector{Any}()
        for arg in task_spec.fargs
            arg, deps = unwrap_inout(arg)
            for (dep_mod, readdep, writedep) in deps
                # Get the raw argument
                raw_arg = arg isa DTask ? fetch(arg; raw=true) : arg

                # Did any previous task write to this argument?
                if haskey(arg_writes, raw_arg) && arg_writes[raw_arg] != idx
                    prev_task_id = arg_writes[raw_arg]
                    add_edge!(dag_spec.g, prev_task_id, idx)
                end

                if writedep
                    # Record this write
                    arg_writes[raw_arg] = idx
                end
            end
        end
    end
end
function dag_has_task(dspec::DAGSpec, task::DTask)
    return task.uid in keys(dspec.uid_to_id)
end

### DAGSpec Equivalence (scheduler-dispatched) ###

"""
    datadeps_dag_equivalent(scheduler, dspec1::DAGSpec, dspec2::DAGSpec) -> Bool

Returns `true` if a schedule cached for `dspec2` may safely be reused for
`dspec1`, as judged by `scheduler`. This is the top-level entry point used by
`distribute_tasks!` when looking up a cached schedule.

The default implementation requires:
- Same number of vertices and edges in the dependency graph
- Identical edge sets (per-vertex `outneighbors`)
- Per-vertex agreement on function type and on each task's compute scope
- Per-vertex agreement on the multiset of argspecs, compared via
  `datadeps_argspec_equivalent`

Schedulers that want completely custom matching (or want to opt out of caching
entirely) can override this directly. Schedulers that only want to tweak how
individual arguments are compared should instead override
`datadeps_argspec_equivalent` or `datadeps_ainfo_equivalent`.
"""
function datadeps_dag_equivalent(scheduler::DataDepsScheduler,
                                 dspec1::DAGSpec, dspec2::DAGSpec)
    # Graph shape
    nv(dspec1.g) == nv(dspec2.g) || return false
    ne(dspec1.g) == ne(dspec2.g) || return false

    @inbounds for id in 1:nv(dspec1.g)
        # outneighbors covers all edges; inneighbors would be redundant
        outneighbors(dspec1.g, id) == outneighbors(dspec2.g, id) || return false

        # Function type must match exactly
        dspec1.id_to_functype[id] === dspec2.id_to_functype[id] || return false

        # Per-task compute scope must match (different scopes can produce
        # different schedules and must not be aliased)
        dspec1.id_to_scope[id] == dspec2.id_to_scope[id] || return false

        # Argspecs must match as a multiset (Deps can put multiple argspecs at
        # the same position)
        _argspecs_equivalent(scheduler,
                             dspec1.id_to_argtypes[id],
                             dspec2.id_to_argtypes[id]) || return false
    end

    return true
end

# Backwards-compatible default `==`: use the no-scheduler default (i.e. as if
# all schedulers behaved like the base `DataDepsScheduler`). The runtime path
# in `distribute_tasks!` calls `datadeps_dag_equivalent` directly.
Base.:(==)(dspec1::DAGSpec, dspec2::DAGSpec) =
    datadeps_dag_equivalent(_DefaultEquivalenceScheduler(), dspec1, dspec2)

# A private marker scheduler used to provide a default for `Base.:(==)` on
# `DAGSpec`. Not exported and not intended for direct use.
struct _DefaultEquivalenceScheduler <: DataDepsScheduler end

"""
    datadeps_argspec_equivalent(scheduler,
                                a1::DatadepsArgSpec,
                                a2::DatadepsArgSpec) -> Bool

Returns `true` if argspecs `a1` and `a2` are interchangeable for the purposes
of `scheduler`'s cached-schedule lookup. The default requires equal positions,
equal value types, equal dep_mods, and structurally-equivalent ainfos (per
`datadeps_ainfo_equivalent`).
"""
function datadeps_argspec_equivalent(scheduler::DataDepsScheduler,
                                     a1::DatadepsArgSpec, a2::DatadepsArgSpec)
    a1.pos == a2.pos || return false
    a1.value_type === a2.value_type || return false
    a1.dep_mod === a2.dep_mod || return false
    return datadeps_ainfo_equivalent(scheduler, a1.ainfo, a2.ainfo)
end

"""
    datadeps_ainfo_equivalent(scheduler,
                              a1::AbstractAliasing,
                              a2::AbstractAliasing) -> Bool

Returns `true` if aliasings `a1` and `a2` are interchangeable for the purposes
of `scheduler`'s cached-schedule lookup. The default uses
`equivalent_structure`, which compares shape/strides/lengths while ignoring
absolute pointer addresses, enabling reuse across re-allocations.

Schedulers can override this to choose a different equivalence strategy, e.g.
pointer-identical (strictest), locality-only (memory-space only), or fully
permissive.
"""
datadeps_ainfo_equivalent(::DataDepsScheduler,
                          a1::AbstractAliasing, a2::AbstractAliasing) =
    equivalent_structure(a1, a2)

# Compare two argspec vectors as multisets, since `Deps` can place multiple
# argspecs at the same position. We pair each argspec in `as1` with a not-yet-
# matched argspec in `as2`; both lists must be exhausted simultaneously.
function _argspecs_equivalent(scheduler::DataDepsScheduler,
                              as1::Vector{DatadepsArgSpec},
                              as2::Vector{DatadepsArgSpec})
    length(as1) == length(as2) || return false
    n = length(as1)
    n == 0 && return true
    matched = falses(n)
    @inbounds for a1 in as1
        found = false
        for j in 1:n
            matched[j] && continue
            if datadeps_argspec_equivalent(scheduler, a1, as2[j])
                matched[j] = true
                found = true
                break
            end
        end
        found || return false
    end
    return true
end

### Schedule Cache (scheduler-owned) ###

struct DAGSpecSchedule
    id_to_proc::Dict{Int, Processor}
    # Planned before every task had a runtime measurement (see
    # `datadeps_plan_informed`): the next equivalent region replans once
    # instead of reusing it, and replaces this entry.
    provisional::Bool
    DAGSpecSchedule(provisional::Bool=false) = new(Dict{Int, Processor}(), provisional)
end

"""
    datadeps_plan_informed(scheduler, dag_spec) -> Bool

Whether a plan `scheduler` computes for `dag_spec` now rests on real
measurements. The default is `true`.

A plan that does not is still used, but it is cached as provisional: the next
equivalent region replans once and replaces it, so a DAG shape is planned at
most twice. That matters because plans are cached for the life of the process
and the first call of a region is exactly when its kernels have never run: the
cost-model planners then see the placeholder `GREEDY_DEFAULT_RUNTIME_NS` (1 s)
for every task, which dwarfs every transfer, so the plan only balances task
counts -- and that plan used to be reused forever.
"""
# N.B. `dag_spec` is untyped for the same reason as `datadeps_schedule_task`'s
# trailing arguments: a wrapper scheduler's method conventionally leaves them
# untyped, and a typed one here would make every such call ambiguous.
datadeps_plan_informed(::DataDepsScheduler, dag_spec) = true

# Whether every distinct task signature in `dag_spec` has a runtime measured on
# some processor -- the last tier of the `CostSummary`'s chain, so a task that
# fails this check is costed at `GREEDY_DEFAULT_RUNTIME_NS` everywhere.
function _eft_plan_informed(dag_spec::DAGSpec)
    summary = global_cost_summary()
    checked = Set{UInt}()
    for k in 1:nv(dag_spec.g)
        spec = dag_spec.id_to_spec[k]
        f = _eft_unwrap_arg(spec.fargs[1])
        sig = Sch.signature(f, map(_eft_unwrap_arg, _eft_tail_args(spec.fargs)))
        sig.hash in checked && continue
        push!(checked, sig.hash)
        runtime_estimate(summary, sig.hash) === nothing && return false
    end
    return true
end

# Per-scheduler-type cache. Each entry in the inner Vector is a (DAGSpec =>
# DAGSpecSchedule) pair recorded by a prior call. The outer Dict partitions
# the cache by `typeof(scheduler)` so schedulers don't contaminate each other.
# It is shared by every task in the process: a plan depends on the structure
# of the DAG, not on which task submitted it. A task-local cache made every
# region submitted from a new task (`Threads.@spawn`, `@async`, a region inside
# a Dagger task) plan again from scratch. Hold `DATADEPS_DAG_SPECS_LOCK` while
# reading or appending to any cache vector. `__init__` empties it, so nothing
# planned during precompilation is baked into the image.
const DATADEPS_DAG_SPECS = Dict{Type, Vector{Pair{DAGSpec, DAGSpecSchedule}}}()
const DATADEPS_DAG_SPECS_LOCK = ReentrantLock()

"""
    datadeps_schedule_cache(scheduler) -> Vector{Pair{DAGSpec, DAGSpecSchedule}}

Returns the schedule cache that `scheduler` should consult for prior schedules
and append newly-computed schedules to. The default implementation returns a
per-scheduler-type cache shared by every task in the process, so a region's
plan is computed once whichever task submits it. Dagger holds
`DATADEPS_DAG_SPECS_LOCK` while it scans or appends to the returned vector.

Override this to implement custom caching strategies (e.g., bounded LRU, no
cache at all, task-local cache).
"""
function datadeps_schedule_cache(scheduler::DataDepsScheduler)
    return @lock DATADEPS_DAG_SPECS_LOCK get!(Vector{Pair{DAGSpec, DAGSpecSchedule}},
                                              DATADEPS_DAG_SPECS, typeof(scheduler))
end

# Look `dag_spec` up in `schedule_cache`. Returns `(found, stale)`: `found` is a
# matching plan to reuse, or `nothing`; `stale` is a matching *provisional* plan,
# which the caller replans and then replaces via `_schedule_cache_store!`.
function _schedule_cache_find(scheduler::DataDepsScheduler, schedule_cache, dag_spec::DAGSpec)
    @lock DATADEPS_DAG_SPECS_LOCK for (other_spec, spec_schedule) in schedule_cache
        datadeps_dag_equivalent(scheduler, dag_spec, other_spec) || continue
        return spec_schedule.provisional ? (nothing, spec_schedule) : (spec_schedule, nothing)
    end
    return nothing, nothing
end

# The part of `dag_spec` a cached plan is matched on (see
# `datadeps_dag_equivalent`). The full spec also holds every task, its
# `DTaskSpec` and so its arguments; the cache lives as long as the process, so
# storing those pinned the data of the first region of each shape -- a
# benchmark rebuilding its arrays per trial kept one more trial's arrays alive
# under every caching scheduler, and Gray-Scott ran out of GPU memory.
#
# `DATADEPS_SCHEDULE_CACHE_FULL_SPECS[] = true` stores the full spec instead,
# for tests that take real `DAGSpec` fixtures from the cache.
const DATADEPS_SCHEDULE_CACHE_FULL_SPECS = Ref(false)
function _schedule_cache_key(dag_spec::DAGSpec)
    DATADEPS_SCHEDULE_CACHE_FULL_SPECS[] && return dag_spec
    key = DAGSpec()
    for _ in 1:nv(dag_spec.g)
        add_vertex!(key.g)
    end
    for v in 1:nv(dag_spec.g), w in outneighbors(dag_spec.g, v)
        add_edge!(key.g, v, w)
    end
    merge!(key.id_to_functype, dag_spec.id_to_functype)
    merge!(key.id_to_argtypes, dag_spec.id_to_argtypes)
    merge!(key.id_to_scope, dag_spec.id_to_scope)
    return key
end

# Cache `spec_schedule` for `dag_spec`, in place of `stale` if that is still there.
function _schedule_cache_store!(schedule_cache, dag_spec::DAGSpec,
                                spec_schedule::DAGSpecSchedule,
                                stale::Union{DAGSpecSchedule, Nothing})
    dag_spec = _schedule_cache_key(dag_spec)
    @lock DATADEPS_DAG_SPECS_LOCK begin
        idx = stale === nothing ? nothing : findfirst(p -> p.second === stale, schedule_cache)
        if idx === nothing
            push!(schedule_cache, dag_spec => spec_schedule)
        else
            schedule_cache[idx] = dag_spec => spec_schedule
        end
    end
    return
end


### JIT Schedulers ###

"""
    datadeps_schedule_task(scheduler, state, all_procs, all_scope, task_scope, spec, task)

Choose a processor for one task, at launch time.

The default exists for schedulers that implement only
`datadeps_schedule_dag_aot!`: an AOT pass is allowed to leave tasks unplanned,
and does so routinely — `dag_add_task!` stops at the first task consuming
another in-region task's result, and a per-partition build additionally stops
at a producer living in another partition. Those tasks still need a processor,
so they round-robin rather than raising a `MethodError`.
"""
# N.B. Every argument after `sched` is left untyped deliberately. A user
# scheduler's own method is conventionally written with untyped trailing
# arguments (see the `DataDepsScheduler` docs), so narrowing `spec`/`task` here
# would make this method *more* specific in those positions while being *less*
# specific in the first -- neither would dominate, and every such call would be
# an ambiguity error rather than dispatching to the user's method.
function datadeps_schedule_task(sched::DataDepsScheduler, state, all_procs, all_scope,
                                task_scope, spec, task)
    return datadeps_schedule_task(AOT_JIT_FALLBACK[], state, all_procs, all_scope,
                                  task_scope, spec, task)
end


# Default for user-defined schedulers with a zero-arg constructor. Schedulers
# that carry mutable state should specialize `similar` to return a fresh shard
# (used when hierarchical scheduling clones a scheduler per partition).
Base.similar(s::DataDepsScheduler) = typeof(s)()

"""
    DATADEPS_LOCALITY_BIAS[] -> Float64

How strongly Datadeps schedulers favor placing a task where its arguments
already have a current replica (`state.arg_current`), trading that off against
load-spreading. Ranges `0.0`–`1.0`:

- `0.0`: locality is ignored entirely. Every scheduler falls through to its
  original, locality-blind behavior *exactly* -- this is not merely "weighted
  toward zero", it is a genuine no-op path, so it doubles as the "before" leg
  of an A/B comparison and reproduces today's behavior bit-for-bit.
- `1.0`: never move data if a candidate holding it is otherwise viable.

Pure locality (an implicit `1.0`-only policy) is a degenerate scheduler: it
pins every tile to wherever it first landed and starves any processor that
didn't get there first. Every scheduler that consults this Ref blends it
against a load/cost term rather than letting it override placement outright,
which is why the default sits at `0.5` instead of `1.0`.

This matters more once `DataDepsState` outlives a single region (see
`PLAN.md`, phases 3+): a tile a prior region left on worker 3 is *not* back at
its origin the way a region barrier used to guarantee, and scheduling as though
it were manufactures exactly the cross-space movement this exists to avoid.

!!! warning "MPI/SPMD uniformity"
    This is a process-global `Ref` consulted during planning, which under
    uniform (SPMD/MPI) execution every rank replays -- so every rank must set
    it to the *same* value before planning a region. Unlike `state.arg_current`
    (a planning-time fact every rank derives identically from the same replayed
    program), nothing about `bias` is derived; it's an external knob, and a
    rank that reads a different value makes a different placement *decision*,
    not just a different measurement -- that's divergence, which under
    uniform execution is a deadlock, not a wrong answer. Every scheduler that
    reads this checks it with `check_uniform`, so a real mismatch raises
    rather than hangs when `Dagger.check_uniformity!(true)` is active; the
    check is otherwise a no-op (see `CHECK_UNIFORMITY`).
"""
const DATADEPS_LOCALITY_BIAS = Ref{Float64}(0.5)

"""
    datadeps_tracked_args(state::DataDepsState, spec::DTaskSpec) -> Vector{Tuple{ArgumentWrapper,Float64}}

For each argument in `spec.fargs`, resolves the `ArgumentWrapper`(s) that
`populate_task_info!` will derive for it later (one per `dep_mod`, for a
`Deps`-wrapped argument), paired with a locality weight: the argument's byte
size, doubled when the dependency is a write (`Out`/`InOut`). A write forces
every other replica of the same memory stale, so placing a writer on the wrong
side of an interconnect costs the move twice over -- once to bring the data to
where the write happens, and again because every previously-current replica
elsewhere is now garbage.

This is read-only with respect to `state`: unlike `populate_task_info!`, it
never generates a slot, allocates a `Chunk` for an argument Datadeps hasn't
seen yet, or registers aliasing info. An argument that is untracked --
`state.raw_arg_to_chunk` has no entry for it, meaning this is the *first* task
in the region to touch it -- is skipped outright: there is no data yet for
anywhere to be local *to*, so it correctly contributes no opinion rather than
a guess. Non-aliasing arguments (`type_may_alias` false) and arguments whose
`raw_arg_to_chunk` entry isn't itself a `Chunk` (e.g. a raw MPI wire value
under uniform execution) are skipped for the same reason: there is no `Chunk`
to size.

Building `ArgumentWrapper`s here duplicates work `populate_task_info!` repeats
moments later for the same task (including, under MPI, `check_uniform`'s
collective per wrapper) -- but scheduling runs *before* `populate_task_info!`,
so there is no cached answer yet to reuse. Callers that don't need locality
(bias `0`, or a region with only one memory space in play) must not call this
at all; see `datadeps_single_space`.

!!! note "Why the `haskey(state.raw_arg_to_chunk, arg)` branch is rank-uniform"
    Every branch above it (`type_may_alias`) is a pure function of `arg`'s
    *type*, so it can't diverge on identical arguments. The `haskey` check is
    a function of *state accumulated so far this region*, so it needs a
    little more: under uniform (SPMD/MPI) execution, every rank plans every
    task in the same region by replaying the identical program (the same
    `spawn_datadeps` body, the same `@spawn` calls, in the same order --
    that's the whole premise uniform execution runs on, not something this
    function introduces). `raw_arg_to_chunk` is populated by
    `populate_task_info!` for every prior task in that same replayed order, so
    at the point any given task is scheduled, its content -- and therefore
    this `haskey` result for any of that task's arguments -- is identical on
    every rank by construction, the same invariant that already lets
    `state.arg_owner`/`state.arg_current` be read here without a fresh
    collective per read. No additional `check_uniform` guard is added for this
    specific branch, since one only makes sense where ranks could plausibly
    disagree, and doing so on every tracked argument of every task would add a
    collective to a path `PLANNING_SCALING.md` already measured at ~21% of an
    MPI sweep at 4 ranks. `ArgumentWrapper`'s own `check_uniform(h, arg)` still
    runs for every wrapper actually constructed past this branch.
"""
function datadeps_tracked_args(state::DataDepsState, spec::DTaskSpec)
    out = Tuple{ArgumentWrapper,Float64}[]
    # N.B. Locality weighting is disabled entirely under uniform (SPMD/MPI)
    # execution, because the weights are derived from `datasize`, which is
    # deliberately NOT rank-uniform: `datasize(x::MPIRef) = x.size`, and
    # `ext/MPIExt.jl` documents that non-owning ranks carry a size-0
    # placeholder, calling that "harmless because `datasize` only feeds
    # cost-based placement, which uniform execution overrides".
    #
    # Feeding it into placement here breaks that invariant. `distribute_tasks!`
    # calls `select_processors_uniform!` to give every rank the *same ordered*
    # `all_procs`, and round-robin then advances the same index everywhere --
    # but a locality scan picking `best_idx` from rank-dependent weights picks a
    # *different* processor per rank. That diverges task placement, hence the
    # emitted transfers, hence the tag sequence: ranks deadlock on mismatched
    # tags rather than failing visibly. Measured: the pencil FFT on the flat
    # path at 4 ranks hangs with "Hit probable hang on recv".
    #
    # Re-enabling this needs a size that is metadata, known identically on every
    # rank (chunk domain extents x eltype size, say) rather than a property only
    # the owning rank can answer. Until then MPI keeps pre-locality placement,
    # which costs little in practice since locality is already inert under the
    # default hierarchical path (`partition_dag` fixes cross-worker placement
    # before any scheduler runs).
    uniform_execution() && return out
    for _arg in spec.fargs
        arg_pre_unwrap, deps = unwrap_inout(value(_arg))
        arg = arg_pre_unwrap isa DTask ? fetch(arg_pre_unwrap; raw=true) : arg_pre_unwrap
        type_may_alias(typeof(arg)) || continue
        haskey(state.raw_arg_to_chunk, arg) || continue
        arg_chunk = state.raw_arg_to_chunk[arg]
        arg_chunk isa Chunk || continue
        sz = Float64(datasize(arg_chunk))
        for (dep_mod, _readdep, writedep) in deps
            arg_w = ArgumentWrapper(arg_chunk, dep_mod)
            # N.B. `arg_current` may not exist yet even though `raw_arg_to_chunk`
            # does, e.g. for a `dep_mod` this particular task is the first to
            # use on an otherwise-seen argument (a fresh sub-region view).
            haskey(state.arg_current, arg_w) || continue
            push!(out, (arg_w, writedep ? 2sz : sz))
        end
    end
    return out
end

"""
    datadeps_locality_weights(state::DataDepsState, spec::DTaskSpec, all_procs) -> Dict{MemorySpace,Float64}

Bytes that would *not* have to move if the task were placed in each candidate
memory space: for every argument `datadeps_tracked_args` can resolve, credit
every space in `state.arg_current[arg_w]` (every space holding a fully-current
replica) with the argument's weight. An argument resident in more than one
space credits all of them -- being available at space A doesn't make it any
less available at space B.

Only spaces reachable by some processor in `all_procs` are ever inserted, so a
caller can safely index the result with `only(memory_spaces(candidate_proc))`
for any `candidate_proc in all_procs` and treat a missing key as zero (via
`get(weights, space, 0.0)`) without separately having to filter out spaces the
region can't actually use.

Order-independence note (MPI/SPMD rank uniformity): this only ever *adds into*
independent `Dict` entries keyed by `space`, so the result does not depend on
`Set`/`Dict` iteration order even though `arg_current` is a `Set` -- unlike,
say, `findmax` over a `Dict` or picking an arbitrary element as "the"
representative, summing contributions is commutative. See the schedulers below
for how the result is then turned into a single choice deterministically.
"""
function datadeps_locality_weights(state::DataDepsState, spec::DTaskSpec, all_procs)
    weights = Dict{MemorySpace,Float64}()
    valid_spaces = Set{MemorySpace}(only(memory_spaces(proc)) for proc in all_procs)
    for (arg_w, weight) in datadeps_tracked_args(state, spec)
        current = state.arg_current[arg_w]
        for space in current
            space in valid_spaces || continue
            weights[space] = get(weights, space, 0.0) + weight
        end
    end
    return weights
end

"""
    datadeps_single_space(all_procs) -> Union{MemorySpace,Nothing}

The one memory space shared by every processor in `all_procs`, or `nothing` if
they don't all agree on one. Used to make locality-aware placement a true
no-op -- not just an inexpensive one -- for a single-process/multithreaded
region: `memory_spaces(proc::ThreadProc)` is keyed by *process*
(`src/memory-spaces.jl`), so a one-process, N-thread run has exactly one
memory space, nothing is ever non-local, and there is nothing to gain (and
real per-task cost to lose) by computing locality weights at all.
"""
function datadeps_single_space(all_procs)
    isempty(all_procs) && return nothing
    space = only(memory_spaces(all_procs[1]))
    for idx in 2:length(all_procs)
        only(memory_spaces(all_procs[idx])) == space || return nothing
    end
    return space
end

mutable struct RoundRobinScheduler <: DataDepsScheduler
    proc_idx::Int
    locality_procs::Any
    locality_single_space::Bool
    driver_procs::Union{Nothing,AbstractVector{<:Processor}}
    driver_uniform::Bool
    avoid_driver::Bool
    RoundRobinScheduler() = new(1, nothing, false, nothing, false, false)
end
Base.similar(::RoundRobinScheduler) = RoundRobinScheduler()
"""
    is_driver_thread_proc(proc::Processor) -> Bool

Whether `proc` is reserved for the usual driver thread during uniform
Datadeps planning. Unscoped round-robin work prefers enabled processors that
are unmarked when any exist; an explicit scope keeps its requested processors.
MPIExt marks CPU thread 1 of each rank and delegates other processor kinds to
their inner hook. The main task normally plans on thread 1. With an interactive
pool that thread may be absent from Dagger's CPU list, so all listed CPU
threads remain eligible. Planning on another thread keeps this fixed policy.
"""
is_driver_thread_proc(::Processor) = false


"""
    datadeps_schedule_is_stateless(sched) -> Bool

Whether `datadeps_schedule_task` depends only on `sched`'s own counter, the
task's scope and the processor list, and never on the `DataDepsState` that
planning the *earlier* tasks mutates. Such a scheduler may be asked about a
task before the tasks ahead of it are planned (in order), which is what lets
`schedule_slot_window!` batch the slot aliasing exchanges of a window of tasks.
"""
datadeps_schedule_is_stateless(::DataDepsScheduler) = false
datadeps_schedule_is_stateless(::RoundRobinScheduler) = iszero(DATADEPS_LOCALITY_BIAS[])

# Processor vectors are region snapshots. Recompute for a new snapshot or
# execution mode, including a scheduler explicitly reused across regions.
function roundrobin_avoid_driver!(sched::RoundRobinScheduler, all_procs)
    uniform = uniform_execution()
    if sched.driver_procs !== all_procs || sched.driver_uniform != uniform
        sched.driver_procs = all_procs
        sched.driver_uniform = uniform
        avoid = false
        if uniform
            for proc in all_procs
                if default_enabled(proc) && !is_driver_thread_proc(proc)
                    avoid = true
                    break
                end
            end
        end
        sched.avoid_driver = avoid
    end
    return sched.avoid_driver
end

function datadeps_schedule_task(sched::RoundRobinScheduler, state::Union{DataDepsState,Nothing}, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    proc_idx = mod1(sched.proc_idx, length(all_procs))
    our_proc = all_procs[proc_idx]
    if task_scope === all_scope
        # all_procs is already limited to scope
    elseif task_scope === DefaultScope()
        # Common case: no user-specified scope. `DefaultScope()` is a shared
        # singleton, so `===` identifies it exactly. Its inner scope is
        # `AnyScope`, so `constrain(task_scope, all_scope)` can never be an
        # `InvalidScope` and the compatibility check is skippable; all that
        # remains of `proc_in_scope(proc, DefaultScope())` is its lone
        # `DefaultEnabledTaint`, i.e. `default_enabled(proc)`.
        # Under uniform execution the driver thread is skipped as well (see
        # `is_driver_thread_proc`), unless the list holds nothing else (one thread per
        # rank), where skipping would funnel every task to one rank. A task with a
        # scope of its own keeps whatever it names.
        avoid = roundrobin_avoid_driver!(sched, all_procs)
        skipped = 0
        while !default_enabled(our_proc) || (avoid && skipped < length(all_procs) - 1 && is_driver_thread_proc(our_proc))
            proc_idx = mod1(proc_idx + 1, length(all_procs))
            our_proc = all_procs[proc_idx]
            skipped += 1
        end
    else
        if isa(constrain(task_scope, all_scope), InvalidScope)
            throw(Sch.SchedulingException("Scopes are not compatible: $(all_scope), $(task_scope)"))
        end
        while !proc_in_scope(our_proc, task_scope)
            proc_idx = mod1(proc_idx + 1, length(all_procs))
            our_proc = all_procs[proc_idx]
        end
    end

    # Locality-aware placement. Ordered by cost: `bias == 0` and "only one
    # processor" are free checks that skip everything below, and the
    # single-space probe (the common single-process/multithreaded case) is
    # cached per-region so it's free after the first task too. `bias == 0`
    # must leave `proc_idx`/`our_proc` byte-for-byte as pure round robin would
    # -- it's both the correctness baseline (untouched round robin was already
    # correct) and the "before" leg of any A/B comparison. This is a hard
    # bypass (the whole block is skipped, not merely made to compute a zero
    # term), so `bias == 0` costs nothing beyond this one comparison.
    #
    # N.B. `bias` is a process-global `Ref` read during planning, which under
    # SPMD/MPI must agree across every rank or ranks place tasks differently
    # and desync (a diverging *decision*, not just a diverging measurement --
    # unlike `state.arg_current`, nothing about `bias` is derived from
    # rank-uniform planning state, so a rank-local override is a foot-gun with
    # no other guard against it). Checked once per region (cached the same way
    # as `locality_single_space`, not once per task) since `check_uniform` is
    # a collective under `CHECK_UNIFORMITY[]`.
    bias = DATADEPS_LOCALITY_BIAS[]
    # Structural AOT callers (LayeredScheduler) have no live replica state.
    # Preserve their round-robin ordering rather than consulting locality.
    if state !== nothing && bias > 0 && length(all_procs) > 1
        if sched.locality_procs !== all_procs
            sched.locality_procs = all_procs
            check_uniform(bias)
            sched.locality_single_space = datadeps_single_space(all_procs) !== nothing
        end
        if !sched.locality_single_space
            weights = datadeps_locality_weights(state, spec, all_procs)
            if !isempty(weights)
                # `argmax` is invariant to scaling by a positive constant, so
                # `score = bias * get(weights, space, 0.0)` (an earlier version
                # of this) picked the same processor for every `bias > 0`: the
                # "load" side of the blend was a literal zero, so there was
                # nothing for `bias` to trade off against and every positive
                # bias behaved like `1.0`, the degenerate always-pin policy
                # DATADEPS_LOCALITY_BIAS exists to avoid. To actually
                # interpolate, both terms need to be on the same [0,1] scale:
                # `locality` (resident bytes here, normalized by the most any
                # candidate has) against `staleness` (distance from the
                # rotation position round robin would have picked, normalized
                # by candidate count) -- `offset/n` is round robin's own
                # load-spreading proxy, since "the next one in rotation" *is*
                # round robin's entire load-balancing policy, not a separate
                # measurement bolted on.
                #
                # Scanned in rotation order (not `findmax` over `weights`) so
                # ties -- and `bias == 0`, see below -- resolve to whichever
                # candidate pure round robin would have picked, deterministically,
                # rather than depending on `Dict` iteration order (which would
                # not be rank-uniform under MPI).
                maxw = maximum(values(weights))
                if maxw > 0
                    best_idx = proc_idx
                    best_score = -Inf
                    n = length(all_procs)
                    for offset in 0:(n - 1)
                        idx = mod1(proc_idx + offset, n)
                        proc = all_procs[idx]
                        proc_in_scope(proc, task_scope) || continue
                        space = only(memory_spaces(proc))
                        locality = get(weights, space, 0.0) / maxw  # 1.0 = fully resident here
                        staleness = offset / n                      # 0.0 = round robin's own pick
                        score = bias * locality - (1 - bias) * staleness
                        if score > best_score
                            best_score = score
                            best_idx = idx
                        end
                    end
                    proc_idx = best_idx
                    our_proc = all_procs[proc_idx]
                end
            end
        end
    end

    proc_idx = mod1(proc_idx + 1, length(all_procs))
    sched.proc_idx = proc_idx
    return our_proc
end

# Fallback round-robin state for schedulers that only plan ahead. Task-local so
# the rotation is preserved across the tasks of one region without racing
# between the hierarchical path's concurrent per-partition scheduling tasks.
# The sequential (shared-state) path schedules every partition from one task,
# so there it is shared across partitions whose processor lists differ in
# length; `RoundRobinScheduler` wraps its index into each list for that reason.
const AOT_JIT_FALLBACK = TaskLocalValue{RoundRobinScheduler}(()->RoundRobinScheduler())

"""
    NaiveScheduler()

Places each task on whichever processor the *main* scheduler's cost model
(`Sch.estimate_task_costs`) ranks cheapest, given the live scheduler's current
per-processor pressure and the transfer cost of the task's chunk arguments.

"Naive" is about the horizon, not the model: each task is costed in isolation,
against the scheduler's state as it stands right now, with no memory of what
this same region decided for the previous task. Placing a hundred tasks in a
row therefore tends to place them all in the same "cheapest" spot, because
nothing that happened during planning has moved the pressure numbers -- only
tasks that have actually *run* do. Use [`UltraScheduler`](@ref) when the
region's own decisions should feed back into the next one.

!!! warning "Not usable under uniform (SPMD/MPI) execution"
    `estimate_task_costs` ranks processors using per-rank measurements
    (runtime estimates, `worker_transfer_rate`, chunk `datasize`) and
    breaks ties with `randperm!`. Under uniform execution every rank must
    reach an *identical* placement decision or the emitted transfers -- and
    hence the MPI tag sequence -- diverge, which deadlocks rather than
    producing a wrong answer. Rather than hang, this raises.
"""
struct NaiveScheduler <: DataDepsScheduler end
Base.similar(::NaiveScheduler) = NaiveScheduler()
function datadeps_schedule_task(sched::NaiveScheduler, state::DataDepsState, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    # Fail loudly instead of deadlocking; see the warning in the docstring.
    if uniform_execution()
        throw(Sch.SchedulingException("NaiveScheduler is not rank-uniform and cannot be used under uniform (SPMD/MPI) execution; use RoundRobinScheduler or UltraScheduler"))
    end

    # Restrict to processors this task is actually allowed to run on *before*
    # costing them. `estimate_task_costs` knows nothing about scopes, so
    # without this the cheapest-ranked processor could be one `task_scope`
    # excludes, and `distribute_task!` would then fail the region with an
    # `InvalidScope` -- a scheduler-chosen placement violating a user-stated
    # constraint, not a genuinely unsatisfiable one. Structured to avoid
    # allocating a filtered copy in the common cases (no per-task scope, or a
    # scope already equal to the region's).
    procs_in_scope = if task_scope === all_scope
        # `all_procs` is already limited to scope
        all_procs
    elseif task_scope === DefaultScope()
        # See `RoundRobinScheduler` for why `DefaultScope()` reduces to
        # `default_enabled` and needs no compatibility check.
        all(default_enabled, all_procs) ? all_procs : filter(default_enabled, all_procs)
    else
        if isa(constrain(task_scope, all_scope), InvalidScope)
            throw(Sch.SchedulingException("Scopes are not compatible: $(all_scope), $(task_scope)"))
        end
        filter(proc->proc_in_scope(proc, task_scope), all_procs)
    end
    if isempty(procs_in_scope)
        throw(Sch.SchedulingException("Scopes are not compatible: $(all_scope), $(task_scope)"))
    end

    # Prefer the chunk that reflects where an argument's data actually is over
    # `tochunk(value(arg))`, which is always the *origin* chunk. Under a
    # region barrier the origin was always correct (every argument starts each
    # region there), but once `state` persists across regions (see PLAN.md,
    # phases 3+) origin can be stale by the time this task is scheduled, and
    # costing the origin instead of the real location would manufacture
    # exactly the cross-space movement this project exists to remove.
    #
    # `bias == 0` skips this and reproduces the original `tochunk`-only
    # behavior exactly, same rationale as `RoundRobinScheduler`. No
    # `check_uniform(bias)` guard here, unlike the other two schedulers: this
    # one never runs under uniform execution at all (it raised above), so there
    # are no other ranks for `bias` to disagree with.
    #
    # `signature`/`estimate_task_costs!` expect `Argument`-like elements (they
    # call `Dagger.value`/`Dagger.valuetype` on each one), not bare `Chunk`s --
    # so each resolved chunk is rewrapped in a fresh `Argument` at the same
    # position, the same way `Base.copy(arg::Argument)` does elsewhere.
    # `Base.mapany` (not `map`) keeps `raw_args` a plain `Vector` regardless of
    # whether `spec.fargs` is a `Vector{Argument}` or (for a typed spec) a
    # heterogeneous `Tuple` -- the `@view raw_args[2:end]` below requires an
    # `AbstractArray`, which a `Tuple` is not.
    bias = DATADEPS_LOCALITY_BIAS[]
    raw_args = Base.mapany(spec.fargs) do arg
        v = value(arg)
        chunk = bias > 0 ? something(datadeps_current_chunk(state, v), tochunk(v)) : tochunk(v)
        return Argument(ArgPosition(arg.pos), chunk)
    end
    our_proc = remotecall_fetch(1, procs_in_scope, raw_args) do all_procs, raw_args
        Sch.init_eager()
        sch_state = Sch.EAGER_STATE[]

        @lock sch_state.lock begin
            # Calculate costs per processor and select the most optimal.
            # `raw_args[1]` is the task's function argument and
            # `raw_args[2:end]` its actual arguments, matching how
            # `signature(state, task::Thunk)` lays out `Thunk.inputs`
            # (function first) elsewhere in the scheduler.
            sig = Sch.signature(raw_args[1], @view raw_args[2:end])
            fake_task = (inputs=raw_args,)
            procs, costs = Sch.estimate_task_costs(sch_state, all_procs, fake_task; sig)
            return first(procs)
        end
    end
    return our_proc
end

"""
    datadeps_current_chunk(state::DataDepsState, raw_value) -> Union{Chunk,Nothing}

The `Chunk` currently backing `raw_value` (an unprocessed `Argument.value`,
possibly `In`/`Out`/`InOut`-wrapped and/or a `DTask`) at its recorded owner
space, or `nothing` if that can't be determined cheaply and safely.

Deliberately conservative: a `Deps`-wrapped argument with more than one
`dep_mod` doesn't have a single "current chunk" to hand to a whole-argument
cost estimate, so that case (and anything else off the common path) falls back
to `nothing`, leaving the caller to use the origin chunk instead. This also
avoids ever picking a representative space by iterating
`state.arg_current[arg_w]` (a `Set`): `state.arg_owner[arg_w]` is a single,
non-`Set` value, so checking whether *it* is current is rank-uniform by
construction, where `first(a_set)` would not obviously be.
"""
function datadeps_current_chunk(state::DataDepsState, raw_value)
    # Disabled under uniform execution for the same reason as
    # `datadeps_tracked_args`: substituting the resident chunk changes what
    # `estimate_task_costs` sizes, and chunk sizes are not rank-uniform under
    # MPI, so the chosen processor could differ per rank and desync tags.
    uniform_execution() && return nothing
    arg_pre_unwrap, deps = unwrap_inout(raw_value)
    length(deps) == 1 || return nothing
    arg = arg_pre_unwrap isa DTask ? fetch(arg_pre_unwrap; raw=true) : arg_pre_unwrap
    type_may_alias(typeof(arg)) || return nothing
    haskey(state.raw_arg_to_chunk, arg) || return nothing
    arg_chunk = state.raw_arg_to_chunk[arg]
    arg_chunk isa Chunk || return nothing
    dep_mod = deps[1][1]
    arg_w = ArgumentWrapper(arg_chunk, dep_mod)
    current = get(state.arg_current, arg_w, nothing)
    (current === nothing || isempty(current)) && return nothing
    space = get(state.arg_owner, arg_w, nothing)
    (space === nothing || !(space in current)) && return nothing
    remote_for_space = get(state.remote_args, space, nothing)
    remote_for_space === nothing && return nothing
    return get(remote_for_space, arg_chunk, nothing)
end

# Nanoseconds of predicted delay per byte that `UltraScheduler` would have to
# move into a candidate memory space. `Sch.DEFAULT_TRANSFER_RATE` is documented
# (and populated, from `metadata.transfer_rate`) as bytes per *second*, so
# converting to the nanoseconds the runtime estimates use costs a factor of
# 1e9.
#
# That factor is the whole fix. The original `UltraScheduler` wrote
# `missing_bytes / Sch.DEFAULT_TRANSFER_RATE`, leaving a *seconds* quantity
# added to nanosecond task times: a 2 MB tile priced at 2 ns against a
# 512-cube `gemm!`'s ~4.5 ms, i.e. locality with a weight of zero. (The same
# 1e9 mismatch exists in `estimate_task_costs!` itself, where this constant
# came from, and is why its magnitude has never visibly mattered there. Not
# fixed here: that is the main scheduler's cost model, with its own callers.)
#
# 1 MB/s looks far too pessimistic for any real interconnect, and measurement
# says to keep it anyway. Swept on a blocked Cholesky (N=4096, nb=512, 8x8
# tiles, 4 single-thread Distributed workers pinned to cores 0-5,
# `hierarchical=false`, bias 0.5, 11 interleaved reps, first dropped, median):
#
#     1 GB/s -> 1047 ms    100 MB/s -> 695 ms    10 MB/s -> 504 ms
#     1 MB/s ->  420 ms    0.1 MB/s -> 428 ms
#
# with `RoundRobinScheduler` at the same bias measuring 421 ms. Monotone, far
# outside the ~10 ms run-to-run noise, and flat-to-slightly-worse below 1 MB/s.
# What is being priced is not wire bandwidth: it is Dagger's end-to-end cost of
# making a tile available in another memory space -- Distributed serialization,
# a MemPool `DRef` round trip, an extra Dagger task per copy, plus the
# write-back a later reader on the original side then pays. Against that, a
# nameplate GB/s figure under-discourages movement by roughly the observed
# factor.
const DATADEPS_TRANSFER_NS_PER_BYTE = 1e9 / Float64(Sch.DEFAULT_TRANSFER_RATE)

# Placeholder runtime for a signature the main scheduler has never measured,
# matching what `estimate_task_costs!` assumes for the same case.
const DATADEPS_UNKNOWN_TASK_TIME = UInt64(1000^3)

# Shared empty stand-in so `UltraScheduler`'s `bias == 0` / no-tracked-args
# path allocates nothing at all per task.
const EMPTY_SPACE_WEIGHTS = Dict{MemorySpace,Float64}()

# `UltraScheduler.task_completions` is keyed by task uid and can only grow: a
# region's tasks are never removed from it, and a scheduler handed via
# `DATADEPS_SCHEDULER[]` outlives any one region. Past this many entries the
# map is emptied wholesale. Losing a completion estimate only makes a later
# task look *ready earlier* than it is, which is a heuristic degradation, not
# a correctness problem -- and it is rank-uniform, since every rank inserts
# the same number of entries in the same order.
const DATADEPS_ULTRA_COMPLETION_CAP = 1 << 16

"""
    UltraScheduler()

Places each task on the processor where it is predicted to *finish* earliest --
the classic "earliest finish time" list-scheduling heuristic. A candidate
processor's finish time is

    max(when that processor is predicted to go idle,
        when this task's syncdeps are predicted to complete)
    + time to move whatever isn't resident in that memory space yet
    + the task's own measured runtime

Load-spreading is a *consequence* here rather than a rotation: handing a
processor work pushes its predicted idle time into the future, so it stops
attracting tasks until the others catch up. Unlike `NaiveScheduler`, which
costs each task in isolation against the live scheduler's current pressure,
`UltraScheduler` simulates the region it is planning -- the decision made for
task 1 is visible when task 500 is placed. That is what lets it see a pile-up
coming, and also why it is the only one of the three carrying per-region
mutable state (hence the `Base.similar` specialization: hierarchical
partitions must each get their own shard, see `hierarchical.jl`).

Runtimes come from the shared `CostSummary`, which retains per-signature
estimates independently of the bounded metrics sample cache. Every task in a cold
region therefore costs the same placeholder and placement degenerates to
"balance the task counts, prefer whoever already holds the data" -- which is
the best available answer at that point, not a failure mode.

!!! note "What it cannot see"
    Datadeps' own dependency analysis runs *after* placement (`distribute_task!`
    computes syncdeps from `our_space`, which is this function's output), so
    the only dependencies visible here are the ones the user's `@spawn`
    already carried: explicit `syncdeps` and `DTask`-valued arguments. The
    data dependencies Datadeps derives from `In`/`Out`/`InOut`, and the copy
    tasks it inserts, are not yet known. Tasks related only through those look
    mutually ready, so the critical-path term is a lower bound on the real one.

!!! note "Under uniform (SPMD/MPI) execution"
    Safe to use, but deliberately less informed: measured runtimes are
    per-rank facts, so they are replaced by a single placeholder and the
    policy degenerates to a deterministic least-loaded-processor choice. See
    the N.B. on `task_time` below for why a rank-dependent cost here
    deadlocks rather than merely misplacing a task.
"""
mutable struct UltraScheduler <: DataDepsScheduler
    # Predicted time (ns, on a common clock renormalized per region so the
    # earliest-free processor sits at 0) at which each processor goes idle.
    # This is the scheduler's entire model of load.
    proc_completions::Dict{Processor,UInt64}

    # Predicted completion time of each already-placed task, keyed by
    # `DTask.uid`.
    #
    # N.B. Keyed by *uid*, not by `DTask`. `spec.options.syncdeps` holds
    # `ThunkSyncdep`s, which carry a `ThunkID` wrapping that uid rather than
    # the `DTask` itself, so the original `Dict{DTask,UInt64}` could never be
    # hit by a syncdep lookup: `deps_completed` was silently always zero (and
    # then, separately, never read at all).
    task_completions::Dict{Int,UInt64}

    # Memory space each task was placed in. Not consulted by placement --
    # `proc_completions` subsumes what the old `assignments`-rescan computed --
    # but kept because it is the only externally observable record of what this
    # scheduler decided, which is what the tests assert against.
    assignments::Dict{Int,MemorySpace}

    # Per-region memoization of `signature -> measured runtime`, so a region of
    # N tasks over a handful of distinct signatures pays a handful of lookups
    # into the eager scheduler's tables instead of N (each of which is a
    # `remotecall_fetch` when planning off worker 1). Dropped whenever
    # `region_procs` changes, so a long-lived scheduler picks up fresh
    # measurements at the next region rather than pinning the first ones
    # forever.
    sig_time_cache::Dict{Signature,UInt64}

    # Identity of the `all_procs` this scheduler last saw, used to detect a
    # region boundary. Same trick (and same rationale) as
    # `RoundRobinScheduler.locality_procs`: `distribute_tasks!` builds
    # `all_procs` once per region and passes that same object for every task.
    region_procs::Any

    function UltraScheduler()
        return new(Dict{Processor,UInt64}(),
                   Dict{Int,UInt64}(),
                   Dict{Int,MemorySpace}(),
                   Dict{Signature,UInt64}(),
                   nothing)
    end
end
Base.similar(::UltraScheduler) = UltraScheduler()

"""
    ultra_signature_time!(sched::UltraScheduler, spec::DTaskSpec) -> UInt64

The main scheduler's measured runtime (ns) for `spec`'s call signature, or
[`DATADEPS_UNKNOWN_TASK_TIME`](@ref) if it has never run one.

Builds the signature from the *raw* argument values rather than
`tochunk`-wrapping each one, as this used to. `Sch.signature` reduces every
argument through `chunktype`, and `chunktype(c::Chunk) = c.chunktype` -- the
type of what the chunk *holds* -- so a raw `Vector{Float64}` and a `Chunk`
wrapping one produce the identical `Signature`, and hence hit the identical
entry in the cost summary that the real (chunk-argument) execution
populates. The wrapping was therefore pure cost: one `tochunk` per argument
per task, each allocating a `DRef` in MemPool that nothing ever reads.

The old code also passed `spec.fargs` -- which includes the function at
position 1 -- as the *argument* list while separately passing the function,
counting `f` twice in the signature and so never matching a real one.
"""
function ultra_signature_time!(sched::UltraScheduler, spec::DTaskSpec)
    # `Base.mapany` (not `map`): a typed spec's `fargs` is a heterogeneous
    # `Tuple`, and `Sch.signature`'s `@view args[...]`-free path still needs an
    # indexable, `Vector`-typed collection to hand back below.
    raw_args = Base.mapany(spec.fargs) do arg
        v, _ = unwrap_inout(value(arg))
        if v isa DTask
            v = fetch(v; move_value=false, unwrap=false)
        end
        return Argument(ArgPosition(arg.pos), v)
    end
    sig = Sch.signature(raw_args[1], @view raw_args[2:end])
    cached = get(sched.sig_time_cache, sig, nothing)
    cached === nothing || return cached
    # The driver owns the process-wide cost summary. Query its signature tier
    # rather than the removed scheduler-local signature_time_cost table.
    time = if myid() == 1
        Sch.init_eager()
        something(runtime_estimate(global_cost_summary(), sig.hash), DATADEPS_UNKNOWN_TASK_TIME)
    else
        remotecall_fetch(1, sig) do sig
            Sch.init_eager()
            something(runtime_estimate(global_cost_summary(), sig.hash), DATADEPS_UNKNOWN_TASK_TIME)
        end::UInt64
    end
    sched.sig_time_cache[sig] = time
    return time
end

function datadeps_schedule_task(sched::UltraScheduler, state::DataDepsState, all_procs, all_scope, task_scope, spec::DTaskSpec, task::DTask)
    # Refuse rather than deadlock. Every input to the placement decision below
    # was made rank-uniform on purpose -- `task_time` is flattened to the
    # placeholder, `datadeps_tracked_args` returns nothing, every tie-break is
    # positional over `all_procs` -- and yet a 2-rank measurement says the
    # result is *not* uniform in practice:
    #
    #   4 isolated runs, 2 ranks, 8 tasks over 8 arrays, `check_uniformity!(true)`
    #   RoundRobinScheduler: 4/4 correct
    #   UltraScheduler:      3/4 `[rank 0][tag 1073741823] Hit hang on recv`,
    #                        1/4 correct but hung at shutdown
    #
    # The divergent input has not been identified, so this cannot be presented
    # as rank-uniform on the strength of a code reading -- the reading says it
    # should be, and the machine says otherwise. Until someone finds it, a
    # clear error beats an intermittent hang: a deadlock under SPMD gives no
    # error, no wrong answer, and no backtrace pointing here.
    #
    # This costs nothing in practice. On the blocked-Cholesky benchmark this
    # scheduler was rewritten against, it measured 422ms against
    # `RoundRobinScheduler`'s 422ms -- within noise -- so there is no
    # MPI workload that wants it badly enough to justify shipping a hang.
    if uniform_execution()
        throw(Sch.SchedulingException("UltraScheduler is not verified rank-uniform and intermittently deadlocks under uniform (SPMD/MPI) execution; use RoundRobinScheduler"))
    end

    bias = DATADEPS_LOCALITY_BIAS[]

    # Region boundary: `all_procs` is rebuilt once per region, so a change of
    # identity is the cheapest available "a new region started" signal.
    if sched.region_procs !== all_procs
        sched.region_procs = all_procs
        empty!(sched.sig_time_cache)
        # `bias` is a process-global `Ref` that every rank must agree on --
        # a rank-local override changes the *decision*, not just a
        # measurement, and diverging placement under uniform execution
        # deadlocks rather than misbehaving visibly. Checked here, once per
        # region, rather than per task: `check_uniform` is a collective when
        # `CHECK_UNIFORMITY[]` is on. Same reasoning as `RoundRobinScheduler`.
        @check_uniform(bias)
        # Renormalize the clock so the earliest-free processor sits at 0.
        # Without this, `proc_completions` accumulates across every region a
        # long-lived scheduler ever plans: the absolute values are meaningless
        # (only differences drive placement), they drift further from reality
        # every region (under the default `sync=true` every processor really
        # *is* idle at a region boundary), and they grow without bound.
        # Subtracting the minimum preserves relative load while pinning the
        # scale, and is rank-uniform because every rank holds the same values.
        if !isempty(sched.proc_completions)
            base = minimum(values(sched.proc_completions))
            if base > 0
                # `collect(keys(...))` rather than iterating the `Dict`
                # directly: assigning to an existing key doesn't rehash today,
                # but "mutate while iterating" is not a contract Julia's `Dict`
                # offers, and this runs once per region, not per task.
                for proc in collect(keys(sched.proc_completions))
                    sched.proc_completions[proc] -= base
                end
            end
        end
        if length(sched.task_completions) > DATADEPS_ULTRA_COMPLETION_CAP
            empty!(sched.task_completions)
            empty!(sched.assignments)
        end
    end

    # N.B. Under uniform (SPMD/MPI) execution every task is costed at the
    # placeholder instead of its measured runtime. The cost summary is
    # filled from each rank's *own* completed tasks, so it is the one input
    # here that genuinely differs per rank -- `datadeps_tracked_args` already
    # returns nothing under uniform execution, and every remaining tie-break
    # below is positional. A rank-dependent `task_time` would place tasks
    # differently on different ranks, which desyncs the tag sequence and
    # deadlocks. Flattening it leaves a deterministic least-loaded-processor
    # policy: less informed than the measured version, but rank-uniform, which
    # is the difference between "suboptimal" and "hangs".
    task_time = uniform_execution() ? DATADEPS_UNKNOWN_TASK_TIME :
                                      ultra_signature_time!(sched, spec)

    # Earliest this task could start, given what it already depends on. See the
    # "What it cannot see" note above for why this is a lower bound.
    # N.B. `max` over a `Set` is order-independent, so this stays rank-uniform
    # despite `Set` iteration order not being.
    ready = UInt64(0)
    deps = spec.options.syncdeps
    if deps !== nothing
        for dep in deps
            id = dep.id
            id === nothing && continue
            t = get(sched.task_completions, id.id, nothing)
            t === nothing && continue
            ready = max(ready, t)
        end
    end

    # Bytes that would *not* have to move, per candidate space, plus the total
    # so "would have to move" is a subtraction rather than a second scan.
    # `bias == 0` skips this entirely (a hard bypass, not a zero-weighted
    # term), which is what makes bias 0 a true no-op A/B control;
    # `datadeps_tracked_args` additionally returns nothing at all under uniform
    # execution, because its weights come from `datasize`, which is not
    # rank-uniform by design.
    resident = EMPTY_SPACE_WEIGHTS
    total_bytes = 0.0
    if bias > 0
        tracked = datadeps_tracked_args(state, spec)
        if !isempty(tracked)
            resident = Dict{MemorySpace,Float64}()
            for (arg_w, w) in tracked
                total_bytes += w
                for space in state.arg_current[arg_w]
                    resident[space] = get(resident, space, 0.0) + w
                end
            end
        end
    end

    # Pick the earliest-finishing scope-compatible processor. Scanned in
    # `all_procs` order with a strict `<`, so ties go to the earliest candidate
    # in that (rank-uniform, `select_processors_uniform!`-ordered) list rather
    # than to whatever a `Dict`/`Set` happened to yield first -- the original
    # used `findmin` over a `Dict` and then `rand` among the winning space's
    # processors, both of which pick differently on different ranks and so
    # desync tags under MPI.
    our_proc = nothing
    our_space = nothing
    best_finish = typemax(UInt64)
    # Nanoseconds per byte that has to move, with `bias` folded in; the same
    # for every candidate, so hoisted out of the scan.
    ns_per_byte = bias * DATADEPS_TRANSFER_NS_PER_BYTE
    for proc in all_procs
        proc_in_scope(proc, task_scope) || continue
        space = only(memory_spaces(proc))
        move_time = if total_bytes > 0
            missing_bytes = max(0.0, total_bytes - get(resident, space, 0.0))
            round(UInt64, missing_bytes * ns_per_byte)
        else
            UInt64(0)
        end
        start = max(get(sched.proc_completions, proc, UInt64(0)), ready)
        finish = start + move_time + task_time
        if finish < best_finish
            best_finish = finish
            our_proc = proc
            our_space = space
        end
    end
    if our_proc === nothing
        throw(Sch.SchedulingException("Scopes are not compatible: $(all_scope), $(task_scope)"))
    end

    sched.proc_completions[our_proc] = best_finish
    sched.task_completions[task.uid] = best_finish
    sched.assignments[task.uid] = our_space

    return our_proc
end

### AOT Schedulers ###

"""
    datadeps_uses_aot(scheduler) -> Bool

Whether `scheduler` plans placements for a whole region ahead of time (i.e. it
has a `datadeps_schedule_dag_aot!` method). Defaults to `false`.

This gates the AOT machinery, and it is not merely an optimization: building a
`DAGSpec` is not free and not side-effect-free. `dag_add_task!` `fetch`es every
`DTask` argument and computes `aliasing` for each argument of each task, on the
submitting process. For a JIT scheduler that never reads the result, that is
`O(tasks x args)` of pure overhead per region, and it forces aliasing to be
resolved locally for data that may live on another worker.

So a scheduler must opt in, and `RoundRobinScheduler`/`NaiveScheduler`/
`UltraScheduler` take exactly the path they did before AOT existed.
"""
datadeps_uses_aot(::DataDepsScheduler) = false


"""
    datadeps_schedule_dag_aot!(scheduler, schedule, dag_spec, all_procs, all_scope)

Plan placements for a whole Datadeps region ahead of time, filling `schedule`
with `DTask => Processor` entries. Leaving an entry unset (or filling nothing
at all) is not an error: `distribute_task!` falls back to per-task JIT
scheduling for any task the AOT pass did not place.

The fallback method does exactly that -- it plans nothing -- so a scheduler
opts into AOT purely by defining a method here.
"""
function datadeps_schedule_dag_aot!(scheduler, schedule, dag_spec, all_procs, all_scope)
    # Fallback to JIT scheduling (done in distribute_task!)
    return
end

### Greedy (EFT) Scheduler ###

"""
    _propagate_aot_time_util!(spec::DTaskSpec, proc::Processor, task_time_ns::Real)

Attach the AOT-computed per-task runtime estimate to `spec.options.time_util`,
so `Sch.has_capacity` uses it directly instead of scanning the metrics snapshot
for a runtime the AOT pass has already computed.

`has_capacity` reads the value as `round(UInt64, time_util[T] * 1000^3)`, so it
is stored keyed by `typeof(proc)` with the runtime in seconds. Non-finite or
non-positive estimates are ignored, leaving `options.time_util` unset so
`has_capacity` takes its usual fallback.
"""
function _propagate_aot_time_util!(spec::DTaskSpec, proc::Processor, task_time_ns::Real)
    task_time_ns > 0 || return
    isfinite(task_time_ns) || return
    time_util_secs = Float64(task_time_ns) / 1e9
    T = typeof(proc)
    if spec.options.time_util === nothing
        spec.options.time_util = Dict{Type,Any}(T => time_util_secs)
    else
        spec.options.time_util[T] = time_util_secs
    end
    return
end

const GREEDY_DEFAULT_RUNTIME_NS = UInt64(1_000_000_000)
# Bytes per second assumed for a space pair no copy has been timed between.
# The order of any node interconnect (the four-node cluster measured 0.7-1.5
# GB/s between ranks, loopback about the same). It was 1 MB/s, which priced
# an unmeasured copy 1000x above a measured one: in hierarchical mode, where
# a stencil's warm-ups move only halos (too small to time a rate from), a
# plan then charged a task 0.5 s for each cross-rank neighbor tile even on
# its own owner, and since every placement looked that bad the ranking was
# noise -- 49 of 64 tasks on their owner, 540 MB moved per call.
const GREEDY_DEFAULT_TRANSFER_RATE = UInt64(1_000_000_000)
const GREEDY_DEFAULT_OUTPUT_SIZE = UInt64(1_048_576)

# EFTCostCache caches the outputs of every `_eft_runtime_ns` and
# `metrics_lookup_move_rate` call the heuristics would otherwise repeat
# each iteration. Built once at the top of a scheduling pass; every
# subsequent lookup is a bounds-checked array read. Values are byte-identical
# to what the uncached path would compute, so cost-model claims and every
# non-worsening / determinism / correctness invariant are preserved.
"""
    EFTArg

One argument's data, as the EFT cost model sees it: where it starts, how many
bytes moving it costs, and whether the task writes it.

A region's tile arguments are mostly *not* `Chunk`s: a DArray's `chunks` are
the finished `DTask`s that produced each tile, and those reach a task as
`DTask`s from outside the region. Costing only `Chunk`s left every such tile
free to use on any processor, so the planners placed work without regard to
where its data lived -- on a real Cholesky only a chance fraction of the tasks
writing a tile landed on the tile's owner. Each external `DTask` is resolved to
the `Chunk` it produced (it is already finished: `dag_add_task!` fetched it).

A size the handle does not know, or reports as 0, is taken as the region's
typical tile size: under MPI a rank holds only a size-0 placeholder for chunks
another rank owns, and rank 0 plans for every rank.
"""
struct EFTArg
    data_id::Int                  # index into the cache's per-data tables
    writes::Bool
end

struct EFTCostCache
    task_times::Matrix{Float64}
    proc_compatible::Matrix{Bool}
    proc_spaces::Vector{MemorySpace}
    proc_to_idx::Dict{Processor, Int}
    move_rates::Matrix{Float64}
    # Per task, the data its arguments carry (see `EFTArg`) and the in-region
    # producers it consumes by value.
    task_args::Vector{Vector{EFTArg}}
    task_deps::Vector{Vector{Int}}
    # The distinct memory spaces of `all_procs`, each processor's space index
    # among them, and one processor per space (to index `move_rates` by).
    spaces::Vector{MemorySpace}
    proc_space::Vector{Int}
    space_rep::Vector{Int}
    # Per data object: its size, the index of the space it starts in (0 when
    # that is not a space of `all_procs`), and bytes/s from there to each proc.
    data_bytes::Vector{Float64}
    data_src::Vector{Int}
    data_src_rates::Vector{Vector{Float64}}
    # Time between task launches: task `idx` cannot start before
    # `(idx - 1) * release_ns` (see `DATADEPS_RELEASE_NS`).
    release_ns::Float64
end
# A cache with no launch model, as for a region whose tasks all exist up front.
EFTCostCache(task_times, proc_compatible, proc_spaces, proc_to_idx, move_rates,
             task_args, task_deps, spaces, proc_space, space_rep,
             data_bytes, data_src, data_src_rates) =
    EFTCostCache(task_times, proc_compatible, proc_spaces, proc_to_idx, move_rates,
                 task_args, task_deps, spaces, proc_space, space_rep,
                 data_bytes, data_src, data_src_rates, 0.0)

"""
    DATADEPS_RELEASE_NS

The interval, in nanoseconds, at which the region being planned will release
its tasks, which the EFT planners respect as each task's earliest start.

A planner that treats every task as available at time zero schedules the
processors as though they were the bottleneck. In flat mode they are not:
Datadeps launches a region's tasks one at a time, in program order, from one
task -- computing aliasing, allocating remote buffers and spawning copies for
each -- and that launch loop took 75-90% of a region's wall time (1.5 ms per
matmul task at 256^2 tiles, 1.3 ms for Cholesky, 6-9 ms for the stencil, on 4
Distributed processes). A plan that ignores it puts consecutive tasks on one
processor while the others idle until later tasks are released. Respecting
the release order, Greedy's matmul went from 1.06 s to 0.38 s and Cholesky
from 0.48 s to 0.22-0.29 s (RoundRobin: 0.91 s and 0.55 s).

Flat-mode Datadeps sets it from `DATADEPS_LAUNCH_NS_PER_TASK`, its measured
launch rate; elsewhere it is 0, i.e. no launch model.
"""
const DATADEPS_RELEASE_NS = ScopedValue{Float64}(0.0)


"""
    _propagate_aot_time_util_from_cache!(dag_spec, cache, task_idx, proc)

Pull the AOT-computed runtime for `(task_idx, proc)` out of an `EFTCostCache`
the caller already built for its own cost model, and forward it to
`_propagate_aot_time_util!`. A no-op when the cache holds no entry for `proc`.
"""
function _propagate_aot_time_util_from_cache!(dag_spec::DAGSpec, cache::EFTCostCache,
                                              task_idx::Int, proc::Processor)
    proc_idx = get(cache.proc_to_idx, proc, nothing)
    proc_idx === nothing && return
    task_time_ns = cache.task_times[task_idx, proc_idx]
    _propagate_aot_time_util!(dag_spec.id_to_spec[task_idx], proc, task_time_ns)
    return
end

function _build_eft_cost_cache(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                all_procs::Vector{Processor})
    n_tasks = nv(dag_spec.g)
    n_procs = length(all_procs)

    task_times = zeros(Float64, n_tasks, n_procs)
    proc_compatible = falses(n_tasks, n_procs)

    @inbounds for k in 1:n_tasks
        spec = dag_spec.id_to_spec[k]
        task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
        for (w, proc) in enumerate(all_procs)
            if proc_in_scope(proc, task_scope)
                proc_compatible[k, w] = true
                task_times[k, w] = _eft_runtime_ns(spec, proc)
            else
                # Placeholder — never consulted because compatibility guard skips it.
                task_times[k, w] = Float64(GREEDY_DEFAULT_RUNTIME_NS)
            end
        end
    end

    proc_spaces = MemorySpace[only(memory_spaces(p)) for p in all_procs]
    proc_to_idx = Dict{Processor, Int}(p => i for (i, p) in enumerate(all_procs))

    # Rates between the processors' own spaces, looked up once per space pair.
    space_rates = Dict{MemorySpace, Vector{Float64}}()
    move_rates = zeros(Float64, n_procs, n_procs)
    @inbounds for w1 in 1:n_procs
        rates = get!(() -> _eft_rates_from(snap, proc_spaces[w1], proc_spaces), space_rates, proc_spaces[w1])
        for w2 in 1:n_procs
            move_rates[w1, w2] = rates[w2]
        end
    end

    spaces = unique(proc_spaces)
    proc_space = Int[findfirst(==(sp), spaces) for sp in proc_spaces]
    space_rep = Int[findfirst(==(i), proc_space) for i in eachindex(spaces)]
    task_args, task_deps, data_bytes, data_src, data_src_rates =
        _eft_task_args(snap, dag_spec, proc_spaces, spaces, space_rates)
    return EFTCostCache(task_times, proc_compatible, proc_spaces, proc_to_idx, move_rates,
                        task_args, task_deps, spaces, proc_space, space_rep,
                        data_bytes, data_src, data_src_rates, DATADEPS_RELEASE_NS[])
end

# Bytes/s from `src` to each processor's space; 0 where the spaces coincide.
function _eft_rates_from(snap::MT.MetricsSnapshot, src::MemorySpace,
                         proc_spaces::Vector{MemorySpace})
    rates = zeros(Float64, length(proc_spaces))
    by_dst = Dict{MemorySpace, Float64}()   # one lookup per space, not per proc
    for (w, dst) in enumerate(proc_spaces)
        src == dst && continue
        rates[w] = get!(by_dst, dst) do
            r = metrics_lookup_move_rate(snap, src, dst)
            r === nothing ? Float64(GREEDY_DEFAULT_TRANSFER_RATE) : Float64(r)
        end
    end
    return rates
end

_eft_handle_size(h) = hasproperty(h, :size) ? getproperty(h, :size) : nothing
function _eft_known_size(c::Chunk)
    sz = _eft_handle_size(c.handle)
    (sz === nothing || sz <= 0) && return nothing
    return Float64(sz)
end

# The data behind one argument value, if the cost model can see it: a `Chunk`,
# or the `Chunk` a finished out-of-region `DTask` produced (see `EFTArg`).
function _eft_resolve_chunk(raw, dag_spec::DAGSpec)
    raw isa Chunk && return raw
    if raw isa DTask && !haskey(dag_spec.uid_to_id, raw.uid) && isready(raw)
        r = fetch(raw; raw=true)
        r isa Chunk && return r
    end
    return nothing
end

function _eft_task_args(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                        proc_spaces::Vector{MemorySpace}, spaces::Vector{MemorySpace},
                        space_rates::Dict{MemorySpace, Vector{Float64}})
    n_tasks = nv(dag_spec.g)
    # Pass 1: resolve every argument, and collect the sizes that are known.
    resolved = Vector{Vector{Tuple{Chunk,Bool}}}(undef, n_tasks)
    task_deps = Vector{Vector{Int}}(undef, n_tasks)
    by_uid = Dict{UInt, Union{Chunk, Nothing}}()
    known = Float64[]
    for k in 1:n_tasks
        chunks = Tuple{Chunk,Bool}[]
        deps = Int[]
        for arg in dag_spec.id_to_spec[k].fargs
            raw, arg_deps = unwrap_inout(value(arg))
            if raw isa DTask
                dep_id = get(dag_spec.uid_to_id, raw.uid, nothing)
                if dep_id !== nothing
                    push!(deps, dep_id)
                    continue
                end
            end
            c = raw isa DTask ? get!(() -> _eft_resolve_chunk(raw, dag_spec), by_uid, raw.uid) :
                                _eft_resolve_chunk(raw, dag_spec)
            c === nothing && continue
            writes = any(d -> d[3], arg_deps)
            push!(chunks, (c, writes))
            sz = _eft_known_size(c)
            sz === nothing || push!(known, sz)
        end
        resolved[k] = chunks
        task_deps[k] = deps
    end
    typical = isempty(known) ? Float64(GREEDY_DEFAULT_OUTPUT_SIZE) : Statistics.median(known)

    # Pass 2: one `EFTArg` per argument, with a stable id per data object.
    data_ids = IdDict{Chunk, Int}()
    data_bytes = Float64[]
    data_src = Int[]
    data_src_rates = Vector{Float64}[]
    task_args = Vector{Vector{EFTArg}}(undef, n_tasks)
    for k in 1:n_tasks
        args = EFTArg[]
        for (c, writes) in resolved[k]
            id = get(data_ids, c, 0)
            if id == 0
                id = data_ids[c] = length(data_ids) + 1
                src = memory_space(c)
                push!(data_bytes, something(_eft_known_size(c), typical))
                push!(data_src, something(findfirst(==(src), spaces), 0))
                push!(data_src_rates,
                      get!(() -> _eft_rates_from(snap, src, proc_spaces), space_rates, src))
            end
            push!(args, EFTArg(id, writes))
        end
        task_args[k] = args
    end
    return task_args, task_deps, data_bytes, data_src, data_src_rates
end


"""
    GreedyScheduler <: DataDepsScheduler

A list-scheduling heuristic that assigns each task in topological order to the
processor minimizing its estimated finish time. The cost model uses
`metrics_lookup_runtime_median` for compute and per-input data-ready times built
from chunk sizes and per-(source, destination) transfer rates from
`metrics_lookup_move_rate`. Unlike standard HEFT, which assumes transfers overlap
on dedicated links, a task's inbound transfers are charged to the processor it
runs on, one after another, because that is where Datadeps runs its copy tasks
(see `_eft_ready_and_runtime`).

Decisions are local and never revisited, so the scheduler is fast and scales to
large DAGs but cannot recover from poor early choices. Suitable as a
low-overhead default or as the construction step inside iterative schedulers;
the primitives `greedy_assign_task!`, `greedy_schedule!`, `cost_of_schedule`,
and `ScheduleState` are exposed for that reuse.
"""
struct GreedyScheduler <: DataDepsScheduler end
datadeps_uses_aot(::GreedyScheduler) = true

mutable struct ScheduleState
    task_finish_ns::Dict{Int, Float64}
    task_proc::Dict{Int, Processor}
    # Aggregate readiness: when the processor is *fully* drained, i.e.
    # `maximum(proc_slots[proc])`. Retained as the schedule-level summary and
    # as the makespan input; equals `proc_slots[proc][1]` when concurrency is 1.
    proc_ready_ns::Dict{Processor, Float64}
    # Per-execution-unit readiness: one completion timestamp per concurrent
    # slot (`Dagger.proc_concurrency(proc)` of them). A `ThreadProc` has one
    # slot and behaves exactly as the single-timestamp model did; a multi-stream
    # GPU proc has one slot per stream, so K queued tasks finish in
    # ceil(K/slots) rounds rather than being charged K serial task times.
    # Capacity-aware processor allocation per Sinnen & Sousa 2005 §4.3.
    proc_slots::Dict{Processor, Vector{Float64}}
end

ScheduleState() = ScheduleState(Dict{Int, Float64}(), Dict{Int, Processor}(),
                                Dict{Processor, Float64}(), Dict{Processor, Vector{Float64}}())

function Base.copy(s::ScheduleState)
    return ScheduleState(copy(s.task_finish_ns), copy(s.task_proc), copy(s.proc_ready_ns),
                         Dict{Processor, Vector{Float64}}(k => copy(v) for (k, v) in s.proc_slots))
end

function Base.empty!(s::ScheduleState)
    empty!(s.task_finish_ns)
    empty!(s.task_proc)
    empty!(s.proc_ready_ns)
    empty!(s.proc_slots)
    return s
end

"""
    _slots_for(state, proc) -> Vector{Float64}

Per-slot completion timestamps for `proc`, allocated on first use with one
entry per concurrent execution unit. Entries start at `0.0` (idle).
"""
function _slots_for(state::ScheduleState, proc::Processor)
    slots = get(state.proc_slots, proc, nothing)
    if slots === nothing
        slots = zeros(Float64, max(1, Dagger.proc_concurrency(proc)))
        state.proc_slots[proc] = slots
    end
    return slots
end

# Claim the earliest-free slot on `proc` for a task that cannot start before
# `data_ready_ns`, returning the finish time. Mutates both the slot vector and
# the aggregate `proc_ready_ns`. With one slot this is exactly
# `max(data_ready, proc_ready) + runtime`, i.e. the pre-existing behaviour.
function _claim_slot!(state::ScheduleState, proc::Processor, data_ready_ns::Float64,
                      runtime_ns::Float64)
    slots = _slots_for(state, proc)
    idx = argmin(slots)
    finish = max(data_ready_ns, slots[idx]) + runtime_ns
    slots[idx] = finish
    state.proc_ready_ns[proc] = maximum(slots)
    return finish
end

# Finish time a task would have on `proc` without committing to it.
function _peek_slot(state::ScheduleState, proc::Processor, data_ready_ns::Float64,
                    runtime_ns::Float64)
    slots = get(state.proc_slots, proc, nothing)
    earliest = slots === nothing ? 0.0 : slots[argmin(slots)]
    return max(data_ready_ns, earliest) + runtime_ns
end

# In-place copy: reuse `dst`'s dict buffers instead of allocating fresh ones.
# Used by SA/IG hot loops to avoid per-iteration Dict allocations for the
# candidate/best/current buffers. Equivalent to `dst = copy(src)` in state
# semantics but O(entries) writes with no outer allocations.
function _copy_state!(dst::ScheduleState, src::ScheduleState)
    empty!(dst.task_finish_ns)
    for (k, v) in src.task_finish_ns
        dst.task_finish_ns[k] = v
    end
    empty!(dst.task_proc)
    for (k, v) in src.task_proc
        dst.task_proc[k] = v
    end
    # Reuse slot vectors in place so the SA/IG hot loop stays allocation-free.
    for (k, v) in src.proc_slots
        dv = get(dst.proc_slots, k, nothing)
        if dv === nothing || length(dv) != length(v)
            dst.proc_slots[k] = copy(v)
        else
            copyto!(dv, v)
        end
    end
    if length(dst.proc_slots) != length(src.proc_slots)
        for k in collect(keys(dst.proc_slots))
            haskey(src.proc_slots, k) || delete!(dst.proc_slots, k)
        end
    end
    empty!(dst.proc_ready_ns)
    for (k, v) in src.proc_ready_ns
        dst.proc_ready_ns[k] = v
    end
    return dst
end

Base.isempty(s::ScheduleState) = isempty(s.task_proc)
Base.length(s::ScheduleState) = length(s.task_proc)

function cost_of_schedule(state::ScheduleState)
    isempty(state.task_finish_ns) && return 0.0
    return maximum(values(state.task_finish_ns))
end

"""
    EFTCopies

Where a plan has put valid copies of each data object, and when each becomes
available: `ready[s, d]` for space `s` of `cache.spaces`, `Inf` where there is
no copy. This mirrors what Datadeps does at run time. A read leaves a copy in
the reader's space, so later readers there get the data for free; a write
leaves the writer's copy as the only valid one.

Costing each read as a fresh transfer from one location instead made a tile
read by many tasks look expensive to spread: the plans piled work onto a few
processes (on 4 nodes, 244 of 576 matmul tasks on one rank) and lost to
round-robin placement on matmul and LU.
"""
mutable struct EFTCopies
    const ready::Matrix{Float64}
    # Still only where it started, outside every space of the plan's procs.
    const external::BitVector
    # Copies the plan has committed to so far. Each is a task the launcher
    # spawns before the task that needs it, at the same rate it releases
    # tasks (see `_eft_ready_and_runtime`).
    launched::Int
end

function _eft_copies(cache::EFTCostCache)
    n_data = length(cache.data_bytes)
    copies = EFTCopies(fill(Inf, length(cache.spaces), n_data), falses(n_data), 0)
    @inbounds for d in 1:n_data
        s = cache.data_src[d]
        if s == 0
            copies.external[d] = true
        else
            copies.ready[s, d] = 0.0
        end
    end
    return copies
end

# Which copy of data object `d` a task on processor `w` would read: when that
# copy is ready where it is, and how long moving it to `w` takes (0 if it is
# already there). The copy chosen is the one that could be on `w` first.
function _eft_source(copies::EFTCopies, cache::EFTCostCache, d::Int, w::Int)
    t = cache.proc_space[w]
    best_arr = copies.ready[t, d]
    best_r = best_arr
    best_x = 0.0
    bytes = cache.data_bytes[d]
    @inbounds for s in axes(copies.ready, 1)
        s == t && continue
        r = copies.ready[s, d]
        isinf(r) && continue
        rate = cache.move_rates[cache.space_rep[s], w]
        rate > 0.0 || continue
        x = bytes / rate * 1e9
        if r + x < best_arr
            best_arr, best_r, best_x = r + x, r, x
        end
    end
    if copies.external[d]
        rate = cache.data_src_rates[d][w]
        if rate > 0.0
            x = bytes / rate * 1e9
            x < best_arr && ((best_arr, best_r, best_x) = (x, 0.0, x))
        end
    end
    isinf(best_arr) && return 0.0, 0.0
    return best_r, best_x
end

# When data object `d` could be on processor `w`.
function _eft_arrival_ns(copies::EFTCopies, cache::EFTCostCache, d::Int, w::Int)
    r, x = _eft_source(copies, cache, d, w)
    return r + x
end

"""
    _eft_ready_and_runtime(state, cache, idx, w, copies) -> (ready_ns, busy_ns, ncopies)

When task `idx` could start on processor `w`, how long it would then occupy
`w` (its own runtime plus bringing in every input it does not already have),
and how many copies that placement adds. It cannot start before it is
launched (see `DATADEPS_RELEASE_NS`), and every copy is launched too: the
launcher spawns a task's copies before the task, one launch interval each,
so a placement that needs `k` copies is released `k` intervals later, and
so is every task after it. Without that term, once the hierarchical path's
faster launch was modeled, moving a blocked stencil's tasks off their owners
looked cheap and the planners moved 40% of them (540 MB per call against
RoundRobin's 24 MB on four MPI nodes); with it, a copy costs what it costs
the launcher as well as the receiver.

Datadeps moves an input with a copy task scoped to the *receiving* processor,
so moving data is work that processor does, one copy after another, before
the task can run. The model used to charge only the latest arrival instead, as
a delay during which the processor stayed free: eight inbound tiles cost the
same as one. Running a task away from its data then looked almost free, and
the planners spread a blocked stencil by count -- 21 of 64 tasks on their
output tile's owner, and more data moved than RoundRobin moved. Charged to the
receiver, 60 of 64 land on the owner, and on 4 Distributed processes Greedy's
time relative to RoundRobin went from 1.04x to 0.87x on the stencil, 1.08x to
0.72x on LU and 0.88x to 0.68x on Cholesky.

An in-region producer consumed by value is costed the same way, at the
placeholder output size. Each data argument comes from its nearest valid copy
(see `EFTCopies`); `ready_ns` is when all of those sources are ready.
"""
function _eft_ready_and_runtime(state::ScheduleState, cache::EFTCostCache, idx::Int,
                                w::Int, copies::EFTCopies)
    ready = 0.0
    inbound = 0.0
    ncopies = 0
    @inbounds for dep_id in cache.task_deps[idx]
        dep_proc = get(state.task_proc, dep_id, nothing)
        dep_proc === nothing && continue
        ready = max(ready, get(state.task_finish_ns, dep_id, 0.0))
        rate = cache.move_rates[cache.proc_to_idx[dep_proc], w]
        if rate > 0.0
            inbound += Float64(GREEDY_DEFAULT_OUTPUT_SIZE) / rate * 1e9
            ncopies += 1
        end
    end
    t = cache.proc_space[w]
    @inbounds for a in cache.task_args[idx]
        d = a.data_id
        r, x = _eft_source(copies, cache, d, w)
        ready = max(ready, r)
        inbound += x
        x > 0.0 && (ncopies += 1)
        # A tile written away from its home is copied back at region end
        # (Datadeps restores every written argument to where it started).
        # Charged once, to the placement that first moves it: a later writer
        # on the same space finds the copy there. Without this a writer looked
        # half as expensive to move as it is, and under MPI on four nodes the
        # default-mode plans moved Cholesky's and LU's updates off their tiles
        # (2-4x RoundRobin's traffic, 1.4-1.8x its time).
        home = cache.data_src[d]
        if a.writes && home != 0 && home != t && isinf(copies.ready[t, d])
            rate = cache.move_rates[w, cache.space_rep[home]]
            if rate > 0.0
                inbound += cache.data_bytes[d] / rate * 1e9
                ncopies += 1
            end
        end
    end
    ready = max(ready, (idx - 1 + copies.launched + ncopies) * cache.release_ns)
    return ready, cache.task_times[idx, w] + inbound, ncopies
end

# Record task `idx`, placed on processor `w` and finishing at `finish` after
# `ncopies` copies: what it writes now exists only there; what it reads gains
# a copy there.
function _eft_record_copies!(copies::EFTCopies, cache::EFTCostCache, idx::Int,
                             w::Int, finish::Float64, ncopies::Int=0)
    copies.launched += ncopies
    t = cache.proc_space[w]
    @inbounds for a in cache.task_args[idx]
        a.writes || continue
        d = a.data_id
        copies.ready[:, d] .= Inf
        copies.ready[t, d] = finish
        copies.external[d] = false
    end
    @inbounds for a in cache.task_args[idx]
        a.writes && continue
        d = a.data_id
        copies.ready[t, d] = min(copies.ready[t, d], _eft_arrival_ns(copies, cache, d, w))
    end
    return copies
end

# --- Cached (fast) variants of the EFT helpers ---
# Each cached function has an uncached wrapper below with the original
# signature. The wrapper builds an `EFTCostCache` on demand and delegates,
# so external callers (tests, other packages) see no API change.

function greedy_assign_task!(state::ScheduleState, snap::MT.MetricsSnapshot,
                              dag_spec::DAGSpec, all_procs::Vector{Processor}, idx::Int,
                              cache::EFTCostCache;
                              copies::EFTCopies=_eft_copies(cache))
    spec = dag_spec.id_to_spec[idx]
    n_procs = length(all_procs)

    best_proc = nothing
    best_w = 0
    best_finish = Inf
    best_ncopies = 0
    best_data_ready = 0.0
    best_runtime = 0.0
    @inbounds for w in 1:n_procs
        cache.proc_compatible[idx, w] || continue
        proc = all_procs[w]
        data_ready_ns, runtime_ns, ncopies = _eft_ready_and_runtime(state, cache, idx, w, copies)
        finish = _peek_slot(state, proc, data_ready_ns, runtime_ns)
        if finish < best_finish
            best_finish = finish
            best_proc = proc
            best_w = w
            best_data_ready = data_ready_ns
            best_runtime = runtime_ns
            best_ncopies = ncopies
        end
    end

    if best_proc === nothing
        task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
        throw(Sch.SchedulingException("GreedyScheduler: no compatible processor for task $idx (scope: $task_scope)"))
    end

    state.task_proc[idx] = best_proc
    # Commit to the slot that produced `best_finish`; `_claim_slot!` recomputes
    # the same value from the same earliest-free slot.
    state.task_finish_ns[idx] = _claim_slot!(state, best_proc, best_data_ready, best_runtime)
    _eft_record_copies!(copies, cache, idx, best_w, state.task_finish_ns[idx], best_ncopies)
    return best_proc
end

"""
    greedy_assign_task_randomized!(state, snap, dag_spec, all_procs, idx, cache, rng; alpha)

Stochastic variant of [`greedy_assign_task!`](@ref) used only by IG's
reconstruction path. Instead of always taking the single lowest-EFT processor
(strict `<`, fully deterministic), it builds a restricted candidate list of
every compatible processor whose peeked finish time is within `(1+alpha)` of
the best, then picks one uniformly at random.

This is what gives Iterated Greedy a real search neighborhood. With the
deterministic `greedy_assign_task!`, `_replay_schedule!` provably reproduces
the greedy seed exactly on every iteration (preserved tasks stay at their
original procs, destroyed tasks are re-derived identically), so IG could never
improve on Greedy — its neighborhood was a single point. Randomized
reconstruction is the stochastic-construction step of Ruiz & Stützle (2007);
`alpha=0` recovers the deterministic behavior.

Uses the same K-slot peek/claim helpers as `greedy_assign_task!`, so capacity
accounting is identical; only the choice among near-best procs differs.
"""
function greedy_assign_task_randomized!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                        dag_spec::DAGSpec, all_procs::Vector{Processor},
                                        idx::Int, cache::EFTCostCache,
                                        rng::Random.AbstractRNG;
                                        alpha::Float64=IG_DEFAULT_ALPHA,
                                        copies::EFTCopies=_eft_copies(cache))
    spec = dag_spec.id_to_spec[idx]
    n_procs = length(all_procs)

    # Single pass: peek every compatible proc, remember what `_claim_slot!`
    # will need (data_ready, runtime), and track the best finish. Peeking does
    # not mutate slot state, so all candidates are evaluated against the same
    # partial schedule — exactly as the deterministic variant does.
    cand = Tuple{Processor,Float64,Float64,Float64,Int}[]
    best_finish = Inf
    @inbounds for w in 1:n_procs
        cache.proc_compatible[idx, w] || continue
        proc = all_procs[w]
        data_ready_ns, runtime_ns, ncopies = _eft_ready_and_runtime(state, cache, idx, w, copies)
        finish = _peek_slot(state, proc, data_ready_ns, runtime_ns)
        push!(cand, (proc, data_ready_ns, runtime_ns, finish, ncopies))
        finish < best_finish && (best_finish = finish)
    end

    if isempty(cand)
        task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
        throw(Sch.SchedulingException("IteratedGreedyScheduler: no compatible processor for task $idx (scope: $task_scope)"))
    end

    # Uniform choice among candidates within the RCL threshold, via reservoir
    # sampling so no second allocation is needed. `best_finish` is always
    # in-threshold, so at least one candidate is always selectable.
    threshold = best_finish * (1.0 + alpha)
    chosen = cand[1]
    n_in = 0
    @inbounds for c in cand
        if c[4] <= threshold
            n_in += 1
            if rand(rng) * n_in < 1.0   # replace with probability 1/n_in
                chosen = c
            end
        end
    end

    proc, dr, rt, _, nc = chosen
    state.task_proc[idx] = proc
    state.task_finish_ns[idx] = _claim_slot!(state, proc, dr, rt)
    _eft_record_copies!(copies, cache, idx, cache.proc_to_idx[proc], state.task_finish_ns[idx], nc)
    return proc
end

function greedy_assign_task!(state::ScheduleState, snap::MT.MetricsSnapshot,
                              dag_spec::DAGSpec, all_procs::Vector{Processor}, idx::Int)
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    return greedy_assign_task!(state, snap, dag_spec, all_procs, idx, cache)
end

function greedy_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                          dag_spec::DAGSpec, all_procs::Vector{Processor};
                          task_order::Union{Nothing, AbstractVector{Int}}=nothing,
                          cache::Union{EFTCostCache, Nothing}=nothing)
    if cache === nothing
        cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    end
    order = task_order === nothing ? (1:nv(dag_spec.g)) : task_order
    # Track where the plan leaves copies of each data object as we go, so a
    # later consumer is costed from the nearest one, after its writer finishes
    # (see `EFTCopies`). Index order is a valid topological order, so every
    # writer is placed before its consumers.
    copies = _eft_copies(cache)
    for idx in order
        greedy_assign_task!(state, snap, dag_spec, all_procs, idx, cache; copies)
    end
    return state
end

function datadeps_schedule_dag_aot!(scheduler::GreedyScheduler, schedule, dag_spec, all_procs, all_scope)
    snap = MT.snapshot(MT.global_metrics_cache())
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    state = ScheduleState()
    greedy_schedule!(state, snap, dag_spec, all_procs; cache=cache)
    for idx in 1:nv(dag_spec.g)
        task = dag_spec.id_to_task[idx]
        proc = state.task_proc[idx]
        schedule[task] = proc
        # Propagate our AOT-computed per-task runtime to Sch's fast path.
        _propagate_aot_time_util_from_cache!(dag_spec, cache, idx, proc)
    end
    return
end

# Original (uncached) arg-ready helpers with unchanged 5-arg signatures.
# Kept because tests exercise them directly.

function _greedy_earliest_data_ready_ns(snap, dag_spec::DAGSpec, spec,
                                          target_space::MemorySpace, state::ScheduleState)
    earliest_ns = 0.0
    for arg in spec.fargs
        raw_val, _ = unwrap_inout(value(arg))
        ready_ns = _greedy_arg_ready_time_ns(raw_val, snap, dag_spec, target_space, state)
        if ready_ns > earliest_ns
            earliest_ns = ready_ns
        end
    end
    return earliest_ns
end

function _greedy_arg_ready_time_ns(val::Chunk, snap::MT.MetricsSnapshot, ::DAGSpec,
                                    target_space::MemorySpace, ::ScheduleState)
    source_space = memory_space(val)
    source_space == target_space && return 0.0
    size_bytes = something(_eft_known_size(val), Float64(GREEDY_DEFAULT_OUTPUT_SIZE))
    rate_lookup = metrics_lookup_move_rate(snap, source_space, target_space)
    rate = rate_lookup === nothing ? GREEDY_DEFAULT_TRANSFER_RATE : rate_lookup
    return size_bytes / Float64(rate) * 1e9
end

function _greedy_arg_ready_time_ns(val::DTask, snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                    target_space::MemorySpace, state::ScheduleState)
    dep_id = get(dag_spec.uid_to_id, val.uid, nothing)
    if dep_id === nothing
        # Produced outside the region: cost the data it carries (see `EFTArg`).
        c = _eft_resolve_chunk(val, dag_spec)
        return c === nothing ? 0.0 : _greedy_arg_ready_time_ns(c, snap, dag_spec, target_space, state)
    end
    dep_proc = get(state.task_proc, dep_id, nothing)
    dep_proc === nothing && return 0.0
    dep_finish = get(state.task_finish_ns, dep_id, 0.0)
    source_space = only(memory_spaces(dep_proc))
    source_space == target_space && return dep_finish
    rate_lookup = metrics_lookup_move_rate(snap, source_space, target_space)
    rate = rate_lookup === nothing ? GREEDY_DEFAULT_TRANSFER_RATE : rate_lookup
    transfer_ns = Float64(GREEDY_DEFAULT_OUTPUT_SIZE) / Float64(rate) * 1e9
    return dep_finish + transfer_ns
end

function _greedy_arg_ready_time_ns(::Any, ::MT.MetricsSnapshot, ::DAGSpec,
                                    ::MemorySpace, ::ScheduleState)
    return 0.0
end



### Iterated Greedy ###

const IG_DEFAULT_N_ITERS = 32
const IG_DEFAULT_DESTROY_FRAC = 0.30
# Ruiz & Stützle (2005/2007) §3.4 tune the destruction size to a *fixed count*
# d, with d=4 the best-performing level (not statistically different from 3 or
# 5; very low and very high d are significantly worse). Our DAGs are small
# (K=10..64), so we keep `destroy_frac` as an escape hatch but cap the actual
# count at `IG_DEFAULT_DESTROY_COUNT`, which yields d=4 for K>=14 and d=3 at
# K=10 -- both within the paper's tuned-optimal band.
const IG_DEFAULT_DESTROY_COUNT = 4
# Ruiz & Stützle §3.2 use an SA-like acceptance criterion with a *constant*
# temperature (eq. 1, after Osman & Potts 1989):
#   Temperature = T * (sum_ij p_ij) / (n * m * 10) = T * mean(p_ij) / 10
# with T the only acceptance parameter. Their §3.4 DOE finds T=0.5 best (0.0 =
# strict/greedy acceptance stagnates). We compute the mean over compatible
# (task, proc) runtimes; see `_ig_acceptance_temperature`.
const IG_DEFAULT_TEMPERATURE = 0.5
# Restricted-candidate-list width for IG's stochastic reconstruction: a
# destroyed task is placed uniformly at random among processors whose EFT is
# within `(1+IG_DEFAULT_ALPHA)` of the best. `alpha=0` collapses to
# deterministic greedy. NOTE: Ruiz & Stützle's construction is deterministic
# NEH best-insertion; the sequence-position neighborhood of the flowshop makes
# that construction non-trivial. Task->processor assignment has no such
# neighborhood (a re-derived task returns to the same proc under pinned
# predecessors), so we randomize the construction GRASP-style to give IG a real
# search space. This is a deliberate adaptation, not the paper's mechanism.
const IG_DEFAULT_ALPHA = 0.10
# `Inf` disables the wall-clock stop; callers (e.g. benchmarks) opt in by
# passing a finite budget.
const IG_DEFAULT_TIME_LIMIT_SEC = Inf

# Ruiz & Stützle §3.2 eq. (1): constant acceptance temperature proportional to
# the mean per-task work. Averaged over compatible (task, proc) pairs only, so
# the `GREEDY_DEFAULT_RUNTIME_NS` placeholders written for incompatible pairs
# in the cost cache do not inflate the scale.
function _ig_acceptance_temperature(cache::EFTCostCache, temperature::Float64)
    total = 0.0
    count = 0
    n_tasks, n_procs = size(cache.task_times)
    @inbounds for k in 1:n_tasks, w in 1:n_procs
        cache.proc_compatible[k, w] || continue
        total += cache.task_times[k, w]
        count += 1
    end
    count == 0 && return 0.0
    return temperature * (total / count) / 10.0
end

"""
    IteratedGreedyScheduler{S<:DataDepsScheduler} <: DataDepsScheduler

Iterated Greedy (Ruiz & Stützle 2007) on top of an inner DAG-AOT scheduler.

Starts from the inner scheduler's full schedule, then repeats: destroy a
random fraction of task assignments, reinsert them in topological order via
`greedy_assign_task!`, and keep the new schedule iff its `cost_of_schedule`
improves on the best-so-far. The inner scheduler is consulted only to build
the seed schedule; per-iteration reinsertion always uses the greedy primitive
so the iteration cost is `O(K · W)`.

The acceptance rule is strict-improvement (hill-climbing); probabilistic
acceptance of worsening neighbors is left to `SimulatedAnnealingScheduler`.

Fields:
- `inner::S`            — initial-solution provider (default `GreedyScheduler`).
- `n_iters::Int`        — destroy/reinsert cycles per call.
- `destroy_frac::Float64` — fraction of tasks destroyed per cycle, in (0, 1].
- `rng::Random.AbstractRNG` — RNG used for destroy-set sampling.
- `time_limit_sec::Float64` — wall-clock stop, checked between iterations.
                              `Inf` (default) disables the stop; a finite
                              value returns the best-so-far the moment the
                              budget is exceeded, so the scheduler always
                              terminates within one iteration of the limit.

The schedule cache is delegated to `inner` so entries are partitioned by
inner-scheduler type, matching the `TimedScheduler` wrapper convention used
elsewhere in this file.
"""
struct IteratedGreedyScheduler{S<:DataDepsScheduler, R<:Random.AbstractRNG} <: DataDepsScheduler
    inner::S
    n_iters::Int
    destroy_frac::Float64
    rng::R
    time_limit_sec::Float64

    function IteratedGreedyScheduler(inner::S;
                                     n_iters::Integer=IG_DEFAULT_N_ITERS,
                                     destroy_frac::Real=IG_DEFAULT_DESTROY_FRAC,
                                     rng::R=Random.default_rng(),
                                     time_limit_sec::Real=IG_DEFAULT_TIME_LIMIT_SEC) where {S<:DataDepsScheduler, R<:Random.AbstractRNG}
        n_iters >= 0 || throw(ArgumentError("IteratedGreedyScheduler: n_iters must be ≥ 0, got $n_iters"))
        (destroy_frac > 0 && destroy_frac <= 1) ||
            throw(ArgumentError("IteratedGreedyScheduler: destroy_frac must be in (0, 1], got $destroy_frac"))
        time_limit_sec > 0 || throw(ArgumentError("IteratedGreedyScheduler: time_limit_sec must be > 0, got $time_limit_sec"))
        return new{S, R}(inner, Int(n_iters), Float64(destroy_frac), rng, Float64(time_limit_sec))
    end
end

IteratedGreedyScheduler(; kwargs...) = IteratedGreedyScheduler(GreedyScheduler(); kwargs...)

# Hierarchical scheduling calls `similar` per partition to avoid sharing mutable
# state (esp. the RNG) across the parallel per-partition scheduling tasks. Deep-
# copy the RNG so each partition-shard produces independent, race-free samples;
# recursively call `similar` on the inner scheduler so its own mutable state is
# refreshed too. Static configuration (n_iters, destroy_frac) carries through
# unchanged so the shard's behaviour matches the original's.
datadeps_uses_aot(::IteratedGreedyScheduler) = true
Base.similar(s::IteratedGreedyScheduler) =
    IteratedGreedyScheduler(similar(s.inner);
                            n_iters=s.n_iters,
                            destroy_frac=s.destroy_frac,
                            rng=copy(s.rng),
                            time_limit_sec=s.time_limit_sec)

# Forward equivalence / cache / argspec hooks so cache reuse is partitioned by
# the inner scheduler's type, not by IG's own wrapper type. Same idea as the
# bench's TimedScheduler wrapper.
datadeps_schedule_cache(sched::IteratedGreedyScheduler) =
    datadeps_schedule_cache(sched.inner)
datadeps_dag_equivalent(sched::IteratedGreedyScheduler, dspec1::DAGSpec, dspec2::DAGSpec) =
    datadeps_dag_equivalent(sched.inner, dspec1, dspec2)
datadeps_argspec_equivalent(sched::IteratedGreedyScheduler, a1::DatadepsArgSpec, a2::DatadepsArgSpec) =
    datadeps_argspec_equivalent(sched.inner, a1, a2)
datadeps_ainfo_equivalent(sched::IteratedGreedyScheduler, a1::AbstractAliasing, a2::AbstractAliasing) =
    datadeps_ainfo_equivalent(sched.inner, a1, a2)

"""
    iterated_greedy_step!(state, snap, dag_spec, all_procs, destroyed)

Reconstruct `state` by replaying every task index not in `destroyed` at its
existing `task_proc` assignment, then assigning each destroyed task via
`greedy_assign_task!`. Both passes walk task IDs in increasing order, which
is a valid topological order since `dag_add_task!` appends parents before
children.

Mutates and returns `state`. The caller is responsible for providing a
freshly-`copy(prev_state)` if the previous state must be preserved on
rejection.
"""
# Take all arguments after the function. `spec.fargs` is a `Tuple` for typed
# tasks (`DTaskSpec{true}`) and a `Vector{Argument}` otherwise. `Base.view`
# is not defined for `Tuple`, so `@view fargs[2:end]` breaks under typed
# tasks; use `Base.tail` for the tuple case (zero allocation) and a view
# for the vector case.
_eft_tail_args(fargs::Tuple) = Base.tail(fargs)
_eft_tail_args(fargs::AbstractVector) = @view fargs[2:end]

# Diagnostics for the signature lookup: set `DAGGER_TRACE_EFT_LOOKUP=1` to
# count hits/misses and dump the first few missed signatures. Gated behind a
# `Ref{Bool}` load because `_eft_runtime_ns` runs O(tasks x procs) times.
const TRACE_EFT_LOOKUP = Ref{Union{Nothing,Bool}}(nothing)
const EFT_LOOKUP_HITS = Threads.Atomic{Int}(0)
const EFT_LOOKUP_MISSES = Threads.Atomic{Int}(0)
function trace_eft_lookup()
    tr = TRACE_EFT_LOOKUP[]
    tr === nothing || return tr
    tr = get(ENV, "DAGGER_TRACE_EFT_LOOKUP", "0") != "0"
    TRACE_EFT_LOOKUP[] = tr
    return tr
end

# `spec.fargs` carry datadeps annotations (`In`/`Out`/`InOut`/`Deps`), which are
# stripped before the task executes. `Sch.signature` resolves an annotated arg
# through `chunktype(::InOut{T}) where T = T` -- a *type-level* unwrap that
# yields the `Chunk{...}` type parameter and cannot recurse further. The
# recorded signature, built at execution time, sees a bare `Chunk` instance and
# so resolves through `chunktype(c::Chunk) = c.chunktype` to the materialized
# type (e.g. `Matrix{Float64}`). Unwrapping the annotation here hands
# `Sch.signature` the same bare `Chunk` the write side saw, so both sides
# construct an identical signature and `LookupExact(SignatureMetric(), sig)` can
# match. Without this every lookup misses all four tiers of
# `_runtime_lookup_chain` and every task falls back to
# `GREEDY_DEFAULT_RUNTIME_NS`, flattening the cost model.
_eft_unwrap_arg(arg) = with_value(arg, first(unwrap_inout(value(arg))))

function _eft_runtime_ns(spec, proc::Processor)
    f = _eft_unwrap_arg(spec.fargs[1])
    tail = map(_eft_unwrap_arg, _eft_tail_args(spec.fargs))
    sig = Sch.signature(f, tail)
    worker_id = root_worker_id(proc)
    # From the running per-signature summary (see `CostSummary`), not the
    # per-task cache: that cache keeps only the most recent tasks, so for a
    # region larger than its bound the signatures that ran first had no
    # samples left by planning time and fell to the placeholder. The summary
    # has the same fallback chain (exact processor, type on this worker,
    # type, any) and costs one lookup per (task, candidate processor).
    runtime_lookup = runtime_estimate(global_cost_summary(), sig.hash, proc, worker_id)
    if trace_eft_lookup()
        if runtime_lookup === nothing
            n = Threads.atomic_add!(EFT_LOOKUP_MISSES, 1)
            n < 5 && @warn "EFT lookup MISS" sig proc
        else
            Threads.atomic_add!(EFT_LOOKUP_HITS, 1)
        end
    end
    return runtime_lookup === nothing ? Float64(GREEDY_DEFAULT_RUNTIME_NS) : Float64(runtime_lookup)
end

# Replays the schedule in increasing task-index order: destroyed tasks are
# reassigned via `greedy_assign_task!`; preserved tasks keep their proc but
# their finish times are recomputed fresh from the now-current state. The
# recompute (rather than preserving stale finish times) is required for SA
# to evaluate ΔC against the schedule's true makespan.
function _replay_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                            dag_spec::DAGSpec, all_procs::Vector{Processor},
                            destroyed::AbstractSet{Int},
                            cache::EFTCostCache;
                            rng::Union{Nothing,Random.AbstractRNG}=nothing,
                            alpha::Float64=IG_DEFAULT_ALPHA)
    # Only the finish-time and proc-ready-time dicts need to be cleared for a
    # fresh replay; `task_proc` is either overwritten by `greedy_assign_task!`
    # (destroyed tasks) or read as the previous assignment (preserved tasks).
    # Since the loop walks task ids in increasing order and each iteration
    # only reads/writes `task_proc[idx]` for its own idx, there is no aliasing
    # hazard from skipping the copy.
    #
    # `rng === nothing` (the default) reconstructs destroyed tasks with the
    # deterministic `greedy_assign_task!` — used by every non-IG caller,
    # including SA (which always passes an empty `destroyed` set). When an rng
    # is supplied (IG only), destroyed tasks use the randomized variant so IG
    # actually searches. Greedy is untouched: `greedy_schedule!` never routes
    # through here.
    empty!(state.task_finish_ns)
    empty!(state.proc_ready_ns)
    empty!(state.proc_slots)

    # Same data-location model as `greedy_schedule!`, so a replayed seed costs
    # exactly what the seed did and IG/SA compare like with like.
    copies = _eft_copies(cache)
    @inbounds for idx in 1:nv(dag_spec.g)
        if idx in destroyed
            if rng === nothing
                greedy_assign_task!(state, snap, dag_spec, all_procs, idx, cache; copies)
            else
                greedy_assign_task_randomized!(state, snap, dag_spec, all_procs, idx, cache, rng;
                                               alpha=alpha, copies)
            end
        else
            proc = state.task_proc[idx]
            w = get(cache.proc_to_idx, proc, 0)
            spec = dag_spec.id_to_spec[idx]
            ncopies = 0
            if w == 0
                target_space = only(memory_spaces(proc))
                data_ready_ns = _greedy_earliest_data_ready_ns(snap, dag_spec, spec, target_space, state)
                runtime_ns = _eft_runtime_ns(spec, proc)
            else
                data_ready_ns, runtime_ns, ncopies = _eft_ready_and_runtime(state, cache, idx, w, copies)
            end
            state.task_finish_ns[idx] = _claim_slot!(state, proc, data_ready_ns, runtime_ns)
            w == 0 || _eft_record_copies!(copies, cache, idx, w, state.task_finish_ns[idx], ncopies)
        end
    end
    return state
end

# Backward-compat wrapper: builds a cache on demand for callers (tests etc.)
# that use the historical 5-arg signature.
function _replay_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                            dag_spec::DAGSpec, all_procs::Vector{Processor},
                            destroyed::AbstractSet{Int})
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    return _replay_schedule!(state, snap, dag_spec, all_procs, destroyed, cache)
end

function iterated_greedy_step!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                dag_spec::DAGSpec, all_procs::Vector{Processor},
                                destroyed::AbstractSet{Int},
                                cache::EFTCostCache;
                                rng::Union{Nothing,Random.AbstractRNG}=nothing,
                                alpha::Float64=IG_DEFAULT_ALPHA)
    return _replay_schedule!(state, snap, dag_spec, all_procs, destroyed, cache; rng=rng, alpha=alpha)
end

function iterated_greedy_step!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                dag_spec::DAGSpec, all_procs::Vector{Processor},
                                destroyed::AbstractSet{Int})
    return _replay_schedule!(state, snap, dag_spec, all_procs, destroyed)
end

"""
    iterated_greedy_schedule!(state, snap, dag_spec, all_procs;
                              n_iters, destroy_frac, rng) -> ScheduleState

Run IG on top of an already-initialized `state` (typically produced by the
inner scheduler's pass). Returns the best `ScheduleState` found across
`n_iters` destroy/reinsert cycles, judged by `cost_of_schedule`.

Exposed as a primitive (alongside `greedy_schedule!`) so future schedulers
(SA, hybrid IG+SA pipelines) can drive it directly without instantiating an
`IteratedGreedyScheduler`.
"""
function iterated_greedy_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                    dag_spec::DAGSpec, all_procs::Vector{Processor};
                                    n_iters::Integer=IG_DEFAULT_N_ITERS,
                                    destroy_frac::Real=IG_DEFAULT_DESTROY_FRAC,
                                    rng::Random.AbstractRNG=Random.default_rng(),
                                    cache::Union{EFTCostCache, Nothing}=nothing,
                                    time_limit_sec::Real=IG_DEFAULT_TIME_LIMIT_SEC)
    n_iters >= 0 || throw(ArgumentError("iterated_greedy_schedule!: n_iters must be ≥ 0"))
    (destroy_frac > 0 && destroy_frac <= 1) ||
        throw(ArgumentError("iterated_greedy_schedule!: destroy_frac must be in (0, 1]"))
    time_limit_sec > 0 || throw(ArgumentError("iterated_greedy_schedule!: time_limit_sec must be > 0"))
    n_tasks = nv(dag_spec.g)
    (n_tasks == 0 || n_iters == 0) && return state
    if cache === nothing
        cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    end

    # Two tracked solutions, per Ruiz & Stützle §3.2 (and standard SA/ILS):
    #   `best_*`      — best found so far; only ever improves; returned.
    #   `incumbent_*` — the current solution the search walks from; the SA-like
    #                   acceptance criterion may move it *uphill* to escape
    #                   local optima. Destruction always operates on the
    #                   incumbent, not on best. Conflating the two (accepting a
    #                   worse solution *into* best) would forfeit the guarantee
    #                   that IG never returns worse than its greedy seed.
    best_state = copy(state)
    best_cost = cost_of_schedule(best_state)
    incumbent = copy(state)
    incumbent_cost = best_cost

    # Reset in place via `_copy_state!` to avoid Dict allocations in the loop.
    candidate = copy(state)

    # Ruiz & Stützle §3.4: fixed destruction count d=4, capped at K. See
    # `IG_DEFAULT_DESTROY_COUNT`. `destroy_frac` is retained as an escape hatch.
    n_destroy = max(1, ceil(Int, destroy_frac * n_tasks))
    n_destroy = min(n_destroy, IG_DEFAULT_DESTROY_COUNT, n_tasks)

    # Constant acceptance temperature, eq. (1). Zero temperature recovers strict
    # (greedy) acceptance.
    temperature = _ig_acceptance_temperature(cache, IG_DEFAULT_TEMPERATURE)

    # Shared buffers reused across iters to avoid allocations.
    perm_buf = collect(1:n_tasks)
    destroyed = Set{Int}()
    sizehint!(destroyed, n_destroy)

    # Wall-clock guard checked once per outer iteration. Elapsed nanoseconds
    # are computed as `time_ns() - start_ns` (unsigned subtraction, so no
    # overflow arithmetic on the deadline itself). `Inf` disables the guard
    # by setting `budget_ns` to the maximum representable `UInt64`, ensuring
    # the comparison never trips.
    start_ns = time_ns()
    budget_ns = isinf(time_limit_sec) ? typemax(UInt64) :
                round(UInt64, time_limit_sec * 1e9)

    for _ in 1:n_iters
        (time_ns() - start_ns) >= budget_ns && break
        # Sample `n_destroy` distinct task IDs uniformly at random. Doing a
        # partial Fisher–Yates on perm_buf is O(n_destroy) and avoids
        # allocating a fresh randperm vector each iter.
        @inbounds for i in 1:n_destroy
            j = rand(rng, i:n_tasks)
            perm_buf[i], perm_buf[j] = perm_buf[j], perm_buf[i]
        end
        empty!(destroyed)
        @inbounds for i in 1:n_destroy
            push!(destroyed, perm_buf[i])
        end

        # Destruct + (randomized) reconstruct from the *incumbent*.
        _copy_state!(candidate, incumbent)
        iterated_greedy_step!(candidate, snap, dag_spec, all_procs, destroyed, cache; rng=rng)
        new_cost = cost_of_schedule(candidate)

        # Track best-so-far (monotone).
        if new_cost < best_cost
            _copy_state!(best_state, candidate)
            best_cost = new_cost
        end

        # SA-like acceptance into the incumbent, eq. (1). Better always accepted;
        # worse accepted with probability exp(-ΔC / temperature).
        ΔC = new_cost - incumbent_cost
        if ΔC < 0 || (temperature > 0 && rand(rng) < exp(-ΔC / temperature))
            _copy_state!(incumbent, candidate)
            incumbent_cost = new_cost
        end
    end
    return best_state
end

function datadeps_schedule_dag_aot!(scheduler::IteratedGreedyScheduler,
                                    schedule, dag_spec, all_procs, all_scope)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return

    snap = MT.snapshot(MT.global_metrics_cache())
    # Build the cost cache once and share it between the greedy seed and IG.
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)

    state = ScheduleState()
    greedy_schedule!(state, snap, dag_spec, all_procs; cache=cache)

    state = iterated_greedy_schedule!(state, snap, dag_spec, all_procs;
                                      time_limit_sec=scheduler.time_limit_sec,
                                       n_iters=scheduler.n_iters,
                                       destroy_frac=scheduler.destroy_frac,
                                       rng=scheduler.rng,
                                       cache=cache)

    @inbounds for idx in 1:n_tasks
        task = dag_spec.id_to_task[idx]
        proc = state.task_proc[idx]
        schedule[task] = proc
        _propagate_aot_time_util_from_cache!(dag_spec, cache, idx, proc)
    end
    return
end

### Simulated Annealing ###

# Defaults follow Orsila, Salminen, Hämäläinen 2008 §4.3 and §5.3.
const SA_DEFAULT_Q = 0.95
# Orsila §4.3: k widens the closed-form temperature range [Tf, T0] (Eq. 18/19).
# Suitable values are [1, 9]; k=1 gives ~27% final-level worsening acceptance,
# k=2 ~12%. Orsila et al. (2007) use k=2 -- "reaches a local minimum more
# likely in the end, but is more expensive than k=1" -- so k=2 is the paper's
# own thoroughness/cost tradeoff and is adopted here. (Note: k does not help
# cross the GPU cost cliff; a 250x off-GPU move is rejected at any in-range T.)
const SA_DEFAULT_K = 2.0
const SA_DEFAULT_N_RESTARTS = 1
const SA_TF_FLOOR = 1e-12
# Probability that a proposed SA move targets a critical-path task rather than
# a uniformly-random one (Orsila §3.7.1 ECP move; Wild et al. 2003 report it
# "significantly better than single move with directed acyclic graphs").
const SA_ECP_BIAS_PROB = 0.5
# See `IG_DEFAULT_TIME_LIMIT_SEC`. When SA wraps an IG seed inside
# `datadeps_schedule_dag_aot!(::SimulatedAnnealingScheduler, ...)`, both the
# seed and the SA refinement share the same clock but are governed by their
# own `time_limit_sec` fields, so setting both to 60 s does NOT double the
# effective budget of the SA pipeline. See the docstring for details.
const SA_DEFAULT_TIME_LIMIT_SEC = Inf

"""
    SimulatedAnnealingScheduler{S<:DataDepsScheduler, R<:Random.AbstractRNG} <: DataDepsScheduler

Simulated annealing (Kirkpatrick et al. 1983) over the same EFT cost model
used by `GreedyScheduler` and `IteratedGreedyScheduler`. The algorithm
follows the best-practice parameterization of Orsila et al. (2008):
geometric cooling, normalized inverse exponential acceptance, coupled
temperature-and-rejection termination, and the closed-form temperature
range of their §4.3 derived from the per-(task, processor) runtime
distribution.

Fields:
- `inner::S`            — initial-solution provider. Default
                          `IteratedGreedyScheduler()` so SA refines an
                          already-improved seed. Only
                          `GreedyScheduler` and `IteratedGreedyScheduler`
                          inners are honored as seed sources; any other
                          subtype is treated as a Greedy seed.
- `q::Float64`          — geometric cooling factor in (0, 1).
- `k::Float64`          — coefficient `k > 0` in Orsila §4.3 Eqs. 18, 19.
- `n_restarts::Int`     — independent SA runs, each seeded from the
                          best-known solution so far (Orsila §5.3 rule 7).
- `time_limit_sec::Float64` — wall-clock stop for the SA pipeline in
                          `datadeps_schedule_dag_aot!`, checked between
                          restarts and once per cooling level. `Inf`
                          (default) disables the stop; a finite value
                          returns the best-so-far state once the budget
                          is exceeded. When an `IteratedGreedyScheduler`
                          seed is used, the seed observes its own
                          `time_limit_sec`; the two budgets are summed
                          (worst-case), matching Julian's requested
                          "quick-and-dirty" semantics.
- `rng::R`              — RNG used for moves and acceptance sampling.
                          The `rng` is mutated during scheduling, so a
                          single `SimulatedAnnealingScheduler` instance
                          must not be shared across concurrent
                          `spawn_datadeps` blocks.

The schedule cache and DAG-equivalence hooks are delegated to `inner`, so
cached schedules remain partitioned per inner-scheduler type.
"""
struct SimulatedAnnealingScheduler{S<:DataDepsScheduler, R<:Random.AbstractRNG} <: DataDepsScheduler
    inner::S
    q::Float64
    k::Float64
    n_restarts::Int
    rng::R
    time_limit_sec::Float64

    function SimulatedAnnealingScheduler(inner::S;
                                          q::Real=SA_DEFAULT_Q,
                                          k::Real=SA_DEFAULT_K,
                                          n_restarts::Integer=SA_DEFAULT_N_RESTARTS,
                                          rng::R=Random.default_rng(),
                                          time_limit_sec::Real=SA_DEFAULT_TIME_LIMIT_SEC) where {S<:DataDepsScheduler, R<:Random.AbstractRNG}
        (0 < q < 1) || throw(ArgumentError("SimulatedAnnealingScheduler: q must be in (0, 1), got $q"))
        k > 0 || throw(ArgumentError("SimulatedAnnealingScheduler: k must be > 0, got $k"))
        n_restarts >= 1 || throw(ArgumentError("SimulatedAnnealingScheduler: n_restarts must be ≥ 1, got $n_restarts"))
        time_limit_sec > 0 || throw(ArgumentError("SimulatedAnnealingScheduler: time_limit_sec must be > 0, got $time_limit_sec"))
        return new{S, R}(inner, Float64(q), Float64(k), Int(n_restarts), rng, Float64(time_limit_sec))
    end
end

SimulatedAnnealingScheduler(; kwargs...) =
    SimulatedAnnealingScheduler(IteratedGreedyScheduler(); kwargs...)

# See the note on `similar(::IteratedGreedyScheduler)`: hierarchical scheduling
# hands each partition its own scheduler shard, so we deep-copy the RNG and
# recursively refresh the inner scheduler, while preserving the parameterisation
# (q, k, n_restarts).
datadeps_uses_aot(::SimulatedAnnealingScheduler) = true
Base.similar(s::SimulatedAnnealingScheduler) =
    SimulatedAnnealingScheduler(similar(s.inner);
                                 q=s.q, k=s.k, n_restarts=s.n_restarts,
                                 rng=copy(s.rng),
                                 time_limit_sec=s.time_limit_sec)

datadeps_schedule_cache(sched::SimulatedAnnealingScheduler) =
    datadeps_schedule_cache(sched.inner)
datadeps_dag_equivalent(sched::SimulatedAnnealingScheduler, dspec1::DAGSpec, dspec2::DAGSpec) =
    datadeps_dag_equivalent(sched.inner, dspec1, dspec2)
datadeps_argspec_equivalent(sched::SimulatedAnnealingScheduler, a1::DatadepsArgSpec, a2::DatadepsArgSpec) =
    datadeps_argspec_equivalent(sched.inner, a1, a2)
datadeps_ainfo_equivalent(sched::SimulatedAnnealingScheduler, a1::AbstractAliasing, a2::AbstractAliasing) =
    datadeps_ainfo_equivalent(sched.inner, a1, a2)

# Cost-matrix aggregates for the Orsila §4.3 closed-form T0/Tf.
struct SAEnergyParams
    t_min::Float64
    t_max::Float64
    t_min_sum::Float64
    t_max_sum::Float64
end

function _sa_compatible_procs(spec, all_procs::Vector{Processor})
    task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
    return filter(p -> proc_in_scope(p, task_scope), all_procs)
end

function _sa_compute_energy_params(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                    all_procs::Vector{Processor},
                                    cache::EFTCostCache)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return SAEnergyParams(0.0, 0.0, 0.0, 0.0)
    n_procs = length(all_procs)

    t_min = Inf
    t_max = 0.0
    t_min_sum = 0.0
    t_max_sum = 0.0

    @inbounds for idx in 1:n_tasks
        task_min = Inf
        task_max = 0.0
        any_compat = false
        for w in 1:n_procs
            cache.proc_compatible[idx, w] || continue
            any_compat = true
            r = cache.task_times[idx, w]
            r < task_min && (task_min = r)
            r > task_max && (task_max = r)
        end
        if !any_compat
            throw(Sch.SchedulingException("SimulatedAnnealingScheduler: no compatible processor for task $idx"))
        end

        t_min = min(t_min, task_min)
        t_max = max(t_max, task_max)
        t_min_sum += task_min
        t_max_sum += task_max
    end

    return SAEnergyParams(t_min, t_max, t_min_sum, t_max_sum)
end

function _sa_compute_energy_params(snap::MT.MetricsSnapshot, dag_spec::DAGSpec,
                                    all_procs::Vector{Processor})
    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    return _sa_compute_energy_params(snap, dag_spec, all_procs, cache)
end

# Normalized inverse exponential acceptance (Orsila Eq. 6). ΔC = 0 yields
# P = 0.5 by design (Orsila §3.3.1), letting SA drift between equally-good
# solutions.
function _sa_accept(ΔC::Float64, T::Float64, C0::Float64, rng::Random.AbstractRNG)
    ΔC < 0 && return true
    denom = C0 * T
    denom <= 0 && return false
    arg = ΔC / denom
    arg > 700.0 && return false   # exp(arg) overflows; P ≈ 0
    return rand(rng) < 1.0 / (1.0 + exp(arg))
end

# Single-task move per Orsila §3.6.1. The current proc is excluded from
# the alternative set (Orsila §3.6) so the move is never a no-op when the
# task has at least one other compatible proc.
# Orsila §3.7.1 ECP (Enhanced Critical Path) move: bias task selection toward
# the critical path -- the chain of largest cumulative compute+communication,
# which determines the makespan. `task_finish_ns` is the exact per-task finish
# under the current schedule, so a task's finish time is a direct proxy for how
# close it is to the critical-path tail (the sink has the maximum finish).
#
# Rather than always taking the single max-finish task (which would retry the
# same sink on every biased move, wasting diversity), we roulette-select with
# probability proportional to finish time: every task on or near the critical
# path is a likely target, the sink most likely, off-path tasks rarely. With
# probability `1 - SA_ECP_BIAS_PROB` we fall back to a uniform pick to keep the
# neighborhood ergodic.
function _sa_select_task_ecp(candidate::ScheduleState, n_tasks::Int,
                             rng::Random.AbstractRNG)
    if rand(rng) < SA_ECP_BIAS_PROB
        total = 0.0
        @inbounds for idx in 1:n_tasks
            total += get(candidate.task_finish_ns, idx, 0.0)
        end
        if total > 0.0
            threshold = rand(rng) * total
            acc = 0.0
            @inbounds for idx in 1:n_tasks
                acc += get(candidate.task_finish_ns, idx, 0.0)
                acc >= threshold && return idx
            end
        end
    end
    return rand(rng, 1:n_tasks)
end

function _sa_propose_neighbor!(candidate::ScheduleState, snap::MT.MetricsSnapshot,
                                dag_spec::DAGSpec, all_procs::Vector{Processor},
                                rng::Random.AbstractRNG,
                                cache::EFTCostCache)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return candidate

    task_idx = _sa_select_task_ecp(candidate, n_tasks, rng)
    current_proc = candidate.task_proc[task_idx]
    n_procs = length(all_procs)

    # Uniformly pick a scope-compatible proc different from the current one,
    # using the cache's compatibility matrix. First count alternatives to
    # size the sample; then step through and take the pick-th match.
    n_alt = 0
    @inbounds for w in 1:n_procs
        cache.proc_compatible[task_idx, w] || continue
        all_procs[w] === current_proc && continue
        n_alt += 1
    end
    n_alt == 0 && return candidate   # forced assignment; no-op move

    pick = rand(rng, 1:n_alt)
    new_proc = current_proc
    seen = 0
    @inbounds for w in 1:n_procs
        cache.proc_compatible[task_idx, w] || continue
        all_procs[w] === current_proc && continue
        seen += 1
        if seen == pick
            new_proc = all_procs[w]
            break
        end
    end
    candidate.task_proc[task_idx] = new_proc

    _replay_schedule!(candidate, snap, dag_spec, all_procs, Set{Int}(), cache)
    return candidate
end

"""
    simulated_annealing_schedule!(state, snap, dag_spec, all_procs;
                                  q, k, n_restarts, rng) -> ScheduleState

SA refinement on top of an already-initialized `state`. Returns the best
`ScheduleState` found across `n_restarts` independent runs, each judged by
`cost_of_schedule` and accepted via Orsila's normalized inverse exponential
rule. The initial and final temperatures are derived in closed form from
the snapshot's EFT cost matrix per Orsila §4.3:

    T0 = k * t_max / t_min_sum         (Eq. 18)
    Tf = t_min / (k * t_max_sum)       (Eq. 19)

Inner-loop length is `L = K · max(W − 1, 1)` (§5.3 rule 1), termination is
the coupled `Temp(i) ≤ Tf ∧ R ≥ Rmax` with `Rmax = L` (§3.9.6, §5.3
rule 4), and the best-known solution is preserved across restarts so SA
never returns a state worse than `state`.

Exposed as a primitive (alongside `greedy_schedule!` and
`iterated_greedy_schedule!`) for reuse by hybrid pipelines.
"""
function simulated_annealing_schedule!(state::ScheduleState, snap::MT.MetricsSnapshot,
                                        dag_spec::DAGSpec, all_procs::Vector{Processor};
                                        q::Real=SA_DEFAULT_Q, k::Real=SA_DEFAULT_K,
                                        n_restarts::Integer=SA_DEFAULT_N_RESTARTS,
                                        rng::Random.AbstractRNG=Random.default_rng(),
                                        cache::Union{EFTCostCache, Nothing}=nothing,
                                        time_limit_sec::Real=SA_DEFAULT_TIME_LIMIT_SEC)
    (0 < q < 1) || throw(ArgumentError("simulated_annealing_schedule!: q must be in (0, 1)"))
    k > 0 || throw(ArgumentError("simulated_annealing_schedule!: k must be > 0"))
    n_restarts >= 1 || throw(ArgumentError("simulated_annealing_schedule!: n_restarts must be ≥ 1"))
    time_limit_sec > 0 || throw(ArgumentError("simulated_annealing_schedule!: time_limit_sec must be > 0"))

    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return state

    if cache === nothing
        cache = _build_eft_cost_cache(snap, dag_spec, all_procs)
    end
    params = _sa_compute_energy_params(snap, dag_spec, all_procs, cache)

    # Guarding the closed-form against divide-by-zero / degenerate ranges.
    (params.t_min_sum <= 0 || params.t_max_sum <= 0) && return state

    T0 = Float64(k) * params.t_max / params.t_min_sum
    Tf = max(params.t_min / (Float64(k) * params.t_max_sum), SA_TF_FLOOR)
    T0 <= Tf && return state

    W = length(all_procs)
    L = max(1, n_tasks * max(W - 1, 1))   # Orsila §5.3 rule 1
    Rmax = L                              # Orsila §5.3 rule 4
    C0 = max(cost_of_schedule(state), 1.0)   # Orsila §3.5.4

    overall_best = copy(state)
    overall_best_cost = cost_of_schedule(overall_best)


    current = copy(overall_best)
    candidate = copy(overall_best)
    best_in_run = copy(overall_best)

    # Safety cap on iterations per restart (16× the expected count).
    expected_levels = max(1, ceil(Int, log(Tf / T0) / log(Float64(q))))
    max_iters_per_restart = 16 * L * expected_levels

    # See the note on the same construction in `iterated_greedy_schedule!`:
    # single `time_ns()` origin, unsigned elapsed subtraction, `Inf` disables
    # via `typemax(UInt64)` so the check never trips. Inner check is placed
    # at the top of the SA loop so a hit returns the current best-so-far
    # without spending another neighbour proposal.
    start_ns = time_ns()
    budget_ns = isinf(time_limit_sec) ? typemax(UInt64) :
                round(UInt64, time_limit_sec * 1e9)

    for _ in 1:n_restarts
        (time_ns() - start_ns) >= budget_ns && break
        _copy_state!(current, overall_best)
        current_cost = overall_best_cost
        _copy_state!(best_in_run, current)
        best_in_run_cost = current_cost

        T = T0
        R = 0
        iters_at_level = 0
        total_iters = 0

        while true
            (T <= Tf && R >= Rmax) && break
            total_iters >= max_iters_per_restart && break
            (time_ns() - start_ns) >= budget_ns && break

            _copy_state!(candidate, current)
            _sa_propose_neighbor!(candidate, snap, dag_spec, all_procs, rng, cache)
            new_cost = cost_of_schedule(candidate)
            ΔC = new_cost - current_cost

            if _sa_accept(ΔC, T, C0, rng)
                # Swap references: `current` now points at candidate's buffer
                # (the accepted state), `candidate` holds the old current's
                # buffer (stale data, overwritten by _copy_state! next iter).
                current, candidate = candidate, current
                current_cost = new_cost
                if current_cost < best_in_run_cost
                    _copy_state!(best_in_run, current)
                    best_in_run_cost = current_cost
                end
                R = 0
            else
                R += 1
            end

            iters_at_level += 1
            total_iters += 1
            if iters_at_level >= L
                T *= Float64(q)
                iters_at_level = 0
            end
        end

        if best_in_run_cost < overall_best_cost
            _copy_state!(overall_best, best_in_run)
            overall_best_cost = best_in_run_cost
        end
    end

    _copy_state!(state, overall_best)
    return state
end

function datadeps_schedule_dag_aot!(scheduler::SimulatedAnnealingScheduler,
                                    schedule, dag_spec, all_procs, all_scope)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return

    snap = MT.snapshot(MT.global_metrics_cache())

    cache = _build_eft_cost_cache(snap, dag_spec, all_procs)

    seed_state = ScheduleState()
    greedy_schedule!(seed_state, snap, dag_spec, all_procs; cache=cache)

    if scheduler.inner isa IteratedGreedyScheduler
        ig = scheduler.inner
        seed_state = iterated_greedy_schedule!(seed_state, snap, dag_spec, all_procs;
                                                n_iters=ig.n_iters,
                                                destroy_frac=ig.destroy_frac,
                                                rng=ig.rng,
                                                cache=cache,
                                                time_limit_sec=ig.time_limit_sec)
    end

    final_state = simulated_annealing_schedule!(seed_state, snap, dag_spec, all_procs;
                                                 q=scheduler.q, k=scheduler.k,
                                                 n_restarts=scheduler.n_restarts,
                                                 rng=scheduler.rng,
                                                 cache=cache,
                                                 time_limit_sec=scheduler.time_limit_sec)

    @inbounds for idx in 1:n_tasks
        task = dag_spec.id_to_task[idx]
        proc = final_state.task_proc[idx]
        schedule[task] = proc
        _propagate_aot_time_util_from_cache!(dag_spec, cache, idx, proc)
    end
    return
end

### MILP ###

# Constant fallback matching the heuristics' per-edge transfer model.
# `dag_add_task!` defers within-DAG DTask args so per-edge chunk sizes are
# not recoverable from the `DAGSpec`; kept as a hook for future MILP
# variants that plug in an affinity-based size estimate.
_milp_edge_size_bytes(::DAGSpec, ::Int, ::Int) = GREEDY_DEFAULT_OUTPUT_SIZE

function _milp_transfer_time_ns(snap::MT.MetricsSnapshot,
                                 source_space::MemorySpace, dest_space::MemorySpace,
                                 size_bytes::UInt64)
    source_space == dest_space && return 0.0
    rate = metrics_lookup_move_rate(snap, source_space, dest_space)
    rate === nothing && (rate = GREEDY_DEFAULT_TRANSFER_RATE)
    return Float64(size_bytes) / Float64(rate) * 1e9
end

"""
    JuMPScheduler(optimizer; Z=10.0, time_limit_sec=60.0) <: DataDepsScheduler

Exact MILP scheduler that solves the basic formulation in §Mathematical
programming specification of the paper (also DagScheduler.jl README): bi-linear
penalty linearisation, sequential big-M execution constraint, makespan
objective. Provides provably optimal schedules for small instances and
ground-truth reference for measuring the optimality gap of `GreedyScheduler`,
`IteratedGreedyScheduler` and `SimulatedAnnealingScheduler`.

This scheduler is implemented as a package extension that loads only when
`JuMP` is available. A separate solver package (e.g. `HiGHS`, `Gurobi`) must
also be loaded and its `Optimizer` passed as the first argument.

Fields:
- `optimizer`         — solver constructor passed to `JuMP.Model`.
- `Z::Float64`        — weight on `t_last_end` in the objective (default `10.0`,
                        matches DagScheduler.jl).
- `time_limit_sec`    — solver wall-clock budget in seconds (default `60.0`).

Usage:
```julia
using Dagger, JuMP, HiGHS
Dagger.with_options(scheduler=Dagger.JuMPScheduler(HiGHS.Optimizer)) do
    ...
end
```

Loading order is enforced at construction time; without `JuMP` loaded the
constructor raises an informative `ArgumentError`.
"""
struct JuMPScheduler <: DataDepsScheduler
    optimizer::Any
    Z::Float64
    time_limit_sec::Float64

    function JuMPScheduler(optimizer; Z::Real=10.0, time_limit_sec::Real=60.0)
        if Base.get_extension(@__MODULE__, :JuMPExt) === nothing
            throw(ArgumentError("JuMPScheduler requires JuMP to be loaded. Run `using JuMP` (and a solver package such as HiGHS) before constructing this scheduler."))
        end
        time_limit_sec > 0 || throw(ArgumentError("JuMPScheduler: time_limit_sec must be > 0, got $time_limit_sec"))
        return new(optimizer, Float64(Z), Float64(time_limit_sec))
    end
end

# See the note on `similar(::IteratedGreedyScheduler)`. `JuMPScheduler` has no
# mutable state and only immutable config fields; return a fresh instance with
# the same configuration so hierarchical partition shards behave identically
# to the original.
datadeps_uses_aot(::JuMPScheduler) = true
Base.similar(s::JuMPScheduler) =
    JuMPScheduler(s.optimizer; Z=s.Z, time_limit_sec=s.time_limit_sec)

# `datadeps_schedule_dag_aot!(::JuMPScheduler, ...)` lives in ext/JuMPExt.jl;
# the constructor prevents instantiation without the extension.
const OPT_DEFAULT_MILP_THRESHOLD = 12

"""
    OptimizingScheduler{R<:Random.AbstractRNG} <: DataDepsScheduler

Adaptive DAG scheduler that dispatches to `JuMPScheduler` for small
instances and to `SimulatedAnnealingScheduler` seeded from
`IteratedGreedyScheduler` for larger ones. The
MILP path is used when `K ≤ milp_threshold`, the `optimizer` argument is
non-`nothing`, and the JuMP extension is loaded; otherwise the
heuristic pipeline `SA(IG(Greedy))` runs regardless of `K`. Sub-schedulers
are constructed fresh per invocation with the fields below forwarded
verbatim, so the same `OptimizingScheduler` instance can adapt across
`spawn_datadeps` blocks with different `K`.

Fields:
- `optimizer`               — solver constructor (e.g. `HiGHS.Optimizer`)
                              or `nothing` to disable the MILP path.
- `milp_threshold::Int`     — inclusive upper bound on `K` for the MILP
                              path.
- `milp_time_limit_sec`     — forwarded to `JuMPScheduler`.
- `milp_Z`                  — forwarded to `JuMPScheduler`.
- `ig_n_iters`              — forwarded to `IteratedGreedyScheduler`.
- `ig_destroy_frac`         — forwarded to `IteratedGreedyScheduler`.
- `ig_time_limit_sec`       — forwarded to `IteratedGreedyScheduler`
                              (heuristic path). `Inf` disables the stop.
- `sa_q`                    — forwarded to `SimulatedAnnealingScheduler`.
- `sa_k`                    — forwarded to `SimulatedAnnealingScheduler`.
- `sa_n_restarts`           — forwarded to `SimulatedAnnealingScheduler`.
- `sa_time_limit_sec`       — forwarded to `SimulatedAnnealingScheduler`
                              (heuristic path). `Inf` disables the stop.
- `rng::R`                  — RNG shared by IG and SA on the heuristic
                              path; unused on the MILP path.
"""
struct OptimizingScheduler{R<:Random.AbstractRNG} <: DataDepsScheduler
    optimizer::Any
    milp_threshold::Int
    milp_time_limit_sec::Float64
    milp_Z::Float64
    ig_n_iters::Int
    ig_destroy_frac::Float64
    ig_time_limit_sec::Float64
    sa_q::Float64
    sa_k::Float64
    sa_n_restarts::Int
    sa_time_limit_sec::Float64
    rng::R

    function OptimizingScheduler(;
        optimizer=nothing,
        milp_threshold::Integer=OPT_DEFAULT_MILP_THRESHOLD,
        milp_time_limit_sec::Real=60.0,
        milp_Z::Real=10.0,
        ig_n_iters::Integer=IG_DEFAULT_N_ITERS,
        ig_destroy_frac::Real=IG_DEFAULT_DESTROY_FRAC,
        ig_time_limit_sec::Real=IG_DEFAULT_TIME_LIMIT_SEC,
        sa_q::Real=SA_DEFAULT_Q,
        sa_k::Real=SA_DEFAULT_K,
        sa_n_restarts::Integer=SA_DEFAULT_N_RESTARTS,
        sa_time_limit_sec::Real=SA_DEFAULT_TIME_LIMIT_SEC,
        rng::R=Random.default_rng(),
    ) where {R<:Random.AbstractRNG}
        milp_threshold >= 0 || throw(ArgumentError("OptimizingScheduler: milp_threshold must be ≥ 0, got $milp_threshold"))
        milp_time_limit_sec > 0 || throw(ArgumentError("OptimizingScheduler: milp_time_limit_sec must be > 0, got $milp_time_limit_sec"))
        ig_n_iters >= 0 || throw(ArgumentError("OptimizingScheduler: ig_n_iters must be ≥ 0, got $ig_n_iters"))
        (0 < ig_destroy_frac && ig_destroy_frac <= 1) ||
            throw(ArgumentError("OptimizingScheduler: ig_destroy_frac must be in (0, 1], got $ig_destroy_frac"))
        ig_time_limit_sec > 0 || throw(ArgumentError("OptimizingScheduler: ig_time_limit_sec must be > 0, got $ig_time_limit_sec"))
        (0 < sa_q && sa_q < 1) || throw(ArgumentError("OptimizingScheduler: sa_q must be in (0, 1), got $sa_q"))
        sa_k > 0 || throw(ArgumentError("OptimizingScheduler: sa_k must be > 0, got $sa_k"))
        sa_n_restarts >= 1 || throw(ArgumentError("OptimizingScheduler: sa_n_restarts must be ≥ 1, got $sa_n_restarts"))
        sa_time_limit_sec > 0 || throw(ArgumentError("OptimizingScheduler: sa_time_limit_sec must be > 0, got $sa_time_limit_sec"))

        return new{R}(
            optimizer,
            Int(milp_threshold),
            Float64(milp_time_limit_sec),
            Float64(milp_Z),
            Int(ig_n_iters),
            Float64(ig_destroy_frac),
            Float64(ig_time_limit_sec),
            Float64(sa_q),
            Float64(sa_k),
            Int(sa_n_restarts),
            Float64(sa_time_limit_sec),
            rng,
        )
    end
end

# See the note on `similar(::IteratedGreedyScheduler)`. `OptimizingScheduler`
# doesn't own an inner scheduler instance (it constructs the underlying
# JuMP/SA/IG/Greedy pipeline fresh per invocation), so only the RNG needs a
# deep copy; every other field is immutable configuration and is forwarded
# verbatim.
datadeps_uses_aot(::OptimizingScheduler) = true

# The cost-model planners all read per-signature runtimes (see
# `datadeps_plan_informed`).
datadeps_plan_informed(::Union{GreedyScheduler, IteratedGreedyScheduler,
                               SimulatedAnnealingScheduler, OptimizingScheduler},
                       dag_spec) = _eft_plan_informed(dag_spec)

Base.similar(s::OptimizingScheduler) =
    OptimizingScheduler(; optimizer=s.optimizer,
                          milp_threshold=s.milp_threshold,
                          milp_time_limit_sec=s.milp_time_limit_sec,
                          milp_Z=s.milp_Z,
                          ig_n_iters=s.ig_n_iters,
                          ig_destroy_frac=s.ig_destroy_frac,
                          ig_time_limit_sec=s.ig_time_limit_sec,
                          sa_q=s.sa_q,
                          sa_k=s.sa_k,
                          sa_n_restarts=s.sa_n_restarts,
                          sa_time_limit_sec=s.sa_time_limit_sec,
                          rng=copy(s.rng))

"""
    opt_uses_milp(sched::OptimizingScheduler, n_tasks::Integer) -> Bool

Return `true` when `sched` would dispatch a DAG of `n_tasks` tasks through
the MILP path (i.e. `JuMPScheduler`), and `false` when it would use the
heuristic pipeline `SimulatedAnnealingScheduler(IteratedGreedyScheduler(GreedyScheduler()))`.

The MILP path is taken iff all of the following hold:
- `n_tasks ≤ sched.milp_threshold`
- `sched.optimizer !== nothing`
- the JuMP package extension is loaded (`Base.get_extension(Dagger, :JuMPExt)` non-`nothing`)

Exposed so callers and tests can predict routing without invoking the
scheduler.
"""
function opt_uses_milp(sched::OptimizingScheduler, n_tasks::Integer)
    return n_tasks <= sched.milp_threshold &&
           sched.optimizer !== nothing &&
           Base.get_extension(@__MODULE__, :JuMPExt) !== nothing
end

function datadeps_schedule_dag_aot!(sched::OptimizingScheduler, schedule, dag_spec, all_procs, all_scope)
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return

    if opt_uses_milp(sched, n_tasks)
        sub = JuMPScheduler(sched.optimizer;
                            Z=sched.milp_Z,
                            time_limit_sec=sched.milp_time_limit_sec)
    else
        ig = IteratedGreedyScheduler(GreedyScheduler();
                                     n_iters=sched.ig_n_iters,
                                     destroy_frac=sched.ig_destroy_frac,
                                     rng=sched.rng,
                                     time_limit_sec=sched.ig_time_limit_sec)
        sub = SimulatedAnnealingScheduler(ig;
                                          q=sched.sa_q,
                                          k=sched.sa_k,
                                          n_restarts=sched.sa_n_restarts,
                                          rng=sched.rng,
                                          time_limit_sec=sched.sa_time_limit_sec)
    end

    datadeps_schedule_dag_aot!(sub, schedule, dag_spec, all_procs, all_scope)
    return
end

struct LayeredScheduler <: DataDepsScheduler end
datadeps_uses_aot(::LayeredScheduler) = true
function datadeps_schedule_dag_aot!(scheduler::LayeredScheduler, schedule, dag_spec, all_procs, all_scope)
    layer = 1
    layer_data = Vector{Any}()
    layers = Vector{Vector{Int}}()
    push!(layers, Vector{Int}())
    for idx in 1:nv(dag_spec.g)
        spec = dag_spec.id_to_spec[idx]

        # Get the raw arguments for this task
        task_raw_args = Vector{Any}()
        for arg in spec.fargs
            arg, deps = unwrap_inout(value(arg))
            for (dep_mod, readdep, writedep) in deps
                # We only care about write dependencies
                writedep || continue

                raw_arg = arg isa DTask ? fetch(arg; raw=true) : arg

                push!(task_raw_args, raw_arg)
            end
        end

        # Determine if this task stays in this layer
        if any(raw_arg -> raw_arg in layer_data, task_raw_args)
            # Generate new layer
            layer += 1
            empty!(layer_data)
            push!(layers, Vector{Int}())
        end

        # Add our data and this task to the current layer
        append!(layer_data, task_raw_args)
        push!(layers[layer], idx)
    end

    # Perform round-robin scheduling within each layer
    for layer in layers
        sub_scheduler = RoundRobinScheduler()
        for idx in layer
            spec = dag_spec.id_to_spec[idx]
            task = dag_spec.id_to_task[idx]
            task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
            our_proc = datadeps_schedule_task(sub_scheduler, nothing, all_procs, all_scope, task_scope, spec, task)
            schedule[task] = our_proc
        end
    end
end
