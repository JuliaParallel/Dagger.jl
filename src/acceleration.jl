const ACCELERATION = TaskLocalValue{Acceleration}(() -> DistributedAcceleration())

current_acceleration() = ACCELERATION[]

# Scheduler roots must not consume an SPMD graph id on only one rank.
eager_root_id(::Acceleration) = Threads.atomic_add!(LOCAL_ID_COUNTER, 1)

default_processor(::DistributedAcceleration) = OSProc(myid())
default_processor(accel::DistributedAcceleration, x) = default_processor(accel)
default_processor() = default_processor(current_acceleration())

accelerate!(accel::Symbol) = accelerate!(Val{accel}())
accelerate!(::Val{:distributed}) = accelerate!(DistributedAcceleration())

function _with_default_acceleration(f)
    old_accel = ACCELERATION[]
    ACCELERATION[] = DistributedAcceleration()
    result = try
        f()
    finally
        ACCELERATION[] = old_accel
    end
    return result
end

# `do_task` runs on pooled/reusable tasks, so `ACCELERATION` (a TaskLocalValue)
# can carry over a previous task's value. Rather than wrapping the whole task
# body in a try/finally closure to restore it, each `do_task` sets it once up
# front: the value is always overwritten before anything reads it, and no other
# code runs on those pooled tasks, so a restore is unnecessary. `nothing` (an
# unstamped task) falls back to the Distributed default.
set_task_acceleration!(accel::Acceleration) = (ACCELERATION[] = accel; nothing)
set_task_acceleration!(::Nothing) = (ACCELERATION[] = DistributedAcceleration(); nothing)

initialize_acceleration!(a::DistributedAcceleration) = nothing
finalize_acceleration!(::Acceleration) = nothing

"Whether two accelerations represent the same installed backend (type + fields)."
same_acceleration(::Acceleration, ::Acceleration) = false
same_acceleration(a::T, b::T) where {T<:Acceleration} = a == b

function accelerate!(accel::Acceleration)
    old = ACCELERATION[]
    if !same_acceleration(old, accel)
        finalize_acceleration!(old)
        initialize_acceleration!(accel)
    end
    ACCELERATION[] = accel
end

accel_matches_proc(accel::DistributedAcceleration, proc::OSProc) = true
accel_matches_proc(accel::DistributedAcceleration, proc) = true

"""
    accel_kind(accel::Acceleration) -> Symbol

Maps an `Acceleration` instance back to the `Symbol` that `accelerate!` accepts
for it (e.g. `accelerate!(:mpi)` <-> `accel_kind(::MPIAcceleration) == :mpi`).
"""
accel_kind(::DistributedAcceleration) = :distributed

function compatible_processors(accel::Union{Acceleration,Nothing}, scope::AbstractScope, procs::Vector{<:Processor})
    comp = compatible_processors(scope, procs)
    accel === nothing && return comp
    # Custom scope methods may return a cached set. Reuse it when no filtering
    # is needed (the ordinary Distributed path), without ever mutating it.
    for proc in comp
        if !accel_matches_proc(accel, proc)
            return Set{Processor}(p for p in comp if accel_matches_proc(accel, p))
        end
    end
    return comp isa Set{Processor} ? comp : Set{Processor}(comp)
end
compatible_processors(accel::Union{Acceleration,Nothing}, scope::AbstractScope=get_compute_scope(), ctx::Context=Sch.eager_context()) =
    compatible_processors(accel, scope, procs(ctx))

uniform_execution(::DistributedAcceleration) = false
uniform_execution() = uniform_execution(current_acceleration())

"""
    fetch_failed_uniform!(accel)

Called when `fetch` of a task with a known owner (`DTask.owner`) throws because the
task failed on this process. Under uniform execution a fetch of a task that did
not fail takes part in a broadcast, which takes a task-id-derived tag on every
process; a process that fails before it gets there must take the same ids, or the
ids (and tags) of everything that follows differ across processes. Does nothing
by default.
"""
fetch_failed_uniform!(::Acceleration) = nothing

"""
    with_acceleration(f, accel::Acceleration)

Run `f` with `accel` as the current acceleration of this task. The current acceleration
is task-local, so this affects only the tasks spawned within `f` (and what they spawn);
nothing process-global changes.
"""
function with_acceleration(f, accel::Acceleration)
    old = ACCELERATION[]
    ACCELERATION[] = accel
    try
        return f()
    finally
        ACCELERATION[] = old
    end
end

"""
    with_rank_local(f)

Run `f` so that every task spawned in it belongs to a task graph that only this rank plans
and runs (under MPI: a graph on a communicator of size one). Defined by the MPI extension;
the other accelerations have no such notion.
"""
function with_rank_local end

"""
    localize_scope(accel, scope) -> scope

Called by the scheduler on the scope a task asks for, before the scope is matched against the processors of the
task's graph. A scope that names "this rank" means the same in every graph: inside a rank-local graph (see
[`with_rank_local`](@ref)) the MPI extension rewrites a scope of the own rank's processors in the shared graph
to the corresponding processors of the rank-local graph; a scope of another rank is left alone (and so matches
nothing). Identity for every other acceleration.
"""
localize_scope(::Acceleration, scope) = scope

"""
    with_group(f, comm)

Run `f` so that every task spawned in it belongs to a task graph on the communicator `comm`
(a group of ranks): only its members plan and run these tasks, with their own task ids, and every
member runs the same program inside the block. Collective over `comm` the first time `comm` is
used. Defined by the MPI extension; see `free_group!`.
"""
function with_group end

"""
    free_group!(comm)

Release a group used with [`with_group`](@ref): stops its broadcast relay, frees the communicator the relay
duplicated and forgets the group's processors and caches. Collective over the members of `comm`; call it when
the group's tasks are finished and before freeing `comm` itself (the application's to free: a freed handle may be
reused by a new communicator). A chunk of the group cannot be fetched afterwards. Does nothing for a communicator
that is not registered.
"""
function free_group! end

"""
    per_rank(f, T)

SPMD operation (every rank calls it, from the driver task): every rank runs `f()` as a
rank-local graph (see [`with_rank_local`](@ref)) and the result, which must have type `T`,
is returned as a vector with one shared chunk per rank, chunk `r` owned by rank `r`, which
shared tasks can take as an argument. Defined by the MPI extension.
"""
function per_rank end

"""
    per_group(f, comm, T)

[`per_rank`](@ref) on the communicator `comm` instead of the world: every member of `comm` calls it
(from the driver), runs `f()` as a rank-local graph and gets a vector with one chunk per member, chunk
`r` owned by the member with rank `r` in `comm` and usable as an argument of the tasks of the group
(see [`with_group`](@ref)). Defined by the MPI extension.
"""
function per_group end

# SPMD uniformity checking. Under a uniform-execution acceleration (e.g. MPI),
# planning-time values are hashed and compared across ranks to catch divergence
# early. Core datadeps calls `check_uniform` unconditionally; the real checks
# live in MPIExt, so core owns the toggle plus a no-op fallback that always
# reports uniformity when no such extension is loaded.
const CHECK_UNIFORMITY = Ref{Bool}(false)
check_uniformity!(check::Bool=true) = (CHECK_UNIFORMITY[] = check)
# Generic fallback: when checking is off or execution isn't uniform (e.g. no
# MPIExt loaded), this is a no-op. Otherwise route through `hash` so MPIExt's
# `check_uniform(::Integer, ...)` performs the cross-rank comparison. MPIExt
# adds type-specific methods (more specific than this one) rather than
# overwriting it, which precompilation forbids.
check_uniform(value, original=value) =
    CHECK_UNIFORMITY[] && uniform_execution() ? check_uniform(hash(value), original) : true

"""
    @check_uniform(args...)

Hot-path wrapper for [`check_uniform`](@ref). Every `check_uniform` method (the
core fallback above, and every `check_uniform` MPIExt adds) short-circuits to
`true` when `CHECK_UNIFORMITY[]` is `false`, so testing that flag inline is
exactly equivalent to making the call -- but it avoids a dynamic call that would
box its (usually isbits) arguments on every invocation, and avoids evaluating
the argument expressions at all. `CHECK_UNIFORMITY[]` is set by
`check_uniformity!`, which is the only way any of those checks become active.
"""
macro check_uniform(args...)
    call = Expr(:call, GlobalRef(@__MODULE__, :check_uniform), map(esc, args)...)
    return quote
        $(GlobalRef(@__MODULE__, :CHECK_UNIFORMITY))[] ? $call : true
    end
end

# Scheduler hooks: Sch.jl calls these instead of MPI-specific symbols.
# Uniform-execution accelerations (e.g. MPI) inherit capacity/occupancy
# behavior via `uniform_execution`; move/cleanup hooks default to no-ops /
# async spawn and are overridden per backend where needed.
scheduling_ignore_capacity(accel::Acceleration) = uniform_execution(accel)

scheduling_task_occupancy(accel::Acceleration, est_occupancy::UInt32) =
    uniform_execution(accel) ? UInt32(0) : est_occupancy

# Region-end cleanup (wait_all): reclaim accel state for finished tasks in one
# batch instead of locking on every Sch finish_task!.
cleanup_task_accel!(::Acceleration, task) = nothing
cleanup_tasks_accel!(accel::Acceleration, tasks) =
    foreach(t -> cleanup_task_accel!(accel, t), tasks)

schedule_argument_move(::Acceleration, ::Integer, f::Function) = Threads.@spawn f()
schedule_argument_move(accel::Acceleration, id::Integer, f::Function, ::Options, value) =
    schedule_argument_move(accel, id, f)

# A proven placement may narrow the scheduler's effective scope without
# rewriting the user options observed by custom compatibility predicates.
preplaced_scope(::Acceleration, ::Options) = nothing

"""
    sched_move(accel, to_proc, value) -> Any

Performs a scheduler argument move of `value` to `to_proc`. Only MPI needs the
`Sch.SCHED_MOVE` scoped value observed inside moves (to suppress tag creation);
constructing a ScopedValues scope (and the closure to enter it) per argument is
pure cost for every other acceleration, so the default is a direct `move` call
and MPIExt overrides this to install the scope.

N.B. No `invokelatest` needed: the executing task was itself entered via
`invokelatest`, so its dynamic calls already see every `move` method defined
before the task dispatched.
"""
sched_move(::Acceleration, to_proc, @nospecialize(value)) = move(to_proc, value)

"""
    argument_move_may_inline(accel, to_proc, value) -> Bool
    argument_move_may_inline(to_proc::Processor, value) -> Bool

Whether an argument move may run inline on the current task rather than being
spawned as a separate Task. The acceleration-level entry gates on
`uniform_execution` (MPI keeps its rank-ordered scheduling) and defers to the
2-argument, per-`Processor` form, which processor backends extend. Cheap local
moves — non-`Chunk` values moving to a CPU processor, `Chunk`s resident on
this worker moving to a CPU processor, or `Chunk`s already resident on the
destination GPU — gain nothing from concurrency, and spawning a Task per
argument dominates their cost. Remote `Chunk`s and cross-device copies stay
async so multiple transfers overlap; unknown processors default to async.
"""
argument_move_may_inline(accel::Acceleration, to_proc, @nospecialize(value)) =
    !uniform_execution(accel) && argument_move_may_inline(to_proc, value)
argument_move_may_inline(::Processor, @nospecialize(value)) = false
argument_move_may_inline(to_proc::ThreadProc, @nospecialize(value)) =
    !(value isa Chunk) || root_worker_id(value.handle) == myid()

"""
    bind_moved_argument(accel, original, moved) -> bound

After a scheduler argument move, choose the value stored on the Argument. The
default simply stores `moved` — the actual moved value — so a genuine `nothing`
(e.g. a `Chunk{Nothing}` from an ordinary task) reaches the kernel as `nothing`,
not as a `Chunk` the user never asked for.

Accelerations that use non-resident placeholders override this: under MPI a
`move` returning `nothing` on a non-owning rank means "data not local", so the
`Chunk` is kept to preserve SPMD-uniform type metadata (and `execute!` later
materializes it), and an owner-unwrapped `Chunk` is rewrapped to keep its
`chunktype` uniform across ranks.
"""
bind_moved_argument(::Acceleration, original, moved) = moved

"Logical execution rank of `proc` used for uniform task placement preference."
processor_owner_rank(accel::Acceleration, proc::Processor) = first(fire_order_key(proc))

"Deterministic ordering key for `proc` under uniform execution."
processor_order_key(accel::Acceleration, proc::Processor) =
    (fire_order_key(proc)..., short_name(proc))

"""
    partition_affinity_id(x) -> Int

Logical owner identity used by hierarchical Datadeps partitioning. Defaults to
`root_worker_id` (Distributed worker id). Accelerations with a different notion
of ownership (e.g. MPI ranks) override for their spaces/processors so affinity
partitioning spreads work across ranks the same way Distributed spreads across
workers.
"""
partition_affinity_id(space::MemorySpace) = root_worker_id(space)
partition_affinity_id(proc::Processor) = partition_affinity_id(only(memory_spaces(proc)))

"Preferred execution rank for `task`, or `nothing` if no preference."
task_processor_preference(accel::Acceleration, task, state) = nothing

"""
    sort_processors_canonical!(procs, accel)

Sort `procs` into the canonical order of `accel`: ascending
[`processor_order_key`](@ref), which begins with the processor's owner rank
(`processor_owner_rank`) and so groups each rank's processors contiguously.
The keys are computed once per processor: a comparison sort that rebuilds them
per comparison (each one formats a `short_name` string) costs `O(n log n)`
string constructions.
"""
function sort_processors_canonical!(procs, accel::Acceleration)
    length(procs) <= 1 && return procs
    keys = map(p -> processor_order_key(accel, p), procs)
    return permute!(procs, sortperm(keys))
end

# Index range of the processors owned by `rank` in canonically sorted `procs`
# (empty, `lo > hi`, when it owns none). Binary search: the canonical order is
# sorted by owner rank. The acceleration is passed through unspecialized, and
# the barrier kept out of line, so an isbits backend is boxed once per search
# instead of once per probed (abstractly typed) processor.
@noinline function preferred_processor_range(procs, @nospecialize(accel), rank)
    n = length(procs)
    lo, hi = 1, n + 1
    while lo < hi
        mid = (lo + hi) >>> 1
        if processor_owner_rank(accel, @inbounds procs[mid]) < rank
            lo = mid + 1
        else
            hi = mid
        end
    end
    first_idx = lo
    hi = n + 1
    while lo < hi
        mid = (lo + hi) >>> 1
        if processor_owner_rank(accel, @inbounds procs[mid]) <= rank
            lo = mid + 1
        else
            hi = mid
        end
    end
    return first_idx, lo - 1
end

"""
    place_processors_uniform!(procs, accel, task, state)

Given `procs` already in canonical order (see [`sort_processors_canonical!`](@ref)),
apply the per-task part of uniform placement: with a `task`, move the processors
of the rank the acceleration prefers for it (the owner of its argument data) to
the front, then rotate the candidates of that rank (or all of them when there is
no eligible preferred rank) by the task ID, so independent tasks spread across
processors without consulting rank-local load or ready order. Everything is an
in-place reversal: no scratch and no per-candidate allocation.
"""
function place_processors_uniform!(procs, accel::Acceleration, task, state)
    task === nothing && return procs
    n = length(procs)
    pref = task_processor_preference(accel, task, state)
    if pref !== nothing
        lo, hi = preferred_processor_range(procs, accel, pref)
        if lo <= hi
            if lo > 1
                # `[others][preferred]` -> `[preferred][others]`, both parts keep their order
                reverse!(procs, 1, hi)
                reverse!(procs, 1, hi - lo + 1)
                reverse!(procs, hi - lo + 2, hi)
            end
            n = hi - lo + 1
        end
    end
    if n > 1
        offset = mod(task.id - 1, n)
        # Rotate only the preferred prefix, in place and without scratch.
        reverse!(procs, 1, offset)
        reverse!(procs, offset + 1, n)
        reverse!(procs, 1, n)
    end
    return procs
end

"""
    select_processors_uniform!(procs, accel, task=nothing, state=nothing)

Re-sort `procs` with a deterministic, acceleration-dispatched key when
`uniform_execution(accel)` so every rank gets the same order (and with a
`task` the acceleration may prefer the rank owning task argument data).
Rotate the candidates within that preferred rank (or all candidates when
there is no eligible preferred rank) using the task ID, so independent tasks
spread across processors without consulting rank-local load or ready order.
Calls without a task retain the canonical order used by Datadeps and proc grids.
When not under uniform execution, leaves `procs` unchanged.

Callers that place many tasks over the same candidate set should keep the
canonical order (`sort_processors_canonical!`) and call
[`place_processors_uniform!`](@ref) per task instead.
"""
function select_processors_uniform!(procs, accel::Acceleration,
                                    task=nothing, state=nothing)
    uniform_execution(accel) || return procs
    sort_processors_canonical!(procs, accel)
    return place_processors_uniform!(procs, accel, task, state)
end

# Called when a task waits for another task (see `Sch.thunk_yield`), around the wait. An acceleration that
# limits what its running tasks may hold (the MPI rank gate) gives that back here.
task_blocked(::Acceleration, f) = f()

"""
    mpi_rank_gate!(on=true; cap, reserve)

(MPI) Turn the rank gate on or off: a ready queue with a concurrency limit and priorities for the tasks a rank runs.
Without it every ready task starts at once and Julia runs them first come first served, so a flood of long tasks
delays a small urgent task submitted after it by the whole backlog. With it at most `cap - reserve` ordinary tasks run
at once (`cap` defaults to the number of default threads, `reserve` to 1), `priority > 0` tasks
(`Dagger.@spawn priority=1 f(x)`) may use the reserved slot, and waiting tasks get slots by priority, then arrival.
A task holds a slot only while its function computes: while it waits for another task (`fetch`, `wait`) it gives the
slot back, so waiting inside a task cannot exhaust the slots. Off by default. Defined by the MPI extension.
"""
function mpi_rank_gate! end

"""
    enable_delegation!(; slots=max(Threads.nthreads(:default) - 1, 1), max_bytes=typemax(Int))

(MPI) Let tasks spawned with `lend=true` have their execution lent to idle ranks. Collective: every
rank must call it at the same point, before the first lendable task (it creates a communicator for
the lending traffic). `slots` is the number of lendable tasks a rank runs at once; further lendable
tasks wait in a queue from which an idle rank may take them. The default leaves one thread of the rank
free: the lending service, the broadcast relay and the thread that plans tasks need one, and a rank
whose threads all run kernels that never yield cannot answer a request until one finished. Nothing changes for tasks that do not
set `lend=true`. A second call while delegation is enabled does nothing (call [`disable_delegation!`](@ref) first
to change the settings). Other accelerations do not support it.

A lent task ships its function and all its arguments, as serialized values, every time it is lent, and the thief
runs it on copies: a write to an argument is not seen by the owner. `max_bytes` refuses to lend a task whose arguments
add up to more than that many bytes (such a task runs on its own rank).
"""
enable_delegation!(; kwargs...) = enable_delegation!(current_acceleration(); kwargs...)
enable_delegation!(::Acceleration; kwargs...) = error("task delegation is only supported by the MPI acceleration")

"Undo [`enable_delegation!`](@ref) (collective as well)."
disable_delegation!() = disable_delegation!(current_acceleration())
disable_delegation!(::Acceleration) = nothing

"""
    delegation_stats() -> NamedTuple or nothing

Counters of this process for [`enable_delegation!`](@ref): `lent` (tasks of this rank whose execution
was lent out and whose answer has arrived), `failed` (of those, the ones that came back as a failure),
`returned` (claims a thief handed back unrun), `stolen` (tasks of other ranks run here), `local_`
(lendable tasks run on their own rank).
`nothing` when delegation is not enabled.
"""
delegation_stats() = delegation_stats(current_acceleration())
delegation_stats(::Acceleration) = nothing

# Default processor grid for block assignment of new distributed arrays.
# Returns `nothing` to let the scheduler choose freely; uniform-execution
# accelerations (MPI) override this to produce a deterministic assignment
# that is identical on every rank.
default_procgrid(accel, nblocks::NTuple{N,Int}) where N = nothing

"Acceleration-specific finalization after array chunk tasks are spawned."
post_stage_array_chunks!(accel::Acceleration, tasks, eltype::Type, nd::Int) = tasks

"""
    note_chunk_placement!(accel, task::DTask, scope)

Called for every task that produces a block of an array, with the compute scope the block was
placed with (a single processor for the deterministic placements: every rank computes the same
grid). An acceleration that wants to know at spawn time where a block lives records it here;
the default does nothing.
"""
note_chunk_placement!(::Acceleration, task, scope) = nothing

"""
    elision_stats() -> NamedTuple or nothing

How many of the tasks this process planned were elided, run here, or planned in full and why
(`:elided`, `:own_task`, `:no_owner_known`, `:not_failure_only`, `:syncdeps_or_restore`,
`:return_type_not_concrete`, `:function_not_plain`, `:argument_not_positional`,
`:argument_participates`, `:scope_conflict`, `:not_applicable`), cumulative since the start or the
last [`reset_elision_stats!`](@ref). Decisions are counted at root preparation,
preplacement, or launch for submissions created while elision is enabled.
`:no_owner_known` includes cases without a complete safe preplacement proof;
`:not_applicable` includes unsupported result backends and callbacks requiring
participation. Only the accelerations that elide tasks (MPI) return anything.
"""
elision_stats() = elision_stats(current_acceleration())
elision_stats(::Acceleration) = nothing

"Reset the counters of [`elision_stats`](@ref)."
reset_elision_stats!() = reset_elision_stats!(current_acceleration())
reset_elision_stats!(::Acceleration) = nothing

"""
    traffic_stats() -> NamedTuple or nothing

(MPI) Serialized messages and bytes this process received (`rx_*`: task values, statuses, failures and metadata,
whether they arrive point to point or at the broadcast relay, including argument readiness) and the messages it forwarded as a tree node or sent
as the root of a metadata broadcast (`tx_*`), cumulative since the start or the last
[`reset_traffic_stats!`](@ref). Raw array payloads (tile moves of Datadeps copies) are not counted, and neither are
direct point-to-point sends (only their receives, including readiness, are counted), so `tx_*` is smaller than the traffic this
process caused. Read it before and after a phase to see whether a result reaches ranks that do not need it. Other
accelerations return `nothing`.
"""
traffic_stats() = traffic_stats(current_acceleration())
traffic_stats(::Acceleration) = nothing

"Reset the counters of [`traffic_stats`](@ref)."
reset_traffic_stats!() = reset_traffic_stats!(current_acceleration())
reset_traffic_stats!(::Acceleration) = nothing
"""
    skip_tasks!(n)

Under MPI every rank plans every task, and a task's id (and so its MPI tags) is the next value of a counter
that must be equal on all ranks. A rank that does not take part in a task (it neither runs it nor owns one
of its arguments) can leave the `@spawn` out and call `skip_tasks!(1)` at that position instead (or
`skip_tasks!(k)` for `k` consecutive foreign tasks): it advances the task id counter by `n` without planning
the omitted tasks. Needs foreign-task elision ([`elide_foreign_tasks!`](@ref)), disabled uniformity checks,
and an ordered root call on the world communicator. Counts must be nonnegative and fit the remaining MPI
tag range; rejected calls leave scheduler state and ids unchanged. A zero count does nothing.
Constraints that are not checked: every rank must make the same sequence of `@spawn` / `skip_tasks!`
calls per task position; a skipped task must be one that this rank would have elided (a concrete `return_type`,
no `tag`, and its result is never used on this rank), because the rank has no placeholder for it and a failure of
the task has no observer there. Failure notifications for skipped ids are discarded. Other accelerations
have no uniform ids: a no-op.
"""
skip_tasks!(n::Integer) = skip_tasks!(current_acceleration(), n)
skip_tasks!(::Acceleration, n::Integer) = nothing

default_processor(space::CPURAMMemorySpace) = OSProc(space.owner)
default_memory_space(accel::DistributedAcceleration) = CPURAMMemorySpace(myid())
# Chunk records must be labeled with the space the value actually resides in
# (e.g. GPU memory for device arrays)
default_memory_space(accel::DistributedAcceleration, x) = value_memory_space(x)
default_memory_space(x) = default_memory_space(current_acceleration(), x)
default_memory_space() = default_memory_space(current_acceleration())

# Whether two logical owners share a physical node (for device IPC fast paths).
# Defaults false; Distributed and MPI provide concrete methods.
same_node(::Acceleration, ::Integer, ::Integer) = false

# Cooperative collectives. Each one is SPMD: every process of the communicator calls it, in the same order. Without MPI
# there is one process, so each reduces to its one-process meaning. The MPI extension provides the real methods.

struct _NoInit end

function _check_root_one(root)
    root == 0 || throw(ArgumentError("root $root is not a valid rank for one process"))
    return nothing
end

"""
    barrier(; comm)

Block until every process of the communicator has called `barrier`. Under MPI this is a non-blocking `MPI_Ibarrier`
that is waited for cooperatively (`MPI.Test` and `yield`), so no OS thread is parked inside MPI. That is the
difference to `MPI.Barrier` called from the driver: such a call holds a thread in a C routine that is not a GC
safepoint, so a garbage collection started by another thread waits for it, the rank's relay cannot forward
messages, and a peer that waits for one never reaches the barrier, which can deadlock a job. `comm` selects another
communicator than the one of the current acceleration. A no-op without MPI.

All collectives of this family ([`bcast`](@ref), [`gather`](@ref), [`allgather`](@ref), [`scatter`](@ref),
[`alltoall`](@ref), [`allreduce`](@ref), [`reduce_to`](@ref)) are cooperative in the same way, may be called from the
driver or from inside a task, and take any value that serializes (for an array of bits elements that is a header and
the raw bytes). Contributions may differ in size between processes and may be empty. `root` is a 0-based rank. The
MPI rule for collectives applies: all processes of a communicator start their collectives in the same order, so
two tasks that communicate at the same time must use different communicators (`MPI.Comm_dup`). A contribution that
cannot be serialized makes the processes that receive it throw instead of leaving them waiting.
"""
barrier(; kwargs...) = barrier(current_acceleration(); kwargs...)
barrier(::Acceleration; kwargs...) = nothing

"""
    bcast(x; root=0, comm) -> value

Return the value `x` of process `root` on every process; the argument of the other processes is ignored.
Without MPI it returns `x`. See [`barrier`](@ref) for what applies to all collectives.
"""
bcast(x; kwargs...) = bcast(current_acceleration(), x; kwargs...)
function bcast(::Acceleration, x; root::Integer=0, kwargs...)
    _check_root_one(root)
    return x
end

"""
    allgather(x; comm) -> Vector

Every process contributes `x` and receives the vector of all contributions in rank order (`Vector{Any}`). Without MPI it is
`Any[x]`. See [`barrier`](@ref). Under MPI this uses hand-written dissemination rounds, which measured faster than the
library's `MPI_Iallgather(v)` for contributions of a few KB, and the library call for larger ones; the choice is a
scoped value of the MPI extension (`MPI_ALLGATHER_NATIVE`) that every process must set alike.
"""
allgather(x; kwargs...) = allgather(current_acceleration(), x; kwargs...)
allgather(::Acceleration, x; kwargs...) = Any[x]

"""
    allgather_tasks(tasks) -> Vector
    allgather(tasks, T) -> Vector{T}

Wait for every task of `tasks` (the same list on every process, in the same order) and return their values on *every* process,
`[fetch(t) for t in tasks]`. Under MPI each process contributes the values of the tasks whose result it owns and they are
exchanged with [`allgather`](@ref), instead of moving every result to one process, gathering them in a task and broadcasting that.
A task that failed makes every process throw its exception, after all have taken part. It takes no task or reference ids.
`allgather(tasks, T)` converts the result to `Vector{T}` (the values arrive over the wire untyped).
"""
allgather_tasks(tasks::AbstractVector) = allgather_tasks(current_acceleration(), tasks)
allgather_tasks(::Acceleration, tasks::AbstractVector) = Any[fetch(t) for t in tasks]
allgather(tasks::AbstractVector, ::Type{T}) where {T} = convert(Vector{T}, allgather_tasks(tasks))

"""
    gather(x; root=0, comm) -> Vector or nothing

Like [`allgather`](@ref), but only process `root` receives the vector of contributions; the others get `nothing`.
Without MPI it is `Any[x]`. See [`barrier`](@ref).
"""
gather(x; kwargs...) = gather(current_acceleration(), x; kwargs...)
function gather(::Acceleration, x; root::Integer=0, kwargs...)
    _check_root_one(root)
    return Any[x]
end

"""
    scatter(xs; root=0, comm) -> value

Process `root` passes a vector `xs` with one element per process; every process returns the element for its rank
(`xs[rank + 1]`). `xs` is ignored on the other processes. Without MPI `xs` must have one element and it is returned.
See [`barrier`](@ref).
"""
scatter(xs; kwargs...) = scatter(current_acceleration(), xs; kwargs...)
function scatter(::Acceleration, xs; root::Integer=0, kwargs...)
    _check_root_one(root)
    length(xs) == 1 || throw(ArgumentError("scatter needs one element per process (1), got $(length(xs))"))
    return first(xs)
end

"""
    alltoall(xs; comm) -> Vector

Every process passes a vector `xs` with one element per process; element `i` goes to rank `i - 1`. Every process returns
the vector of the elements addressed to it, in the order of the sending ranks. Without MPI `xs` must have one element
and the result is `Any[xs[1]]`. See [`barrier`](@ref).
"""
alltoall(xs; kwargs...) = alltoall(current_acceleration(), xs; kwargs...)
function alltoall(::Acceleration, xs; kwargs...)
    length(xs) == 1 || throw(ArgumentError("alltoall needs one element per process (1), got $(length(xs))"))
    return Any[first(xs)]
end

"""
    allreduce(op, x; init, comm) -> value

[`allgather`](@ref), then a fold with `op` over the contributions **in rank order** on every process:
`op(op(v0, v1), v2)...` (starting from `init` when given). Every process folds the same values in the same order,
so the result is identical on all of them, and a floating-point sum is bitwise reproducible whatever the arrival
order. `op` is an ordinary Julia function and need not be associative or commutative. It is meant for small values
(a partial sum, a count, a bounding box): every process receives all contributions, and no MPI reduction operation is
involved. For large arrays combine them inside tasks first. Without MPI it is `x` (folded into `init` if given).
"""
function allreduce(op, x; init=_NoInit(), kwargs...)
    vals = allgather(x; kwargs...)
    return init isa _NoInit ? foldl(op, vals) : foldl(op, vals; init)
end

"""
    reduce_to(op, x; root=0, init, comm) -> value or nothing

Like [`allreduce`](@ref), but the contributions go to process `root` only (as in [`gather`](@ref)), which folds them in
rank order and returns the result; the others return `nothing`. It is called `reduce_to` so as not to take over
`Base.reduce`.
"""
function reduce_to(op, x; init=_NoInit(), kwargs...)
    vals = gather(x; kwargs...)
    vals === nothing && return nothing
    return init isa _NoInit ? foldl(op, vals) : foldl(op, vals; init)
end

"""
    localize_datadeps_arg(accel, arg) -> arg

Express an already owned Datadeps input in the active graph's coordinates.
An acceleration may return a metadata view retaining the original storage;
this hook must not transfer the payload or start a collective on another graph.
The default is identity. MPI uses it for locally owned Chunk/ChunkView inputs
from another communicator inside a rank-local graph, rejecting remote inputs.
"""
localize_datadeps_arg(::Acceleration, arg) = arg
