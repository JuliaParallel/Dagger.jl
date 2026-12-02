# Self-scheduling parallel loop: one scheduler entry per worker instead of one per chunk.

"""
    local_scope() -> AbstractScope

The scope of all processors that belong to this process in the current acceleration: the default scope of
[`dynamic_for_async`](@ref) and [`dynamic_reduce_async`](@ref), whose workers share one counter and so must all run in
this process. Distributed: the worker's processors. MPI: the processors of this rank when the graph has one rank only; in a
graph shared by several ranks it throws, because a per-rank scope would make the ranks disagree: pass
`scope=Dagger.scope(mpi_rank=r)`.
"""
local_scope() = local_scope(current_acceleration())
local_scope(::Acceleration) = Dagger.scope(worker=myid())

# Hands out index chunks of `1:n` from the shared counter `next` until none are left
# Claim only existing indices and stop at the limit. An exhausted worker must
# not advance an Int counter past its representable range.
function _loop_claim!(next::Threads.Atomic{Int}, limit::Int, amount::Int)
    before = next[]
    while before < limit
        after = before + min(amount, limit - before)
        observed = Threads.atomic_cas!(next, before, after)
        observed == before && return before, after
        before = observed
    end
    return before, before
end

function _dynamic_for_worker(next::Threads.Atomic{Int}, f, n::Int, chunk::Int, args...)
    taken = 0
    while true
        lo, hi = _loop_claim!(next, n, chunk)
        lo == hi && break
        for i in (lo + 1):hi
            f(i, args...)
        end
        taken += hi - lo
    end
    return taken
end

"""
    loop_worker_scopes(scope, workers) -> scope or Vector{AbstractScope}

How the workers of a self-scheduling loop are bound. A scope is a request for a set of processors; the loop's workers must not
all be free to land on the same thread. Distributed: one exact scope per thread (see the method for the reason). MPI: see the
method in MPIExt.
"""
loop_worker_scopes(scope, workers::Int) = loop_worker_scopes(current_acceleration(), scope, workers)
loop_worker_scopes(::Acceleration, scope, workers::Int) = scope
# Distributed (and plain shared memory): one worker per thread of the process, named exactly. Left to the scheduler, a loop's workers
# are placed by load and then stolen: an idle thread takes the first worker from the queue of its (still waking) owner, the second worker
# waits behind it, and the driver's thread (thread 1) may not steal it, so in a few percent of the loops one thread ran every index
# (seen as 7.6 s instead of 4.0 s steps in an application at 2 threads). Every thread takes part, the driver's too: leaving it out
# cost a worker (4 threads: +27 % per step, 8: +10 %). The loop is asynchronous, so a driver that waits on it runs its worker. A scope that
# is not a set of thread processors of one worker is passed on unchanged.
function loop_worker_scopes(accel::DistributedAcceleration, scope::AbstractScope, workers::Int)
    procs = collect(compatible_processors(accel, scope))
    length(procs) >= 2 || return scope
    all(p -> p isa ThreadProc, procs) || return scope
    owner = first(procs).owner
    all(p -> p.owner == owner, procs) || return scope
    sort!(procs; by=p -> p.tid)
    return AbstractScope[ExactScope(p) for p in procs]
end

# `scope` is one scope for all workers, or a vector with one scope per worker (cycled): a scope that names ONE processor binds its
# worker to that thread, so a vector of exact scopes pins each worker to its own thread.
_worker_scope(scope::AbstractVector, w::Int) = scope[mod1(w, length(scope))]
_worker_scope(scope, ::Int) = scope

# A plain argument is serialized separately for each remote task. Shared loop
# state therefore needs one producer on the destination worker: every loop
# task then resolves the same chunk instead of receiving a private counter or
# partial-results vector. In the caller's process the ordinary value is shared.
_loop_shared_arg(scope, x) = _loop_shared_arg(current_acceleration(), scope, x)
_loop_shared_arg(::Acceleration, scope, x) = x
_loop_state_owner(accel, scope::ExactScope) = root_worker_id(scope.processor)
function _loop_state_owner(accel, scope)
    procs = compatible_processors(accel, scope)
    isempty(procs) && throw(ArgumentError("loop scope has no compatible processors"))
    return root_worker_id(first(procs))
end
function _loop_shared_arg(accel::DistributedAcceleration, scope, x)
    first_scope = _worker_scope(scope, 1)
    _loop_state_owner(accel, first_scope) == myid() && return x
    return Dagger.@spawn scope=first_scope identity(x)
end

"""
    dynamic_for_async(f, n::Integer, args...; chunk=nothing, workers=Threads.nthreads(), scope=nothing) -> Vector{DTask}

Start `f(i, args...)` for every `i` in `1:n` (empty when `n <= 0`) as `workers` self-scheduling tasks and return them.
`workers` and `chunk` must be positive (`ArgumentError` otherwise).
The result of each task is the number of indices that worker took, so `fetch.(tasks)` shows how
the loop was balanced (the entries add up to `n`).
`args` are ordinary task arguments: a `DTask` or a `Chunk` among them is waited for and
resolved before any worker starts, exactly as for `Dagger.@spawn`, so the loop starts when
its inputs exist and the caller need not wait for them (`f(i)` when there are none).
Each worker takes the next `chunk` indices from a shared atomic counter until none are
left, so the scheduler is entered `workers` times, however many chunks there are; with a
task per chunk, a loop of cheap iterations is dominated by the cost of a task (about
100 us). `chunk` defaults to `cld(n, 4workers)`. Workers that find the counter exhausted
return at once, so asking for more workers than free threads is harmless.

All workers must run in one process (they share the counter). When that process is a
remote Distributed worker, a setup task creates the shared state there before the loop starts.
The default scope is the
current worker's processors, and each worker is bound to one thread of it (see
[`loop_worker_scopes`](@ref)); under MPI pass a scope inside one rank, e.g.
`scope=Dagger.scope(mpi_rank=r)`. `scope` may also be a vector with one scope per worker (cycled): a scope naming one
processor binds its worker to that thread. `f` must be safe to call from several threads at
once; the order of iterations is unspecified.
"""
function dynamic_for_async(f, n::Integer, args...; chunk::Union{Nothing,Integer}=nothing,
                           workers::Integer=Threads.nthreads(), scope=nothing)
    n = Int(n)
    workers >= 1 || throw(ArgumentError("workers must be positive"))
    chunk === nothing || chunk >= 1 || throw(ArgumentError("chunk must be positive"))
    workers = max(1, min(Int(workers), n))
    # A chunk larger than the whole loop is equivalent to n. Bounding it also
    # keeps exhausted workers from wrapping the atomic counter for tiny loops
    # with a very large requested chunk.
    chunk = Int(min(something(chunk, max(1, cld(n, 4 * workers))), max(n, 1)))
    scope = scope === nothing ? local_scope() : scope
    scope isa AbstractVector || (scope = loop_worker_scopes(scope, workers))
    next = _loop_shared_arg(scope, Threads.Atomic{Int}(0))
    return DTask[Dagger.@spawn(scope=_worker_scope(scope, w), _dynamic_for_worker(next, f, n, chunk, args...)) for w in 1:workers]
end

"""
    dynamic_for(f, n::Integer, args...; kwargs...)

Run `f(i, args...)` for every `i` in `1:n` and wait for all of it; rethrows the first failure.
Returns the number of indices each worker took (see [`dynamic_for_async`](@ref)), whose sum is `n`. Called from inside a task, this blocks that task until the
workers are done, yielding its processor occupancy while waiting; from a task, prefer
`dynamic_for_async` and hand the returned tasks to a follow-up task as arguments.
"""
function dynamic_for(f, n::Integer, args...; kwargs...)
    tasks = dynamic_for_async(f, n, args...; kwargs...)
    try
        return Int[fetch(t) for t in tasks]
    catch err
        err isa InterruptException && rethrow()
        # A failure must not leave sibling workers touching the caller's data
        # after this blocking loop returns. Preserve the first fetch failure.
        for task in tasks
            try
                wait(task)
            catch wait_err
                wait_err isa InterruptException && rethrow()
            end
        end
        rethrow(err)
    end
end


# Folds the values of one chunk of indices in index order; the chunk's partial result goes to `parts[c]`
function _dynamic_reduce_worker(next::Threads.Atomic{Int}, parts::Vector{Any}, f, op, n::Int, chunk::Int, nchunks::Int, args...)
    while true
        before, c = _loop_claim!(next, nchunks, 1)
        before == c && break
        lo = (c - 1) * chunk
        hi = lo + min(chunk, n - lo)
        acc = f(lo + 1, args...)
        if lo + 1 < hi
            for i in (lo + 2):hi
                acc = op(acc, f(i, args...))
            end
        end
        parts[c] = acc
    end
    return nothing
end

struct NoLoopInit end

"""
    dynamic_reduce_async(f, op, n::Integer, args...; init, chunk=nothing, workers=Threads.nthreads(), scope=nothing) -> DTask

Reduce `f(i, args...)` over `i in 1:n` with `op`, on `workers` self-scheduling tasks like
[`dynamic_for_async`](@ref); returns a `DTask` whose value is the result. **The combination order is fixed**: the
indices are cut into chunks of `chunk` (default `cld(n, 64)`, independent of `workers`), each chunk is folded in index
order, and the chunk results are folded in chunk order starting from `init`. So the result does not depend on which
worker took which chunk, on the number of workers, or on timing: a floating-point sum is bitwise the same on every
run (and on every rank that computes it). It does depend on `chunk`, as any reduction tree does: keep it fixed
when states are compared byte for byte. `op` need not be commutative; `n == 0` returns `init` (an `ArgumentError`
without one). The returned result completes only after every worker finishes,
even if a worker fails; the first failure is then rethrown. `f` must be thread-safe.
"""
function dynamic_reduce_async(f, op, n::Integer, args...; init=NoLoopInit(), chunk::Union{Nothing,Integer}=nothing,
                              workers::Integer=Threads.nthreads(), scope=nothing)
    n = max(Int(n), 0)
    workers >= 1 || throw(ArgumentError("workers must be positive"))
    chunk === nothing || chunk >= 1 || throw(ArgumentError("chunk must be positive"))
    if n == 0
        init isa NoLoopInit && throw(ArgumentError("dynamic_reduce of an empty range needs `init`"))
        return Dagger.@spawn identity(init)
    end
    chunk = Int(min(something(chunk, max(1, cld(n, 64))), n))
    nchunks = cld(n, chunk)
    workers = max(1, min(Int(workers), nchunks))
    scope = scope === nothing ? local_scope() : scope
    scope isa AbstractVector || (scope = loop_worker_scopes(scope, workers))
    next = _loop_shared_arg(scope, Threads.Atomic{Int}(0))
    parts = _loop_shared_arg(scope, Vector{Any}(undef, nchunks))
    tasks = DTask[Dagger.@spawn(scope=_worker_scope(scope, w), _dynamic_reduce_worker(next, parts, f, op, n, chunk, nchunks, args...)) for w in 1:workers]
    # Carry handles as values: ordinary failed dependencies would fail this
    # task before the remaining workers finish touching the caller's data.
    state = Returns((op, parts, init, tasks))
    return Dagger.@spawn(scope=_worker_scope(scope, 1), _dynamic_reduce_joined(state))
end

_loop_value(x) = x
_loop_value(x::Union{DTask,Chunk}) = fetch(x)
function _dynamic_reduce_joined(state)
    op, parts, init, workers = state()
    first_error = nothing
    for worker in workers
        try
            fetch(worker; raw=true)
        catch err
            err isa InterruptException && rethrow()
            first_error === nothing && (first_error = err)
        end
    end
    first_error === nothing || throw(first_error)
    return _dynamic_reduce_finish(_loop_value(op), _loop_value(parts), _loop_value(init))
end

# Worker completion has already been joined by `_dynamic_reduce_joined`.
function _dynamic_reduce_finish(op, parts::Vector{Any}, init, _workers...)
    acc = init isa NoLoopInit ? parts[1] : op(init, parts[1])
    for c in 2:length(parts)
        acc = op(acc, parts[c])
    end
    return acc
end

"""
    dynamic_reduce(f, op, n::Integer, args...; kwargs...)

[`dynamic_reduce_async`](@ref) and wait for the result.
"""
dynamic_reduce(f, op, n::Integer, args...; kwargs...) = fetch(dynamic_reduce_async(f, op, n, args...; kwargs...))
