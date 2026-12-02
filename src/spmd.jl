export spmd_rank, spmd_size, spmd, spmd_exchange, spmd_exchange!, spmd_reduce, spmd_reduce!

const SPMD_INIT = TaskLocalValue{Bool}(()->false)
const SPMD_RANK = TaskLocalValue{Int}(()->0)
const SPMD_SIZE = TaskLocalValue{Int}(()->1)
const SPMD_SCOPE = TaskLocalValue{AbstractScope}(()->AnyScope())
const SPMD_ALL_CHANNELS = TaskLocalValue{Matrix{Union{RemoteChannel,Nothing}}}(()->fill!(Matrix{Union{RemoteChannel,Nothing}}(undef, 1, 1), nothing))

function check_spmd_init()
    if !SPMD_INIT[]
        throw(ConcurrencyViolationError("SPMD region has not been configured\nPlease use spmd() to start a region"))
    end
end
"""
    spmd_rank()

Return this task's one-based rank inside an active `spmd` region. Throw
`ConcurrencyViolationError` outside a region, including after it has returned.
"""
function spmd_rank()
    check_spmd_init()
    return SPMD_RANK[]
end
"""
    spmd_size()

Return the number of ranks in this active `spmd` region. Throw
`ConcurrencyViolationError` outside a region.
"""
function spmd_size()
    check_spmd_init()
    return SPMD_SIZE[]
end
function spmd_scope()
    check_spmd_init()
    return SPMD_SCOPE[]
end

"""
    spmd(f, nranks, data...; scope, parallelize=nothing)

Launch `nranks` tasks running `f`, with ranks `1:nranks`, and return their
`Vector{DTask}`. Fetch the returned tasks to await their results or errors.
Each ordinary data argument must have one entry per rank; `Ref(value)` passes
the same value to every rank. Writable arrays should be distinct per rank.

The default selects compatible processors from `scope`. `parallelize=:workers`
selects the first CPU thread on each worker; `:threads` selects CPU threads on
worker 1. Both strategies respect `scope`; enough processors must be available.
CPU arrays and threads are tested; GPU and multi-node behavior are experimental.

Every rank must execute matching exchanges/reductions in the same order. The
current protocol has no tags and does not support overlapping collectives or
independent point-to-point protocols on the same channels. Each rank's outgoing
channels close when its body exits, even on failure; rank-local context is
restored afterwards. All ranks must finish communicating before returning.
"""
function spmd(f, nranks::Integer, data...;
              scope::AbstractScope=get_options(:scope, DefaultScope()),
              parallelize::Union{Symbol,Nothing}=nothing)
    nranks > 0 || throw(ArgumentError("The number of ranks must be positive"))
    # Get all valid processors
    if parallelize === nothing
        all_procs = collect(compatible_processors(scope))
    elseif parallelize == :workers
        all_procs = collect(filter(proc->proc isa ThreadProc && proc.tid == 1, compatible_processors(scope)))
    elseif parallelize == :threads
        all_procs = collect(filter(proc->proc isa ThreadProc && proc.owner == 1, compatible_processors(scope)))
    else
        throw(ArgumentError("Invalid parallelization strategy: $parallelize\nValid options are :workers and :threads, or nothing"))
    end
    if length(all_procs) < nranks
        throw(ArgumentError("Not enough processors to run $nranks ranks"))
    end
    new_scope = UnionScope(map(ExactScope, all_procs[1:nranks]))

    # Allocate DTasks and RemoteChannels
    tasks = Vector{DTask}(undef, nranks)
    all_chans = [i != j ? RemoteChannel() : nothing for i in 1:nranks, j in 1:nranks]

    # Launch tasks
    @sync for (rank, proc) in zip(1:nranks, all_procs)
        data_split = map(data) do d
            if d isa Ref
                return d[]
            else
                @assert length(d) == nranks
                return d[rank]
            end
        end
        tasks[rank] = Dagger.@spawn scope=ExactScope(proc) _spmd_exec(f, rank, nranks, all_chans, new_scope, data_split...)
    end

    return tasks
end
function _spmd_exec(f, rank, nranks, all_chans, scope, data...)
    previous = (SPMD_INIT[], SPMD_RANK[], SPMD_SIZE[], SPMD_ALL_CHANNELS[], SPMD_SCOPE[])
    SPMD_INIT[] = true
    SPMD_RANK[] = rank
    SPMD_SIZE[] = nranks
    SPMD_ALL_CHANNELS[] = all_chans
    SPMD_SCOPE[] = scope

    try
        return f(data...)
    finally
        try
            for chan in all_chans[rank, :]
                chan === nothing && continue
                close(chan)
            end
        finally
            # Processor tasks can be reused, and a nested call must restore its
            # enclosing region even when the body or channel cleanup fails.
            SPMD_INIT[], SPMD_RANK[], SPMD_SIZE[], SPMD_ALL_CHANNELS[], SPMD_SCOPE[] = previous
        end
    end
end

# TODO: Add tags for P2P and collectives.

# Peer-to-Peer

function spmd_send(rank::Integer, value)
    check_spmd_init()
    chan = SPMD_ALL_CHANNELS[][spmd_rank(), rank]
    put!(chan, value)
    return
end
function spmd_recv(rank::Integer)
    check_spmd_init()
    chan = SPMD_ALL_CHANNELS[][rank, spmd_rank()]
    return take!(chan)
end

# Collectives

"""
    spmd_exchange(value)

Exchange one value per rank and return a vector of `Chunk` references indexed
by rank. Fetch each reference to obtain its value. All ranks must supply the
same value type and call collectives in matching order before any rank exits.
"""
function spmd_exchange(value::T) where T
    V = Vector{Chunk{T}}(undef, spmd_size())
    spmd_exchange!(value, V)
    return V
end
# A DArray is a host descriptor containing tile references, not a single
# allocation with one data memory space. Exchange that descriptor by reference.
spmd_exchange_space(value) = memory_space(value)
spmd_exchange_space(::DArray) = CPURAMMemorySpace(myid())
"""
    spmd_exchange!(value, V)

Store the exchanged chunk references in `V`, a `Vector{Chunk{typeof(value)}}`
with `spmd_size()` entries, and return it. This overwrites `V`, not `value`.
The same collective ordering and value-type restrictions as `spmd_exchange`
apply.
"""
function spmd_exchange!(value::T, V::Vector{Chunk{T}}) where T
    rank = spmd_rank()
    space = spmd_exchange_space(value)
    # TODO: Pass space directly
    proc = first(processors(space))
    value_chunk = Dagger.tochunk(value, proc, space)
    V[rank] = value_chunk

    # Send our value to them
    for other_rank in 1:spmd_size()
        if other_rank != rank
            put!(SPMD_ALL_CHANNELS[][rank, other_rank], value_chunk)
        end
    end

    # Receive their value
    for other_rank in 1:spmd_size()
        if other_rank != rank
            V[other_rank] = Sch.thunk_yield() do
                take!(SPMD_ALL_CHANNELS[][other_rank, rank])
            end
        end
    end

    return V
end

spmd_barrier() = spmd_exchange(0)

"""
    spmd_reduce(op, value::AbstractArray; num_splits=1, split_dim=ndims(value))

Return a reduced copy of this rank's local array, leaving `value` unchanged.
Every rank contributes an array of the same size and element type and receives
the reduction. `op` must be associative and commutative; floating-point rounding
may still vary. Ranks must call matching collectives in the same order. The
current implementation is tested for local CPU vectors and matrices.
"""
function spmd_reduce(op, value::AbstractArray; kwargs...)
    result = copy(value)
    spmd_reduce!(op, result; kwargs...)
    return result
end
"""
    spmd_reduce!(op, value::AbstractArray; num_splits=1, split_dim=ndims(value))

Reduce all ranks' local arrays into each rank's `value` and return `nothing`.
This mutates the rank's received array; ordinary Dagger ownership and transfer
rules still apply to data outside the rank task. Inputs must have identical
sizes and element types, and `op` must be associative and commutative. All ranks
must use matching collective order and split options. `num_splits` partitions
the selected dimension of the local tile; CPU vectors/matrices are tested and
GPU execution is not verified.
"""
function spmd_reduce!(op, value::AbstractArray; kwargs...)
    Dvalue = view(value, Blocks(size(value)...))
    Dvalues = map(fetch, spmd_exchange(Dvalue))
    if spmd_rank() == 1
        # Only one rank needs to schedule the reduction
        Dagger.with_options(;scope=spmd_scope()) do
            allreduce!(op, Dvalues; kwargs...)
        end
    end
    spmd_barrier()
    return
end
function allreduce!(op::Function, xs::Vector{<:DArray};
                    num_splits::Integer = 1,
                    split_dim::Integer = ndims(xs[1]))
    # spmd_reduce! gives each rank one tile over its local array.
    # Split that tile along the selected dimension
    x1 = first(xs)::DArray
    chunk_size = cld(size(x1, split_dim), num_splits)
    chunk_dist = Blocks(ntuple(i->i == split_dim ? chunk_size : size(x1, i), ndims(x1)))
    chunk_ds = partition(chunk_dist, domain(x1))
    num_par_chunks = length(xs)

    # Allocate temporary buffer
    ys = map(copy, xs)

    # Ring-reduce into temporary buffer
    Dagger.spawn_datadeps() do
        for j in 1:length(chunk_ds)
            for i in 1:num_par_chunks
                for step in 1:(num_par_chunks-1)
                    from_idx = i
                    to_idx = mod1(i+step, num_par_chunks)
                    from_chunk = only(xs[from_idx].chunks)
                    to_chunk = only(ys[to_idx].chunks)
                    sd = chunk_ds[mod1(j+i-1, length(chunk_ds))].indexes
                    # FIXME: Specify aliasing based on `sd`
                    Dagger.@spawn _reduce_view!(op,
                                                InOut(to_chunk), sd,
                                                In(from_chunk), sd)
                end
            end
        end

        # Copy from temporary buffer back to origin
        for i in 1:num_par_chunks
            Dagger.@spawn copyto!(Out(only(xs[i].chunks)), In(only(ys[i].chunks)))
        end
    end

    return xs
end
function _reduce_view!(op, to, to_view, from, from_view)
    to_viewed = view(to, to_view...)
    from_viewed = view(from, from_view...)
    _reduce!(op, to_viewed, from_viewed)
    return
end
function _reduce!(op, to, from)
    to .= op.(to, from)
end
