# Copy Buffering

function maybe_copy_buffered(f, args...)
    @assert all(arg->arg isa Pair{<:DArray,<:Blocks}, args) "maybe_copy_buffered only supports `DArray`=>`Blocks`"
    if any(arg_part->arg_part[1].partitioning != arg_part[2], args)
        return copy_buffered(f, args...)
    else
        return f(map(first, args)...)
    end
end

# Vendor BLAS/LAPACK wrappers do not uniformly accept strided device views.
# Factorization/solve callbacks return only status (their data stays in A), so
# stage wrapped device tiles once for the whole operation and copy back even
# when a checked factorization reports a numerical failure.
function _drain_factorization_tasks!(queue::WaitAllQueue)
    drained = true
    for task in queue.tasks
        if istaskstarted(task)
            wait(task) # Wait for completion without rethrowing task failures.
        else
            # A deferred/async submitter can still launch this user later.
            # Retain ordinary managed buffers rather than freeing its memory.
            drained = false
        end
    end
    return drained
end

function maybe_copy_factorization_buffered(f, arg::Pair{<:DArray,<:Blocks})
    A, part = arg
    if !(darray_tiletype(A) <: GPUArraysCore.WrappedGPUArray)
        return maybe_copy_buffered(f, arg)
    end
    buffer = allocate_copy_buffer(part, A)
    # Inner wait_all(check_errors=true) can throw on one failed task while a
    # sibling still uses the buffer. Capture every forwarded task independently
    # so both initial copy and factorization users are done before cleanup.
    queue = WaitAllQueue(get_options(:task_queue, DefaultTaskQueue()), DTask[])
    return with_options(; task_queue=queue) do
        initialized = false
        completed = false
        try
            copyto!(buffer, A)
            initialized = true
            result = f(buffer)
            completed = true
            return result
        finally
            if _drain_factorization_tasks!(queue)
                if completed
                    try
                        copyto!(A, buffer)
                    finally
                        _drain_factorization_tasks!(queue) && unsafe_free!(buffer)
                    end
                else
                    # Preserve the original numerical exception through any
                    # copyback/free failures, after all sibling users finish.
                    if initialized
                        try
                            copyto!(A, buffer)
                        catch err
                            @error "Failed to copy back a failed factorization's buffer" exception=(err, catch_backtrace())
                        end
                    end
                    if _drain_factorization_tasks!(queue)
                        try
                            unsafe_free!(buffer)
                        catch err
                            @error "Failed to free a failed factorization's buffer" exception=(err, catch_backtrace())
                        end
                    end
                end
            end
        end
    end
end

function maybe_copy_factorization_buffered(f, a::Pair{<:DArray,<:Blocks}, b::Pair{<:DArray,<:Blocks})
    if !(darray_tiletype(first(a)) <: GPUArraysCore.WrappedGPUArray) &&
       !(darray_tiletype(first(b)) <: GPUArraysCore.WrappedGPUArray)
        return maybe_copy_buffered(f, a, b)
    end
    return maybe_copy_factorization_buffered(a) do A
        maybe_copy_factorization_buffered(b) do B
            f(A, B)
        end
    end
end

function copy_buffered(f, args...)
    real_args = map(arg_part->arg_part[1], args)
    buffered_args = map(arg_part->allocate_copy_buffer(arg_part[2], arg_part[1]), args)
    for (buf_arg, arg) in zip(buffered_args, real_args)
        copyto!(buf_arg, arg)
    end
    result = f(buffered_args...)
    for (buf_arg, arg) in zip(buffered_args, real_args)
        copyto!(arg, buf_arg)
    end

    # Free the buffers
    foreach(unsafe_free!, buffered_args)

    # If the result is one of the buffered args, return the corresponding
    # original arg instead (since we've already copied data back to it,
    # and the buffer has been freed)
    result_idx = findfirst(buf_arg -> buf_arg === result, buffered_args)
    if result_idx !== nothing
        return real_args[result_idx]
    end

    return result
end
"""
    allocate_tiled(::Type{TT}, ::Type{T}, part::Blocks{N}, dims::Dims{N}) -> DArray

Allocate a `part`-partitioned `DArray{T,N}` of `dims` whose tiles have the same
*backend* as tiles of type `TT`. Dispatching on the tile type is what keeps a
re-tiling of a sparse array sparse: allocating dense tiles for it would turn a
repartitioning copy into a densification, which for a large sparse operator is
an out-of-memory multiplier rather than a slowdown.

`array/sparse.jl` adds the [`DSparseArray`](@ref) method.
"""
allocate_tiled(::Type{TT}, ::Type{T}, part::Blocks{N}, dims::Dims{N}) where {TT,T,N} =
    DArray{T}(undef, part, dims)

# The tile type of `A`, for `allocate_tiled`. A `DArray`'s own type parameters do
# not record it, so it comes off a chunk.
#
# A `DTask`'s `chunktype` is only its declared or inferred `return_type`, which
# is not always the type it will actually produce: `distribute` spawns
# `maybe_wrap_tile` per tile, whose return type is the *union* of the wrapped and
# unwrapped tile types, so a sparse array's tiles advertise something that is not
# `<:DSparseArray`. Dispatching on that gives dense tiles and silently densifies
# the array -- numerically correct, so tests pass, while memory use explodes. Ask
# the chunk itself in that case; `raw=true` keeps it a `Chunk`, so this waits for
# the tile's task but moves no data, and every caller is about to copy the whole
# array anyway.
function darray_tiletype(A::DArray)
    isempty(A.chunks) && return Any
    c = first(A.chunks)
    TT = chunktype(c)
    isconcretetype(TT) && return TT
    return chunktype(_resolved_chunk(c))
end
_resolved_chunk(c::Chunk) = c
_resolved_chunk(c) = fetch(c; raw=true)

allocate_copy_buffer(part::Blocks{N}, A::DArray{T,N}) where {T,N} =
    allocate_tiled(darray_tiletype(A), T, part, size(A))

"""
    repartition(A::DArray, part::Blocks) -> DArray

A copy of `A` re-tiled to `part`, preserving the tile backend (sparse tiles stay
sparse). Returns `A` itself if it is already partitioned that way.

Unlike `maybe_copy_buffered`, the result is an ordinary array whose
lifetime is not tied to a call: that function frees its buffers as soon as its
body returns, which is wrong whenever the re-tiled *tiles* outlive the call —
e.g. a block preconditioner, whose per-tile operators are built from them by
tasks it does not await.
"""
function repartition(A::DArray{T,N}, part::Blocks{N}) where {T,N}
    A.partitioning == part && return A
    B = allocate_tiled(darray_tiletype(A), T, part, size(A))
    copyto!(B, A)
    return B
end

to_range(x::UnitRange) = x
to_range(x::Integer) = x:x
to_range(x::Base.OneTo{Int}) = UnitRange(x)
to_range(x::Base.Slice{Base.OneTo{Int}}) = UnitRange(x)
to_range(::StepRange) = throw(ArgumentError("Cannot convert StepRange to UnitRange"))
to_range(x) = throw(ArgumentError("Cannot convert $(typeof(x)) to UnitRange"))

function darray_copyto!(B::DArray{TB,NB}, A::DArray{TA,NA}, Binds=parentindices(B), Ainds=parentindices(A)) where {TB,NB,TA,NA}
    Nmax = max(NA, NB)

    pad1(x, i) = length(x) < i ? 1 : x[i]
    pad1range(x, i) = length(x) < i ? (1:1) : x[i]
    pad1range(x::ArrayDomain, i) = length(x.indexes) < i ? (1:1) : x.indexes[i]
    padNmax(x) = ntuple(i->pad1range(x, i), Nmax)
    padNmax(x::ArrayDomain) = padNmax(x.indexes)

    if any(x->x isa Vector, Binds) || any(x->x isa Vector, Ainds)
        # Split the copy into multiple copies
        dims_with_vector = findall(x->x[1] isa Vector || x[2] isa Vector, collect(zip(Binds, Ainds)))
        Binds_set = Iterators.product(ntuple(i->i in dims_with_vector ? pad1range(Binds, i) : Ref(pad1range(Binds, i)), Nmax)...)
        Ainds_set = Iterators.product(ntuple(i->i in dims_with_vector ? pad1range(Ainds, i) : Ref(pad1range(Ainds, i)), Nmax)...)
        for (Binds_inner, Ainds_inner) in zip(Binds_set, Ainds_set)
            darray_copyto!(B, A, Binds_inner, Ainds_inner)
        end
        return
    end

    if !all(ntuple(i->length(pad1range(Binds, i)) == length(pad1range(Ainds, i)), Nmax))
        throw(DimensionMismatch("Cannot copy from array of size $(size(A)) (indices $Ainds) to array of size $(size(B)) (indices $Binds)"))
    end

    # Global element ranges
    Binds_range = ntuple(i->to_range(pad1range(Binds, i)), Nmax)
    Ainds_range = ntuple(i->to_range(pad1range(Ainds, i)), Nmax)

    # Nothing to copy. Returning here also keeps the chunk ranges below from
    # being derived from an empty element range, whose `start` can sit past the
    # end of the array (and so outside the chunk grid).
    any(isempty, Binds_range) && return B

    # Global element offsets
    Binds_offset = ntuple(i->Binds_range[i].start-1, Nmax)
    Ainds_offset = ntuple(i->Ainds_range[i].start-1, Nmax)

    # Limited chunk ranges
    Bblocksize = ntuple(i->pad1(B.partitioning.blocksize, i), Nmax)
    Ablocksize = ntuple(i->pad1(A.partitioning.blocksize, i), Nmax)
    Bidx_range = ntuple(i->UnitRange(fld1(Binds_range[i].start, Bblocksize[i]), fld1(Binds_range[i].stop, Bblocksize[i])), Nmax)
    Aidx_range = ntuple(i->UnitRange(fld1(Ainds_range[i].start, Ablocksize[i]), fld1(Ainds_range[i].stop, Ablocksize[i])), Nmax)

    # Limited chunk indices
    Bci = CartesianIndices(Bidx_range)
    Aci = CartesianIndices(Aidx_range)

    # Per-chunk ranges
    Bsd = B.subdomains::DomainBlocks{NB}
    Asd = A.subdomains::DomainBlocks{NA}
    Bsd_all = collect(reshape(Bsd, ntuple(i->pad1(size(Bsd), i), Nmax)))
    Asd_all = collect(reshape(Asd, ntuple(i->pad1(size(Asd), i), Nmax)))

    shift_ranges(x::NTuple{N1,UnitRange}, offset::NTuple{N2,Int}) where {N1,N2} =
        ntuple(i->UnitRange(x[i].start-offset[i], x[i].stop-offset[i]), Nmax)

    Dagger.spawn_datadeps() do
        for Bidx in Bci
            Bpart = B.chunks[Bidx]
            Bsd_global_raw = padNmax(Bsd_all[Bidx])
            Bsd_global_shifted = shift_ranges(Bsd_global_raw, Binds_offset)

            ## Find the overlapping subdomains of A
            # Calculate start indices based on overlap with Bsd
            Asd_global_target = shift_ranges(Bsd_global_shifted, map(-, Ainds_offset))
            Aidx_start_vals = ntuple(i->clamp(fld1(Asd_global_target[i].start, Ablocksize[i]), Aidx_range[i].start, Aidx_range[i].stop), Nmax)
            Aidx_start = CartesianIndex(Aidx_start_vals)
            # Calculate end indices based on overlap with Bsd
            Aidx_end_vals = ntuple(i->clamp(fld1(Asd_global_target[i].stop, Ablocksize[i]), Aidx_range[i].start, Aidx_range[i].stop), Nmax)
            Aidx_end = CartesianIndex(Aidx_end_vals)

            # Copy all overlapping subdomains of A
            for Aidx in Aidx_start:Aidx_end
                Apart = A.chunks[Aidx]
                Asd_global_raw = padNmax(Asd_all[Aidx])
                Asd_global_shifted = shift_ranges(Asd_global_raw, Ainds_offset)

                # Compute the global ranges
                range_overlap = intersect(CartesianIndices(Bsd_global_shifted), CartesianIndices(Asd_global_shifted))
                Brange_start = ntuple(i->Bsd_global_raw[i].start, Nmax)
                Arange_start = ntuple(i->Asd_global_raw[i].start, Nmax)
                Brange_global = range_overlap .+ CartesianIndex(Binds_offset)
                Arange_global = range_overlap .+ CartesianIndex(Ainds_offset)

                # Clamp to the selected indices
                Brange_global_clamped = intersect(Brange_global, CartesianIndices(Binds_range))
                Arange_global_clamped = intersect(Arange_global, CartesianIndices(Ainds_range))

                # Compute the local ranges
                Brange_local = Brange_global_clamped .- CartesianIndex(Brange_start) .+ CartesianIndex{Nmax}(1)
                Arange_local = Arange_global_clamped .- CartesianIndex(Arange_start) .+ CartesianIndex{Nmax}(1)

                # Perform local view copy
                Dagger.@spawn copyto_view!(Out(Bpart), Brange_local, In(Apart), Arange_local)
            end
        end
    end

    return B
end
function copyto_view!(Bpart, Brange, Apart, Arange)
    copyto!(view(Bpart, Brange), view(Apart, Arange))
    return
end

Base.copyto!(B::DArray{T,N}, A::DArray{T,N}) where {T,N} =
    darray_copyto!(B, A)
Base.copyto!(B::DArray{T,N}, A::Array{T,N}) where {T,N} =
    darray_copyto!(B, view(A, B.partitioning))
Base.copyto!(B::Array{T,N}, A::DArray{T,N}) where {T,N} =
    darray_copyto!(view(B, A.partitioning), A)

StridedDArray{T,N} = Union{<:DArray{T,N}, SubArray{T,N,<:DArray{T,NP}} where NP}

Base.copyto!(B::StridedDArray, A::StridedDArray) =
    darray_copyto!(parent(B), parent(A), parentindices(B), parentindices(A))
function Base.copyto!(B::Array, A::StridedDArray)
    DB = view(B, AutoBlocks())
    darray_copyto!(DB, parent(A), parentindices(DB), parentindices(A))
    return B
end
function Base.copyto!(B::SubArray, A::StridedDArray)
    DB = view(parent(B), AutoBlocks())
    darray_copyto!(DB, parent(A), parentindices(B), parentindices(A))
    return B
end
