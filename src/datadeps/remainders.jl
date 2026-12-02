# Remainder tracking and computation functions

"""
    RemainderAliasing{S<:MemorySpace} <: AbstractAliasing

Represents the memory spans that remain after subtracting some regions from a base aliasing object.
This is used to perform partial data copies that only update the "remainder" regions.
"""
struct RemainderAliasing{S<:MemorySpace} <: AbstractAliasing
    space::S
    spans::Vector{Tuple{LocalMemorySpan,LocalMemorySpan}}
    ainfos::Vector{AliasingWrapper}
    syncdeps::Set{ThunkSyncdep}
end
RemainderAliasing(space::S, spans::Vector{Tuple{LocalMemorySpan,LocalMemorySpan}}, ainfos::Vector{AliasingWrapper}, syncdeps::Set{ThunkSyncdep}) where S =
    RemainderAliasing{S}(space, spans, ainfos, syncdeps)

memory_spans(ra::RemainderAliasing) = ra.spans

Base.hash(ra::RemainderAliasing, h::UInt) = hash(ra.spans, hash(:RemainderAliasing, h))
Base.:(==)(ra1::RemainderAliasing, ra2::RemainderAliasing) = ra1.spans == ra2.spans

# Add will_alias support for RemainderAliasing
function will_alias(x::RemainderAliasing, y::AbstractAliasing)
    return will_alias(memory_spans(x), memory_spans(y))
end

function will_alias(x::AbstractAliasing, y::RemainderAliasing)
    return will_alias(memory_spans(x), memory_spans(y))
end

function will_alias(x::RemainderAliasing, y::RemainderAliasing)
    return will_alias(memory_spans(x), memory_spans(y))
end

struct MultiRemainderAliasing <: AbstractAliasing
    remainders::Vector{<:RemainderAliasing}
end
MultiRemainderAliasing() = MultiRemainderAliasing(RemainderAliasing[])

memory_spans(mra::MultiRemainderAliasing) = vcat(memory_spans.(mra.remainders)...)

# What a remainder copy moves, for its move-rate record (see `move_toplevel!`).
function _move_bytes(dep_mod::Union{RemainderAliasing,MultiRemainderAliasing}, @nospecialize(source))
    total = UInt64(0)
    for (_, dst) in memory_spans(dep_mod)
        total += UInt64(dst.len)
    end
    return total == 0 ? nothing : total
end

Base.hash(mra::MultiRemainderAliasing, h::UInt) = hash(mra.remainders, hash(:MultiRemainderAliasing, h))
Base.:(==)(mra1::MultiRemainderAliasing, mra2::MultiRemainderAliasing) = mra1.remainders == mra2.remainders

# An ordinary full copy uses the argument's direct owner and dependency
# modifier. An indivisible object uses the latest writer of its aliasing root.
struct FullCopy{S<:Union{Nothing,MemorySpace}}
    whole_object_source::S
end
FullCopy() = FullCopy(nothing)
full_copy_source(state, arg_w, ::FullCopy{Nothing}) = (state.arg_owner[arg_w], arg_w.dep_mod)
function full_copy_source(state, arg_w, copy::FullCopy)
    # An explicit modifier may select the whole object from a field of a
    # larger argument. Keep that selection for the in-place move.
    dep_mod = arg_w.dep_mod === identity ? aliasing_root : arg_w.dep_mod
    return copy.whole_object_source, dep_mod
end

"""
    compute_remainder_for_arg!(state::DataDepsState,
                               target_space::MemorySpace,
                               arg_w::ArgumentWrapper)

Computes what remainder regions need to be copied to `target_space` before a task can access `arg_w`.
Returns a `MultiRemainderAliasing` object representing the remainder, or `NoAliasing()` if no remainder needed.

The algorithm starts by collecting the memory spans of `arg_w` in `target_space` - this is the "remainder".
When this remainder is empty, the algorithm will be finished.
Additionally, a dictionary is created to store the source and destination
memory spans (for each source memory space) that will be used to create the
`MultiRemainderAliasing` object - this is the "tracker".

The algorithm walks backwards through the `arg_history` vector for `arg_w`
(which is an ordered list of all overlapping ainfos that were directy written to (potentially in a different memory space than `target_space`)
since the last time this `arg_w` was written to). If this ainfo is in `target_space`,
then it is not under consideration; it is simply subtraced from the remainder with `subtract_remainder!`,
and the algorithm goes to the next ainfo. Otherwise, the algorithm will consider this ainfo for tracking.

For each overlapping ainfo (which lives in a different memory space than `target_space`) to be tracked, there exists a corresponding "mirror" ainfo in
`target_space`, which is the equivalent of the overlapping ainfo, but in
`target_space`. This mirror ainfo is assumed to have an identical number of memory spans as the overlapping ainfo,
and each memory span is assumed to be identical in size, but not necessarily identical in address.

These three sets of memory spans (from the remainder, the overlapping ainfo, and the mirror ainfo) are then passed to `schedule_aliasing!`.
This call will subtract the spans of the mirror ainfo from the remainder (as the two live in the same memory space and thus can be directly compared),
and will update the remainder accordingly.
Additionaly, it will also use this subtraction to update the tracker, by adding the equivalent spans (mapped from mirror ainfo to overlapping ainfo) to the tracker as the source,
and the spans of the remainder as the destination.

If the history is exhausted without the remainder becoming empty, then the
remaining data in `target_space` is assumed to be up-to-date (as the latest write
to `arg_w` is the furthest back we need to consider).

Finally, the tracker is converted into a `MultiRemainderAliasing` object,
and returned.
"""
function compute_remainder_for_arg!(state::DataDepsState,
                                    target_space::MemorySpace,
                                    arg_w::ArgumentWrapper,
                                    write_num::Int; compute_syncdeps::Bool=true)
    owner_space = state.arg_owner[arg_w]

    # Fast path: when the owner is the target and every recorded write lives
    # in the target space, there is nothing to pull from elsewhere — the
    # general machinery below provably reduces to `NoAliasing(), 0` (every
    # history entry takes the subtract-only branch, so the tracker stays
    # empty), and the `aliasing!` calls it would make for the target space
    # either already happened (populate_argument_info!/add_writer!) or are
    # re-performed by the caller's syncdeps pass. This is the common case for
    # single-space (shared-memory) regions and skips the span/interval-tree
    # machinery entirely.
    if owner_space == target_space
        all_local = true
        for entry in state.arg_history[arg_w]
            if entry.space != target_space
                all_local = false
                break
            end
        end
        all_local && return NoAliasing(), 0
    end

    # A copy leaves the history holding only the copy into its destination, so
    # the walk below sees a replica made by an earlier copy as "owned" by that
    # destination and copies the same, unchanged data back (and forth) every
    # time another space reads it. `arg_current` knows better: it lists every
    # space holding a fully-current replica (a task write resets it, a copy
    # extends it). Only entries it has recorded are trusted.
    # Skipping the copy mid-region keeps the task order: the reader still syncs
    # with the last writer of its own replica (`get_read_deps!` on the target
    # space's aliasing), and a later write there still syncs with the reader.
    # What it relies on is that `arg_current` never lists a stale space; see
    # `origin_holds_latest` for the case that needs care.
    current = get(state.arg_current, arg_w, nothing)
    # History pruning (compute_syncdeps=false) needs the walk's prefix cutoff,
    # even when the target already holds current bytes.
    if compute_syncdeps && current !== nothing && target_space in current
        return NoAliasing(), 0
    end
    # A move may change the concrete value type (e.g. Array -> device array),
    # and its physical aliasing can then differ. The original dependency's
    # by-value contract still applies to every converted slot.
    origin_ainfo = get(state.ainfo_cache, arg_w, nothing)
    if origin_ainfo === nothing
        # A wrapper containing handles can be rebuilt even in its own space.
        origin_ainfo = aliasing!(state, state.arg_origin[arg_w.arg], arg_w)
    end
    describes_memory(origin_ainfo)::Bool || return NoAliasing(), 0

    target_ainfo = aliasing!(state, target_space, arg_w)

    # An argument whose aliasing describes no memory is read-only and passed by
    # value: its slot in `target_space` is already `move`'s copy of it (see
    # `move_rewrap`), so nothing is ever copied into it -- nor back to its origin.
    describes_memory(target_ainfo)::Bool || return NoAliasing(), 0

    # Whole-object containers (e.g. `DSparseArray`) reallocate their entire
    # storage on every write, so they can never be *partially* current in a
    # memory space -- the whole object is current in exactly one space: the most
    # recent writer (or the origin owner if never written). There is thus never a
    # meaningful span "remainder" to compute, so we short-circuit to a whole-object
    # `FullCopy` of the aliasing root. The latest history entry includes writes
    # through overlapping wrappers, while `arg_owner` only records direct
    # writes to this argument.
    if aliases_as_whole(target_ainfo)
        history = state.arg_history[arg_w]
        source_space = isempty(history) ? owner_space : history[end].space
        return source_space == target_space ? (NoAliasing(), 0) : (FullCopy(source_space), 0)
    end

    spaces_set = Set{MemorySpace}()
    push!(spaces_set, target_space)
    push!(spaces_set, owner_space)

    @label restart

    # Determine all memory spaces of the history
    for entry in state.arg_history[arg_w]
        push!(spaces_set, entry.space)
    end
    spaces = sort(collect(spaces_set), by=short_name)
    N = length(spaces)

    # Lookup all memory spans for arg_w in these spaces
    target_ainfos = Vector{Vector{LocalMemorySpan}}()
    for space in spaces
        target_space_ainfo = aliasing!(state, space, arg_w)
        spans = memory_spans(target_space_ainfo)
        push!(target_ainfos, LocalMemorySpan.(spans))
    end
    nspans = length(first(target_ainfos))
    @assert all(a->length(a) == nspans, target_ainfos) "Aliasing info for $(typeof(arg_w.arg))[$(arg_w.dep_mod)] has different number of spans in different memory spaces"

    # FIXME: This is a hack to ensure that we don't miss any history generated by aliasing(...)
    for entry in state.arg_history[arg_w]
        if !in(entry.space, spaces)
            @opcounter :compute_remainder_for_arg_restart
            @goto restart
        end
    end
    @check_uniform(spaces)
    @check_uniform(target_ainfos)

    # We may only need to schedule a full copy from the origin space to the
    # target space if this is the first time we've written to `arg_w`
    if isempty(state.arg_history[arg_w])
        if owner_space != target_space
            return FullCopy(), 0
        else
            return NoAliasing(), 0
        end
    end

    # Create our remainder as an interval tree over all target ainfos
    # N.B. The verification sweeps below (and the `VERIFY_SPAN_CURRENT_OBJECT`
    # bookkeeping that exists only to label their assertion messages) are
    # debug-only: `verify_span` is a pure assertion, and `IntervalTree`'s
    # constructor already runs the same check over the tree it builds. See
    # `VERIFY_SPANS` in `utils/memory-span.jl`.
    if VERIFY_SPANS[]
        VERIFY_SPAN_CURRENT_OBJECT[] = arg_w.arg
    end
    remainder = IntervalTree{ManyMemorySpan{N}}(ManyMemorySpan{N}(ntuple(i -> target_ainfos[i][j], N)) for j in 1:nspans)
    if VERIFY_SPANS[]
        for span in remainder
            verify_span(span)
        end
    end

    # Create our tracker
    tracker = Dict{MemorySpace,Tuple{Vector{Tuple{LocalMemorySpan,LocalMemorySpan}},Vector{AliasingWrapper},Set{ThunkSyncdep}}}()

    # Walk backwards through the history of writes to this target
    # other_ainfo is the overlapping ainfo that was written to
    # other_space is the memory space of the overlapping ainfo
    last_idx = length(state.arg_history[arg_w])
    for idx in length(state.arg_history[arg_w]):-1:0
        if isempty(remainder)
            # All done!
            last_idx = idx
            break
        end

        other_entry = nothing
        if idx > 0
            other_entry = state.arg_history[arg_w][idx]
            other_ainfo = other_entry.ainfo
            other_space = other_entry.space
        else
            # If we've reached the end of the history, evaluate ourselves
            other_ainfo = aliasing!(state, owner_space, arg_w)
            other_space = owner_space
        end
        @check_uniform(other_ainfo)
        @check_uniform(other_space)

        # Lookup all memory spans for arg_w in these spaces
        other_remote_arg_w = first(state.ainfo_arg[other_ainfo])
        other_arg_w = ArgumentWrapper(state.remote_arg_to_original[other_remote_arg_w.arg], other_remote_arg_w.dep_mod)
        other_ainfos = Vector{Vector{LocalMemorySpan}}()
        for space in spaces
            other_space_ainfo = aliasing!(state, space, other_arg_w)
            spans = memory_spans(other_space_ainfo)
            push!(other_ainfos, LocalMemorySpan.(spans))
        end
        nspans = length(first(other_ainfos))
        other_many_spans = [ManyMemorySpan{N}(ntuple(i -> other_ainfos[i][j], N)) for j in 1:nspans]
        if VERIFY_SPANS[]
            for span in other_many_spans
                verify_span(span)
            end
        end
        @check_uniform(other_many_spans)

        if other_space == target_space
            # Only subtract, this data is already up-to-date in target_space
            # N.B. We don't add to syncdeps here, because we'll see this ainfo
            # in get_write_deps!
            @opcounter :compute_remainder_for_arg_subtract
            subtract_spans!(remainder, other_many_spans)
            continue
        end

        # Subtract from remainder and schedule copy in tracker
        other_space_idx = something(findfirst(==(other_space), spaces))
        target_space_idx = something(findfirst(==(target_space), spaces))
        tracker_other_space = get!(tracker, other_space) do
            (Vector{Tuple{LocalMemorySpan,LocalMemorySpan}}(), Vector{AliasingWrapper}(), Set{ThunkSyncdep}())
        end
        @opcounter :compute_remainder_for_arg_schedule
        has_overlap = schedule_remainder!(tracker_other_space[1], other_space_idx, target_space_idx, remainder, other_many_spans)
        if compute_syncdeps && has_overlap
            @assert haskey(state.ainfos_owner, other_ainfo) "[idx $idx] ainfo $(typeof(other_ainfo)) has no owner"
            if other_entry !== nothing
                # Wait on the producer recorded in history. Re-resolving via
                # live `ainfos_owner`/`get_read_deps!` is not equivalent:
                # ownership of `other_ainfo` may have moved to a later copy, or
                # the producer may only be registered on an overlapping ainfo
                # missing from `ainfos_overlaps[other_ainfo]`.
                append_producer_syncdeps!(tracker_other_space[3], other_entry.task)
            else
                # idx==0 owner fallback: no HistoryEntry, use live writer set.
                get_read_deps!(state, other_space, other_ainfo, write_num, tracker_other_space[3])
            end
            push!(tracker_other_space[2], other_ainfo)
        end
    end
    if VERIFY_SPANS[]
        VERIFY_SPAN_CURRENT_OBJECT[] = nothing
    end

    if isempty(tracker) || all(tracked->isempty(tracked[1]), values(tracker))
        return NoAliasing(), 0
    end

    # Return scheduled copies and the index of the last ainfo we considered
    mra = MultiRemainderAliasing()
    for space in spaces
        if haskey(tracker, space)
            spans, ainfos, syncdeps = tracker[space]
            if !isempty(spans)
                push!(mra.remainders, RemainderAliasing(space, spans, ainfos, syncdeps))
            end
        end
    end
    @assert !isempty(mra.remainders) "Expected at least one remainder (spaces: $spaces, tracker spaces: $(collect(keys(tracker))))"
    return mra, last_idx
end

### Memory Span Set Operations for Remainder Computation

"""
    schedule_remainder!(tracker::Vector, source_space_idx::Int, dest_space_idx::Int, remainder::IntervalTree, other_many_spans::Vector{ManyMemorySpan{N}})

Calculates the difference between `remainder` and `other_many_spans`, subtracts
it from `remainder`, and then adds that difference to `tracker` as a scheduled
copy from `other_many_spans` to the subtraced portion of `remainder`.
"""
function schedule_remainder!(tracker::Vector, source_space_idx::Int, dest_space_idx::Int, remainder::IntervalTree, other_many_spans::Vector{ManyMemorySpan{N}}) where N
    diff = Vector{ManyMemorySpan{N}}()
    subtract_spans!(remainder, other_many_spans, diff)
    for span in diff
        source_span = span.spans[source_space_idx]
        dest_span = span.spans[dest_space_idx]
        @assert span_len(source_span) == span_len(dest_span) "Source and dest spans are not the same size: $(span_len(source_span)) != $(span_len(dest_span))"
        push!(tracker, (source_span, dest_span))
    end
    return !isempty(diff)
end

### Remainder copy functions

"""
    enqueue_remainder_copy_to!(state::DataDepsState, f, target_ainfo::AliasingWrapper, remainder_aliasing, dep_mod, arg, idx,
                               our_space::MemorySpace, our_scope, task::DTask, write_num::Int)

Enqueues a copy operation to update the remainder regions of an object before a task runs.
"""
function enqueue_remainder_copy_to!(state::DataDepsState, dest_space::MemorySpace, arg_w::ArgumentWrapper, remainder_aliasing::MultiRemainderAliasing,
                                    f, idx, dest_scope, task, write_num::Int)
    remainders = remainder_aliasing.remainders
    if length(remainders) == 1
        remainder = only(remainders)
        @check_uniform(remainder.space)
        @assert !isempty(remainder.spans)
        @check_uniform(remainder.spans)
        return enqueue_remainder_copy_to!(state, dest_space, arg_w,
            remainder, f, idx, dest_scope, task, write_num)
    end
    copy_tasks = Vector{DTask}(undef, length(remainders))
    for (i, remainder) in enumerate(remainders)
        @check_uniform(remainder.space)
        @assert !isempty(remainder.spans)
        @check_uniform(remainder.spans)
        copy_tasks[i] = enqueue_remainder_copy_to!(state, dest_space, arg_w,
            remainder, f, idx, dest_scope, task, write_num; record_dest=false)
    end
    # The destination becomes logically current when all disjoint copies finish.
    # Record that one write event only after every piece has been launched, so
    # neither copy ownership nor history can discard a sibling producer.
    target_ainfo = aliasing!(state, dest_space, arg_w)
    add_writer!(state, arg_w, dest_space, target_ainfo,
                CopyBatchOwner(copy_tasks), write_num; copied=true)
    return
end
function enqueue_remainder_copy_to!(state::DataDepsState, dest_space::MemorySpace, arg_w::ArgumentWrapper, remainder_aliasing::RemainderAliasing,
                                    f, idx, dest_scope, task, write_num::Int; record_dest::Bool=true)
    dep_mod = arg_w.dep_mod

    # Find the source space for the remainder data
    # We need to find where the best version of the target data lives that hasn't been
    # overwritten by more recent partial updates
    source_space = remainder_aliasing.space

    @dagdebug task.uid :spawn_datadeps "($(repr(f)))[$(idx-1)][$dep_mod] Enqueueing remainder copy-to for $(typeof(arg_w.arg))[$(arg_w.dep_mod)]: $source_space => $dest_space"

    # Get the source and destination arguments
    arg_dest = state.remote_args[dest_space][arg_w.arg]
    arg_source = get_or_generate_slot!(state, source_space, arg_w.arg)

    # Create a copy task for the remainder
    remainder_syncdeps = Set{Any}()
    target_ainfo = aliasing!(state, dest_space, arg_w)
    for syncdep in remainder_aliasing.syncdeps
        push!(remainder_syncdeps, syncdep)
    end
    empty!(remainder_aliasing.syncdeps) # We can't bring these to move!
    source_ainfos = copy(remainder_aliasing.ainfos)
    empty!(remainder_aliasing.ainfos)
    get_write_deps!(state, dest_space, target_ainfo, write_num, remainder_syncdeps)
    @dagdebug task.uid :spawn_datadeps "($(repr(f)))[$(idx-1)][$dep_mod] Remainder copy-to has $(length(remainder_syncdeps)) syncdeps"

    # Launch the remainder copy task
    # N.B. Same gate as `@maybelog`, written out so the event `id` (a `rand`
    # call, plus the boxing it feeds) is only generated when logging is enabled.
    ctx = Sch.eager_context()
    logging = !(ctx.log_sink isa TimespanLogging.NoOpLog)
    id = logging ? rand(UInt) : UInt(0)
    logging && @logstart ctx LogDatadepsCopy LogDatadepsCopyId(id) nothing
    copy_task = Dagger.@spawn scope=dest_scope exec_scope=dest_scope syncdeps=remainder_syncdeps meta=true tag=datadeps_task_tag() Dagger.move_toplevel!(remainder_aliasing, dest_space, source_space, arg_dest, arg_source)
    logging && @logfinish ctx LogDatadepsCopy LogDatadepsCopyId(id) (;thunk_id=copy_task.uid, from_space=source_space, to_space=dest_space, arg_w, from_arg=arg_source, to_arg=arg_dest)

    # This copy task reads the sources and writes to the target
    for ainfo in source_ainfos
        add_reader!(state, arg_w, source_space, ainfo, copy_task, write_num)
    end
    record_dest && add_writer!(state, arg_w, dest_space, target_ainfo,
                               copy_task, write_num; copied=true)
    return copy_task
end
"""
    enqueue_remainder_copy_from!(state::DataDepsState, target_ainfo::AliasingWrapper, arg, remainder_aliasing,
                                 origin_space::MemorySpace, origin_scope, write_num::Int)

Enqueues a copy operation to update the remainder regions of an object back to the original space.
"""
function enqueue_remainder_copy_from!(state::DataDepsState, dest_space::MemorySpace, arg_w::ArgumentWrapper, remainder_aliasing::MultiRemainderAliasing,
                                      dest_scope, write_num::Int)
    remainders = remainder_aliasing.remainders
    if length(remainders) == 1
        remainder = only(remainders)
        @check_uniform(remainder.space)
        @assert !isempty(remainder.spans)
        @check_uniform(remainder.spans)
        return enqueue_remainder_copy_from!(state, dest_space, arg_w,
            remainder, dest_scope, write_num)
    end
    copy_tasks = Vector{DTask}(undef, length(remainders))
    for (i, remainder) in enumerate(remainders)
        @check_uniform(remainder.space)
        @assert !isempty(remainder.spans)
        @check_uniform(remainder.spans)
        copy_tasks[i] = enqueue_remainder_copy_from!(state, dest_space, arg_w,
            remainder, dest_scope, write_num; record_dest=false)
    end
    target_ainfo = aliasing!(state, dest_space, arg_w)
    add_writer!(state, arg_w, dest_space, target_ainfo,
                CopyBatchOwner(copy_tasks), write_num; copied=true)
    return
end
function enqueue_remainder_copy_from!(state::DataDepsState, dest_space::MemorySpace, arg_w::ArgumentWrapper, remainder_aliasing::RemainderAliasing,
                                      dest_scope, write_num::Int; record_dest::Bool=true)
    dep_mod = arg_w.dep_mod

    # Find the source space for the remainder data
    # We need to find where the best version of the target data lives that hasn't been
    # overwritten by more recent partial updates
    source_space = remainder_aliasing.space

    @dagdebug nothing :spawn_datadeps "($(typeof(arg_w.arg)))[$dep_mod] Enqueueing remainder copy-from for: $source_space => $dest_space"

    # Get the source and destination arguments
    arg_dest = state.remote_args[dest_space][arg_w.arg]
    arg_source = get_or_generate_slot!(state, source_space, arg_w.arg)

    # Create a copy task for the remainder
    remainder_syncdeps = Set{Any}()
    target_ainfo = aliasing!(state, dest_space, arg_w)
    for syncdep in remainder_aliasing.syncdeps
        push!(remainder_syncdeps, syncdep)
    end
    empty!(remainder_aliasing.syncdeps) # We can't bring these to move!
    source_ainfos = copy(remainder_aliasing.ainfos)
    empty!(remainder_aliasing.ainfos)
    get_write_deps!(state, dest_space, target_ainfo, write_num, remainder_syncdeps)
    @dagdebug nothing :spawn_datadeps "($(typeof(arg_w.arg)))[$dep_mod] Remainder copy-from has $(length(remainder_syncdeps)) syncdeps"

    # Launch the remainder copy task
    # N.B. Same gate as `@maybelog`, written out so the event `id` (a `rand`
    # call, plus the boxing it feeds) is only generated when logging is enabled.
    ctx = Sch.eager_context()
    logging = !(ctx.log_sink isa TimespanLogging.NoOpLog)
    id = logging ? rand(UInt) : UInt(0)
    logging && @logstart ctx LogDatadepsCopy LogDatadepsCopyId(id) nothing
    copy_task = Dagger.@spawn scope=dest_scope exec_scope=dest_scope syncdeps=remainder_syncdeps meta=true tag=datadeps_task_tag() Dagger.move_toplevel!(remainder_aliasing, dest_space, source_space, arg_dest, arg_source)
    logging && @logfinish ctx LogDatadepsCopy LogDatadepsCopyId(id) (;thunk_id=copy_task.uid, from_space=source_space, to_space=dest_space, arg_w, from_arg=arg_source, to_arg=arg_dest)

    # This copy task reads the sources and writes to the target
    for ainfo in source_ainfos
        add_reader!(state, arg_w, source_space, ainfo, copy_task, write_num)
    end
    record_dest && add_writer!(state, arg_w, dest_space, target_ainfo,
                               copy_task, write_num; copied=true)
    return copy_task
end

# FIXME: Document me
function enqueue_copy_to!(state::DataDepsState, dest_space::MemorySpace, arg_w::ArgumentWrapper, copy::FullCopy,
                          f, idx, dest_scope, task, write_num::Int)
    source_space, dep_mod = full_copy_source(state, arg_w, copy)
    target_ainfo = aliasing!(state, dest_space, arg_w)

    @dagdebug task.uid :spawn_datadeps "($(repr(f)))[$(idx-1)][$dep_mod] Enqueueing full copy-to for $(typeof(arg_w.arg))[$(arg_w.dep_mod)]: $source_space => $dest_space"

    # Get the source and destination arguments
    arg_dest = state.remote_args[dest_space][arg_w.arg]
    arg_source = get_or_generate_slot!(state, source_space, arg_w.arg)

    # Create a copy task for the remainder
    copy_syncdeps = Set{Any}()
    source_ainfo = aliasing!(state, source_space, arg_w)
    target_ainfo = aliasing!(state, dest_space, arg_w)
    get_read_deps!(state, source_space, source_ainfo, write_num, copy_syncdeps)
    get_write_deps!(state, dest_space, target_ainfo, write_num, copy_syncdeps)

    @dagdebug task.uid :spawn_datadeps "($(repr(f)))[$(idx-1)][$dep_mod] Full copy-to has $(length(copy_syncdeps)) syncdeps"

    # Launch the remainder copy task
    # N.B. Same gate as `@maybelog`, written out so the event `id` (a `rand`
    # call, plus the boxing it feeds) is only generated when logging is enabled.
    ctx = Sch.eager_context()
    logging = !(ctx.log_sink isa TimespanLogging.NoOpLog)
    id = logging ? rand(UInt) : UInt(0)
    logging && @logstart ctx LogDatadepsCopy LogDatadepsCopyId(id) nothing
    copy_task = Dagger.@spawn scope=dest_scope exec_scope=dest_scope syncdeps=copy_syncdeps meta=true tag=datadeps_task_tag() Dagger.move_toplevel!(dep_mod, dest_space, source_space, arg_dest, arg_source)
    logging && @logfinish ctx LogDatadepsCopy LogDatadepsCopyId(id) (;thunk_id=copy_task.uid, from_space=source_space, to_space=dest_space, arg_w, from_arg=arg_source, to_arg=arg_dest)

    # This copy task reads the source and writes to the target
    add_reader!(state, arg_w, source_space, source_ainfo, copy_task, write_num)
    add_writer!(state, arg_w, dest_space, target_ainfo, copy_task, write_num; copied=true)
end
function enqueue_copy_from!(state::DataDepsState, dest_space::MemorySpace, arg_w::ArgumentWrapper, copy::FullCopy,
                            dest_scope, write_num::Int)
    source_space, dep_mod = full_copy_source(state, arg_w, copy)
    target_ainfo = aliasing!(state, dest_space, arg_w)

    @dagdebug nothing :spawn_datadeps "($(typeof(arg_w.arg)))[$dep_mod] Enqueueing full copy-from: $source_space => $dest_space"

    # Get the source and destination arguments
    arg_dest = state.remote_args[dest_space][arg_w.arg]
    arg_source = get_or_generate_slot!(state, source_space, arg_w.arg)

    # Create a copy task for the remainder
    copy_syncdeps = Set{Any}()
    source_ainfo = aliasing!(state, source_space, arg_w)
    target_ainfo = aliasing!(state, dest_space, arg_w)
    get_read_deps!(state, source_space, source_ainfo, write_num, copy_syncdeps)
    get_write_deps!(state, dest_space, target_ainfo, write_num, copy_syncdeps)

    @dagdebug nothing :spawn_datadeps "($(typeof(arg_w.arg)))[$dep_mod] Full copy-from has $(length(copy_syncdeps)) syncdeps"

    # Launch the remainder copy task
    # N.B. Same gate as `@maybelog`, written out so the event `id` (a `rand`
    # call, plus the boxing it feeds) is only generated when logging is enabled.
    ctx = Sch.eager_context()
    logging = !(ctx.log_sink isa TimespanLogging.NoOpLog)
    id = logging ? rand(UInt) : UInt(0)
    logging && @logstart ctx LogDatadepsCopy LogDatadepsCopyId(id) nothing
    copy_task = Dagger.@spawn scope=dest_scope exec_scope=dest_scope syncdeps=copy_syncdeps meta=true tag=datadeps_task_tag() Dagger.move_toplevel!(dep_mod, dest_space, source_space, arg_dest, arg_source)
    logging && @logfinish ctx LogDatadepsCopy LogDatadepsCopyId(id) (;thunk_id=copy_task.uid, from_space=source_space, to_space=dest_space, arg_w, from_arg=arg_source, to_arg=arg_dest)

    # This copy task reads the source and writes to the target
    add_reader!(state, arg_w, source_space, source_ainfo, copy_task, write_num)
    add_writer!(state, arg_w, dest_space, target_ainfo, copy_task, write_num; copied=true)
end

"""
    device_remainder_copy!(to_space, from_space, to, from, spans) -> Bool

Copy remainder `spans` (`(source, dest)` pairs) between two device memory
spaces of this process without staging through the host, returning `true`, or
return `false` to let the caller take the host-staged path. GPU extensions
define methods for their own space and array types.
"""
device_remainder_copy!(to_space::MemorySpace, from_space::MemorySpace, to, from, spans) = false

# Main copy function for RemainderAliasing
function move!(dep_mod::RemainderAliasing{S}, to_space::MemorySpace, from_space::MemorySpace, to::Chunk, from::Chunk) where S
    # Same-device: copy spans directly with one KA launch. Not merely
    # same-worker: one kernel reading `from` and writing `to` needs both on
    # one device (two GPUs of a worker need not be peer-accessible), so other
    # device pairs stage through the host below.
    if from_space == to_space && root_worker_id(to_space) == myid() &&
       is_device_space(to_space)
        from_s = storage_array(unwrap(from))
        to_s = storage_array(unwrap(to))
        with_context!(from_space)
        with_context!(to_space)
        multi_span_copy!(to_s, from_s, dep_mod.spans)
        return
    end
    # Two devices of this process: let the backend copy device-to-device
    # (`device_remainder_copy!`) instead of round-tripping through a host buffer.
    if from_space != to_space && root_worker_id(to_space) == myid() &&
       root_worker_id(from_space) == myid() &&
       is_device_space(to_space) && is_device_space(from_space)
        from_s = storage_array(unwrap(from))
        to_s = storage_array(unwrap(to))
        device_remainder_copy!(to_space, from_space, to_s, from_s, dep_mod.spans) && return
    end
    # N.B. Whole-object containers (e.g. `DSparseArray`) never reach here: their
    # storage reallocates on write, so they can't be span-copied. They are routed
    # to a whole-object `FullCopy` in `compute_remainder_for_arg!` instead.

    # Gather source spans into a host buffer (device arrays pack via KA first).
    # Pin when the source is device memory so DtoH hits page-locked host RAM.
    copies = remotecall_fetch(root_worker_id(from_space), from_space, dep_mod, from) do from_space, dep_mod, from
        from_raw = unwrap(from)
        if remainder_needs_fields(typeof(from_raw))
            return gather_field_remainder(from_raw, Iterators.map(first, dep_mod.spans))
        end
        len = sum(span_tuple->span_len(span_tuple[1]), dep_mod.spans)
        copies = Vector{UInt8}(undef, len)
        pin_buffer!(gpu_memory_kind(from_space), copies)
        with_context!(from_space)
        # `from_raw` is preserved alongside `copies`. For device-backed arrays
        # (`CuArray`, `ROCArray`, `CLArray`, …) the underlying device memory is
        # released by the wrapper's finalizer, so if GC runs while the gather is
        # in flight -- which it can, since the gather path allocates -- the
        # source buffer can be freed out from under us and the next `pointer`
        # throws `ArgumentError: Attempt to use a freed reference`. Preserving a
        # CPU `Array` is a no-op, so this costs nothing on the CPU path.
        GC.@preserve copies from_raw begin
            # Lazily view the source (first) span of each pair — avoid
            # materializing a whole second span vector for large span sets
            multi_span_gather!(copies, from_raw, Iterators.map(first, dep_mod.spans))
        end
        return copies
    end

    # Scatter into the destination spans (pin again after remotecall deserialize)
    to_raw = unwrap(to)
    with_context!(to_space)
    if copies isa FieldRemainder
        scatter_field_remainder!(to_raw, copies, Iterators.map(last, dep_mod.spans))
        Base.Threads.atomic_fence()
        return
    end
    pin_buffer!(gpu_memory_kind(to_space), copies)
    # See the gather above -- the same finalizer lifetime hazard applies to
    # `to_raw` on the scatter side.
    GC.@preserve copies to_raw begin
        # Lazily view the dest (last) span of each pair (see gather above)
        multi_span_scatter!(to_raw, copies, Iterators.map(last, dep_mod.spans))
    end

    # Ensure that the data is visible
    # N.B. Use the public API instead of calling the intrinsic directly, since
    # the `atomic_fence` intrinsic's arity changed (it now also takes a sync
    # scope argument) on newer Julia versions. `Threads.atomic_fence()` is a
    # sequentially-consistent fence (stronger than `:release`) and is available
    # across all supported Julia versions.
    Base.Threads.atomic_fence()

    return
end

function read_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, from::Array, from_ptr::UInt64, len::UInt64)
    elsize = sizeof(eltype(from))
    @assert len / elsize == round(UInt64, len / elsize) "Span length is not an integer multiple of the element size: $(len) / $(elsize) = $(len / elsize) (elsize: $elsize)"
    n = UInt64(len / elsize)
    from_offset_n = UInt64((from_ptr - UInt64(pointer(from))) / elsize) + UInt64(1)
    from_vec = reshape(from, prod(size(from)))::DenseVector{eltype(from)}
    # unsafe_wrap(Array, ...) doesn't like unaligned memory
    unsafe_copyto!(Ptr{eltype(from)}(pointer(copies, copies_offset)), pointer(from_vec, from_offset_n), n)
end
function read_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, from::DenseArray, from_ptr::UInt64, len::UInt64)
    # Device arrays (e.g. CuArray) need their VRAM context for pointer/copyto!
    with_context!(memory_space(from))
    elsize = sizeof(eltype(from))
    @assert len / elsize == round(UInt64, len / elsize) "Span length is not an integer multiple of the element size: $(len) / $(elsize) = $(len / elsize) (elsize: $elsize)"
    n = UInt64(len / elsize)
    from_offset_n = UInt64((from_ptr - UInt64(pointer(from))) / elsize) + UInt64(1)
    from_vec = reshape(from, prod(size(from)))::DenseVector{eltype(from)}
    copies_typed = unsafe_wrap(Vector{eltype(from)}, Ptr{eltype(from)}(pointer(copies, copies_offset)), n)
    copyto!(copies_typed, 1, from_vec, Int(from_offset_n), Int(n))
end
# Whether `[ptr, ptr+n)` lies in the inline storage of the mutable object `x`,
# as an isbits field of it does (see `field_aliasing`).
function span_is_inline(x, ptr::UInt64, n::UInt64)
    ismutable(x) || return false
    base = UInt64(pointer_from_objref(x))
    return base <= ptr && ptr + n <= base + UInt64(sizeof(typeof(x)))
end
# A mutable object's reference fields contain process-local GC pointers. Keep
# those out of the byte payload and serialize scalar field values separately.
struct FieldRemainder
    bytes::Vector{UInt8}
    values::Vector{Pair{UInt64,Any}}
end

function remainder_needs_fields(::Type{T}) where T
    T <: AbstractArray && return false
    isbitstype(T) && return false
    isconcretetype(T) || return true
    fields = fieldtypes(T)
    ismutabletype(T) && any(FT -> !isbitstype(FT), fields) && return true
    # Immutable wrappers have no writable storage of their own, but their
    # spans can reach a mutable child's reference-valued fields.
    return any(remainder_needs_fields, fields)
end

function gather_field_remainder(from, spans)
    len = sum(span_len, spans; init=UInt64(0))
    # Omitted reference slots stay zero, never uninitialized or pointer bytes.
    copies = FieldRemainder(zeros(UInt8, len), Pair{UInt64,Any}[])
    offset = UInt64(1)
    for span in spans
        read_field_remainder!(copies, offset, from, UInt64(span_start(span)), UInt64(span_len(span)))
        offset += span_len(span)
    end
    return copies
end
function scatter_field_remainder!(to, copies::FieldRemainder, spans)
    offset = UInt64(1)
    for span in spans
        write_field_remainder!(copies, offset, to, UInt64(span_start(span)), UInt64(span_len(span)))
        offset += span_len(span)
    end
    return
end
function read_field_remainder!(copies::FieldRemainder, offset::UInt64, from::AbstractArray, ptr::UInt64, n::UInt64)
    read_remainder!(copies.bytes, offset, from, ptr, n)
end
function read_field_remainder!(copies::FieldRemainder, offset::UInt64, from::T, ptr::UInt64, n::UInt64) where T
    if !span_is_inline(from, ptr, n)
        holder = find_object_holding_ptr(from, ptr)
        return read_field_remainder!(copies, offset, holder, ptr, n)
    end
    base = UInt64(pointer_from_objref(from))
    cursor = ptr
    stop = ptr + n
    GC.@preserve from copies begin
        for i in 1:fieldcount(T)
            isbitstype(fieldtype(T, i)) && continue
            field_start = base + UInt64(fieldoffset(T, i))
            field_stop = field_start + UInt64(field_storage_size(T, i))
            (field_start >= stop || field_stop <= ptr) && continue
            @assert ptr <= field_start && field_stop <= stop "Remainder splits a reference-valued field"
            unsafe_copyto!(pointer(copies.bytes, offset + cursor - ptr), Ptr{UInt8}(cursor), field_start - cursor)
            value = getfield(from, i)
            # Memory-bearing fields retain the destination binding; their
            # referent spans carry the contents separately, as for array fields.
            if !(describes_memory(aliasing(value))::Bool)
                push!(copies.values, (offset + field_start - ptr) => value)
            end
            cursor = field_stop
        end
        unsafe_copyto!(pointer(copies.bytes, offset + cursor - ptr), Ptr{UInt8}(cursor), stop - cursor)
    end
    return
end
function write_field_remainder!(copies::FieldRemainder, offset::UInt64, to::AbstractArray, ptr::UInt64, n::UInt64)
    write_remainder!(copies.bytes, offset, to, ptr, n)
end
function write_field_remainder!(copies::FieldRemainder, offset::UInt64, to::T, ptr::UInt64, n::UInt64) where T
    if !span_is_inline(to, ptr, n)
        holder = find_object_holding_ptr(to, ptr)
        return write_field_remainder!(copies, offset, holder, ptr, n)
    end
    base = UInt64(pointer_from_objref(to))
    cursor = ptr
    stop = ptr + n
    GC.@preserve to copies begin
        for i in 1:fieldcount(T)
            isbitstype(fieldtype(T, i)) && continue
            field_start = base + UInt64(fieldoffset(T, i))
            field_stop = field_start + UInt64(field_storage_size(T, i))
            (field_start >= stop || field_stop <= ptr) && continue
            @assert ptr <= field_start && field_stop <= stop "Remainder splits a reference-valued field"
            unsafe_copyto!(Ptr{UInt8}(cursor), pointer(copies.bytes, offset + cursor - ptr), field_start - cursor)
            key = offset + field_start - ptr
            for value in copies.values
                if first(value) == key
                    setfield!(to, i, last(value))
                    break
                end
            end
            cursor = field_stop
        end
        unsafe_copyto!(Ptr{UInt8}(cursor), pointer(copies.bytes, offset + cursor - ptr), stop - cursor)
    end
    return
end

# An ordinary mutable struct's aliasing includes memory reachable through its
# fields. Resolve those spans without requiring a pointer hook per struct type.
function find_object_holding_ptr(x::T, ptr::UInt64) where T
    for i in 1:fieldcount(T)
        isdefined(x, i) || continue
        value = getfield(x, i)
        isbits(value) && continue
        for span in memory_spans(aliasing(value))
            if UInt64(span_start(span)) <= ptr <= UInt64(span_end(span))
                return value
            end
        end
    end
    throw(ArgumentError("No field of $T holds remainder pointer $ptr"))
end

function read_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, from, from_ptr::UInt64, n::UInt64)
    if span_is_inline(from, from_ptr, n)
        GC.@preserve from unsafe_copyto!(pointer(copies, copies_offset), Ptr{UInt8}(from_ptr), n)
        return
    end
    real_from = find_object_holding_ptr(from, from_ptr)
    return read_remainder!(copies, copies_offset, real_from, from_ptr, n)
end

function write_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, to::Array, to_ptr::UInt64, len::UInt64)
    elsize = sizeof(eltype(to))
    @assert len / elsize == round(UInt64, len / elsize) "Span length is not an integer multiple of the element size: $(len) / $(elsize) = $(len / elsize) (elsize: $elsize)"
    n = UInt64(len / elsize)
    to_offset_n = UInt64((to_ptr - UInt64(pointer(to))) / elsize) + UInt64(1)
    to_vec = reshape(to, prod(size(to)))::DenseVector{eltype(to)}
    # unsafe_wrap(Array, ...) doesn't like unaligned memory
    unsafe_copyto!(pointer(to_vec, to_offset_n), Ptr{eltype(to)}(pointer(copies, copies_offset)), n)
end
function write_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, to::DenseArray, to_ptr::UInt64, len::UInt64)
    # Device arrays (e.g. CuArray) need their VRAM context for pointer/copyto!
    with_context!(memory_space(to))
    elsize = sizeof(eltype(to))
    @assert len / elsize == round(UInt64, len / elsize) "Span length is not an integer multiple of the element size: $(len) / $(elsize) = $(len / elsize) (elsize: $elsize)"
    n = UInt64(len / elsize)
    to_offset_n = UInt64((to_ptr - UInt64(pointer(to))) / elsize) + UInt64(1)
    to_vec = reshape(to, prod(size(to)))::DenseVector{eltype(to)}
    copies_typed = unsafe_wrap(Vector{eltype(to)}, Ptr{eltype(to)}(pointer(copies, copies_offset)), n)
    copyto!(to_vec, Int(to_offset_n), copies_typed, 1, Int(n))
end
function write_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, to, to_ptr::UInt64, n::UInt64)
    if span_is_inline(to, to_ptr, n)
        GC.@preserve to unsafe_copyto!(Ptr{UInt8}(to_ptr), pointer(copies, copies_offset), n)
        return
    end
    real_to = find_object_holding_ptr(to, to_ptr)
    return write_remainder!(copies, copies_offset, real_to, to_ptr, n)
end

# Remainder copies for common objects: each wrapper's spans lie in its parent
for wrapper in (UpperTriangular, LowerTriangular, UnitUpperTriangular, UnitLowerTriangular, SubArray,
                Transpose, Adjoint, PermutedDimsArray, Base.ReshapedArray)
    @eval function read_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, from::$wrapper, from_ptr::UInt64, n::UInt64)
        read_remainder!(copies, copies_offset, parent(from), from_ptr, n)
    end
    @eval function write_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, to::$wrapper, to_ptr::UInt64, n::UInt64)
        write_remainder!(copies, copies_offset, parent(to), to_ptr, n)
    end
end

function read_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, from::Base.RefValue, from_ptr::UInt64, n::UInt64)
    if from_ptr == UInt64(Base.pointer_from_objref(from) + fieldoffset(typeof(from), 1))
        unsafe_copyto!(pointer(copies, copies_offset), Ptr{UInt8}(from_ptr), n)
    else
        read_remainder!(copies, copies_offset, from[], from_ptr, n)
    end
end
function write_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, to::Base.RefValue, to_ptr::UInt64, n::UInt64)
    if to_ptr == UInt64(Base.pointer_from_objref(to) + fieldoffset(typeof(to), 1))
        unsafe_copyto!(Ptr{UInt8}(to_ptr), pointer(copies, copies_offset), n)
    else
        write_remainder!(copies, copies_offset, to[], to_ptr, n)
    end
end
