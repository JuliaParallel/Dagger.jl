# Shared test bodies for Datadeps arguments whose aliasing describes no memory.
#
# Datadeps normally shares one slot per memory space between arguments whose
# aliasing compares equal, which is how overlapping views end up backed by one
# copy. An argument whose aliasing describes no memory has nothing to share, and
# its aliasing carries no identity either: every `NoAliasing()` compares equal,
# as does every empty `CombinedAliasing` (a struct whose fields all report
# `NoAliasing`). Keyed on that, a second distinct argument used in the same
# space was silently handed the first one's value.
#
# The slot logic is core Datadeps code, shared by every acceleration, so these
# bodies run from each entry point:
#
#   threads / Distributed -> test/datadeps.jl
#   MPI                   -> test/mpi/noaliasing_args.jl (from test/mpi/cpu.jl)
#
# `src_scope(i)` places the task that creates value `i`, and `dst_scope(i)` the
# task that reads it. Equal scopes exercise the in-place path, where the slot is
# the value itself; different memory spaces exercise the path that copies the
# value into a slot of its own.

@everywhere begin
    # Declared `NoAliasing` although it holds a `Vector`: the user's way of
    # saying it shares no memory with anything else. `type_may_alias` still
    # answers `true` (it inspects field types), so these values do reach
    # Datadeps' slot machinery.
    struct NoAliasVal
        v::Vector{Float64}
    end
    Dagger.aliasing(::NoAliasVal) = Dagger.NoAliasing()

    # Aliasing is computed from the fields, which all report `NoAliasing`, so
    # the result is an empty `CombinedAliasing`.
    struct NoAliasWrap
        x::NoAliasVal
    end

    # Such an argument is read-only and passed by value: its slot in another
    # space is `move`'s copy, and nothing is ever copied into it afterwards.
    # Fail loudly if Datadeps tries.
    noalias_no_copy(T) = error("Datadeps copied into a `$T` argument, whose aliasing describes no memory")
    Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace,
                 to::NoAliasVal, from::NoAliasVal) = noalias_no_copy(NoAliasVal)
    Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace,
                 to::NoAliasWrap, from::NoAliasWrap) = noalias_no_copy(NoAliasWrap)

    # Each value is distinguishable by both content and length.
    noalias_val(i::Int) = NoAliasVal(fill(Float64(i), 10 + i))
    noalias_wrap(i::Int) = NoAliasWrap(noalias_val(i))
    noalias_id(x::NoAliasVal) = (Int(x.v[1]), length(x.v))
    noalias_id(x::NoAliasWrap) = noalias_id(x.x)
end

# Every task of one region must read its own argument's value.
function test_noaliasing_args(; mk, src_scope, dst_scope, nvals::Int=4, hierarchical=nothing)
    vals = [Dagger.@spawn scope=src_scope(i) mk(i) for i in 1:nvals]
    ids = Vector{Dagger.DTask}(undef, nvals)
    Dagger.spawn_datadeps(; hierarchical) do
        for i in 1:nvals
            ids[i] = Dagger.@spawn scope=dst_scope(i) noalias_id(In(vals[i]))
        end
    end
    @test [fetch(ids[i]) for i in 1:nvals] == [(i, 10 + i) for i in 1:nvals]
end

# An isbits `Array` declared `NoAliasing`. Unlike the values above, Datadeps
# could leave such a slot uninitialized, for a later copy task to fill: the
# reader would not wait for that copy, since nothing orders tasks on aliasing
# that describes no memory. And Datadeps can free its copies eagerly (they are
# Libc-backed), so these also check that a copy made outside the aliased-object
# cache is freed at region end -- and not before every task reading it is done.
@everywhere begin
    struct NoAliasTile
        a::Float64
        b::Int
    end
    Dagger.aliasing(::Vector{NoAliasTile}) = Dagger.NoAliasing()
    Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace,
                 to::Vector{NoAliasTile}, from::Vector{NoAliasTile}) =
        noalias_no_copy(Vector{NoAliasTile})
    noalias_tiles(n::Int) = [NoAliasTile(i, i) for i in 1:n]
    noalias_view_tiles(n::Int) = view(noalias_tiles(n), 2:n-1)
    noalias_sum(x::Vector{NoAliasTile}) = sum(t->t.b, x)
    noalias_return_input(x) = x
    noalias_return_view(x) = view(x, :)
    noalias_return_nested(x) = (x,)
    noalias_returned_storage(x::Tuple) = noalias_returned_storage(first(x))
    noalias_returned_storage(x::SubArray) = noalias_returned_storage(parent(x))
    noalias_returned_storage(x) = x

    # Readers hold on to the slot they were given, after checking that it was
    # not freed while they ran.
    const NOALIAS_SEEN = Vector{Any}()
    const NOALIAS_SEEN_LOCK = ReentrantLock()
    noalias_copy_buffer(x::SubArray) = noalias_copy_buffer(parent(x))
    noalias_copy_buffer(x) = x
    function noalias_keep!(x)
        sleep(0.25)
        @lock NOALIAS_SEEN_LOCK push!(NOALIAS_SEEN, x)
        return Dagger.is_libc_allocated(noalias_copy_buffer(x))
    end
    function noalias_view_keep!(x)
        @assert sum(t -> t.b, x) == 27
        return noalias_keep!(x)
    end
    function noalias_seen_freed()
        @lock NOALIAS_SEEN_LOCK begin
            freed = !isempty(NOALIAS_SEEN) && !any(x -> Dagger.is_libc_allocated(noalias_copy_buffer(x)), NOALIAS_SEEN)
            empty!(NOALIAS_SEEN)
            return freed
        end
    end
end

function test_noaliasing_returns(; src_scope, dst_scope, hierarchical=nothing)
    for returner in (noalias_return_input, noalias_return_view, noalias_return_nested)
        input = Dagger.@spawn scope=src_scope noalias_tiles(8)
        result = nothing
        Dagger.spawn_datadeps(; hierarchical) do
            result = Dagger.spawn(returner, Dagger.Options(; scope=dst_scope), In(input))
        end
        # The returned value owns the copy now, including through a view or a
        # returned container. Region cleanup must leave it valid to serialize.
        actual = fetch(result)
        @test noalias_sum(noalias_returned_storage(actual)) == 36
    end
end

#
# `freeable=false` is for transports whose copies are ordinary GC-managed
# arrays, which there is nothing to free eagerly; it then only checks that
# nothing is left allocated.
function test_noaliasing_copy_freed(; src_scope, dst_scope, nreaders::Int=2, freeable::Bool=true, hierarchical=nothing,
                                   mk=noalias_tiles, reader=noalias_keep!)
    v = Dagger.@spawn scope=src_scope mk(8)
    kept = Vector{Dagger.DTask}(undef, nreaders)
    Dagger.spawn_datadeps(; hierarchical) do
        for i in 1:nreaders
            kept[i] = Dagger.@spawn scope=dst_scope reader(In(v))
        end
    end
    # Each reader got a freeable copy, which was still allocated while it ran...
    freeable && @test all(i->fetch(kept[i]), 1:nreaders)
    # ...and freed once the region ended.
    @test fetch(Dagger.@spawn scope=dst_scope noalias_seen_freed())
end

# The slot a reader in another space gets is a complete copy from the start.
function test_noaliasing_by_value(; src_scope, dst_scope, n::Int=1_000_000, nregions::Int=3, hierarchical=nothing)
    for _ in 1:nregions
        v = Dagger.@spawn scope=src_scope noalias_tiles(n)
        total = nothing
        Dagger.spawn_datadeps(; hierarchical) do
            total = Dagger.@spawn scope=dst_scope noalias_sum(In(v))
        end
        @test fetch(total) == sum(1:n)
    end
end

# Such an argument is read-only, so asking to write it is an error rather than
# a write that would silently be lost.
function test_noaliasing_write_rejected(; mk, scope, hierarchical=nothing)
    x = Dagger.@spawn scope=scope mk(1)
    for dep in (Out, InOut)
        @test_throws ArgumentError Dagger.spawn_datadeps(; hierarchical) do
            Dagger.@spawn scope=scope noalias_id(dep(x))
        end
    end
end

# The same holds for an isbits field of an immutable struct, which describes no
# memory and cannot be written at all.
@everywhere begin
    struct NoAliasImmutableBox
        value::Int
        v::Vector{Float64}
    end
    noalias_touch(x) = nothing
end
function test_immutable_field_write_rejected(; scope, hierarchical=nothing)
    B = NoAliasImmutableBox(0, zeros(2))
    @test_throws ArgumentError Dagger.spawn_datadeps(; hierarchical) do
        Dagger.@spawn scope=scope noalias_touch(Deps(B, InOut(:value)))
    end
end

@everywhere begin
    struct NoAliasRetentionNode
        left::Any
        right::Any
    end
    function noalias_retention_dag(n)
        root = nothing
        for _ in 1:n
            root = NoAliasRetentionNode(root, root)
        end
        return root
    end
end
function test_noaliasing_retention_budget()
    payload = noalias_tiles(8)
    @test !Dagger.retains_unkeyed_storage((1, :unrelated, nothing), payload)
    @test Dagger.retains_unkeyed_storage(view(payload, :), payload)
    # Only 22 unique nodes, but an unbounded recursive walk unfolds 2^23-1.
    # This size still finishes promptly if the work bound regresses.
    @test Dagger.retains_unkeyed_storage(noalias_retention_dag(22), payload)
    cycle = Any[nothing]
    cycle[1] = cycle
    @test Dagger.retains_unkeyed_storage(cycle, payload)
    # Every child fits individually, but their combined inspection is bounded.
    siblings = ntuple(_ -> noalias_retention_dag(5), 5)
    @test Dagger.retains_unkeyed_storage(siblings, payload)
    @test Dagger.retains_unkeyed_storage(Vector{Any}(undef, 1000), payload)
    @test Dagger.retains_unkeyed_storage(noalias_retention_dag(22), noalias_retention_dag(22))
end

@everywhere begin
    mutable struct NoAliasOpaqueHolder
        key::UInt
    end
    const NOALIAS_OPAQUE_ROOTS = Dict{UInt,Any}()
end

@everywhere function noalias_pending_return(payload, started, gate)
    notify(started)
    Dagger.Sch.thunk_yield() do
        wait(gate)
    end
    return payload
end

function test_noaliasing_pending_handles()
    # This local graph uses the Distributed backend on every MPI rank too:
    # asynchronous handles are inspected without collective fetches or waits.
    Dagger.with_options(; acceleration=Dagger.DistributedAcceleration()) do
        payload = Dagger.alloc_libc_array(NoAliasTile, 8)
        fill!(payload, NoAliasTile(1.0, 1))
        started = Base.Event()
        gate = Base.Event()
        child = Dagger.@spawn scope=Dagger.scope(worker=1) noalias_pending_return(payload, started, gate)
        holder = NoAliasOpaqueHolder(UInt(0))
        holder.key = objectid(holder)
        NOALIAS_OPAQUE_ROOTS[holder.key] = payload
        try
            wait(started)
            @test !istaskdone(child)
            @test Dagger.retains_unkeyed_storage(child, payload)
            @test Dagger.retains_unkeyed_storage((child,), payload)
            @test Dagger.retains_unkeyed_storage((holder,), payload)
            @test NOALIAS_OPAQUE_ROOTS[holder.key] === payload
            ref = Dagger.MemPool.poolset(payload)
            @test Dagger.retains_unkeyed_storage((ref,), payload)
            future = Dagger.ThunkFuture()
            @test Dagger.retains_unkeyed_storage(future, payload)
            @test Dagger.retains_unkeyed_storage(future.future, payload)
            @static if isdefined(Dagger.MemPool, :DFuture) && isdefined(Dagger.MemPool, :DEvent)
                @test Dagger.retains_unkeyed_storage(future.future.event, payload)
            end
            put!(future, payload)
            @test fetch(future; move_value=false) === payload
        finally
            delete!(NOALIAS_OPAQUE_ROOTS, holder.key)
            notify(gate)
            @test fetch(child) === payload
            Dagger.unsafe_free!(payload)
        end
    end
end
