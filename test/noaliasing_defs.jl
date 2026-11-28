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

    # Datadeps fills a cross-space slot with `move!`.
    Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace,
                 to::NoAliasVal, from::NoAliasVal) = (copyto!(to.v, from.v); nothing)
    Dagger.move!(dep_mod, to_space::Dagger.MemorySpace, from_space::Dagger.MemorySpace,
                 to::NoAliasWrap, from::NoAliasWrap) =
        Dagger.move!(dep_mod, to_space, from_space, to.x, from.x)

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
