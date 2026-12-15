# Layout candidates for `Dagger.autotune`: block sizes (`AutoBlocks`) and tile
# placements (`assignment=:arbitrary`).
#
# Candidate lists are built only on a cache miss (training, or the first replay
# of a configuration, dimensions and processor count), so the generators below
# may dispatch dynamically. Replayed built-in decisions never call them.
#
# Nothing here is exported or `public`; the API is `Dagger.`-qualified.

"""
    Dagger.AutotuneTileBounds(max_tiles_per_proc, min_tile_elements, max_tile_elements=0)

Bounds on automatic block-size candidates (the session's `max_tiles_per_proc`,
`min_tile_elements` and `max_tile_elements`). A candidate is kept if its tiles
hold at least `min_tile_elements` elements, at most `max_tile_elements` (`0`:
no upper bound), and it needs at most `max_tiles_per_proc` tiles per processor.
The default heuristic and explicit `block_sizes` are exempt.
"""
struct AutotuneTileBounds
    max_tiles_per_proc::Int
    min_tile_elements::Int
    max_tile_elements::Int
end
AutotuneTileBounds(max_tiles_per_proc, min_tile_elements) =
    AutotuneTileBounds(max_tiles_per_proc, min_tile_elements, 0)

# Whether block size `bs` of an array of size `dims`, on `np` processors, is
# within the bounds.
function _autotune_bounded(b::AutotuneTileBounds, bs::NTuple{N,Int}, dims::NTuple{N,Int}, np::Int) where N
    elements = prod(bs)
    elements >= b.min_tile_elements || return false
    b.max_tile_elements == 0 || elements <= b.max_tile_elements || return false
    ntiles = prod(ntuple(i -> cld(dims[i], bs[i]), N))
    return cld(ntiles, max(1, np)) <= b.max_tiles_per_proc
end
function _autotune_push_bounded!(choices, bs::NTuple{N,Int}, dims::NTuple{N,Int},
        b::AutotuneTileBounds, np::Int) where N
    _autotune_bounded(b, bs, dims, np) && push!(choices, bs)
    return
end

"""
    Dagger.AutotuneBlockCandidates

Supertype of block-size candidate generators. A generator implements
`Dagger.autotune_block_candidates(g, dims, np, bounds)`, returning a
`Vector{NTuple{N,Int}}` whose first element is the default heuristic
(`Dagger.default_auto_blocks`'s block size for `np` processors). It must be a
pure function of its arguments: every MPI rank builds its own list, and saved
choices replay by block size.
"""
abstract type AutotuneBlockCandidates end

"""
    Dagger.autotune_block_candidates(g, dims::Dims{N}, np::Int, bounds::AutotuneTileBounds) -> Vector{NTuple{N,Int}}

The block-size candidates of generator `g` for an array of size `dims` on `np`
processors; see `Dagger.AutotuneBlockCandidates`.
"""
function autotune_block_candidates end

"""
    Dagger.DefaultBlockCandidates(scales)

The automatic candidates (`block_scales`): the default heuristic, its block
size scaled by each of `scales`, square (cubic, ...) tiles of 64 to 1024
elements per side, and a stripe along each axis with one tile per processor,
all within the bounds.
"""
struct DefaultBlockCandidates <: AutotuneBlockCandidates
    scales::Vector{Float64}
end
function autotune_block_candidates(g::DefaultBlockCandidates, dims::Dims{N}, np::Int,
        b::AutotuneTileBounds) where N
    baseline = _default_blocksize(dims, np)
    choices = NTuple{N,Int}[baseline]
    for scale in g.scales
        _autotune_push_bounded!(choices,
            ntuple(i -> max(1, min(dims[i], round(Int, baseline[i] * scale))), N), dims, b, np)
    end
    # Square/cubic tiles and stripes along other axes complement the
    # existing last-axis-only heuristic.
    for edge in (64, 128, 256, 512, 1024)
        _autotune_push_bounded!(choices, ntuple(i -> max(1, min(dims[i], edge)), N), dims, b, np)
    end
    for axis in 1:N
        _autotune_push_bounded!(choices,
            ntuple(i -> max(1, i == axis ? cld(dims[i], max(1, np)) : dims[i]), N), dims, b, np)
    end
    return unique!(choices)
end

"""
    Dagger.ExplicitBlockCandidates(sizes)

The default heuristic and the given block sizes (`block_sizes`), clamped to
the array's size, of matching dimensionality, and exempt from the bounds.
"""
struct ExplicitBlockCandidates <: AutotuneBlockCandidates
    sizes::Vector{Vector{Int}}
end
function autotune_block_candidates(g::ExplicitBlockCandidates, dims::Dims{N}, np::Int,
        b::AutotuneTileBounds) where N
    choices = NTuple{N,Int}[_default_blocksize(dims, np)]
    for bs in g.sizes
        length(bs) == N || continue
        push!(choices, ntuple(i -> max(1, min(dims[i], bs[i])), N))
    end
    return unique!(choices)
end

"""
    Dagger.AutotunePlacement

Supertype of user-defined tile placements, tuned alongside the built-in
`:arbitrary`, `:cyclicrow`, `:cycliccol`, `:blockrow` and `:blockcol` (pass them
as `placements`). A placement implements:

- `Dagger.autotune_place(p, dims, blocksize, procs)`: where the tiles of an
  array of size `dims`, cut into `blocksize` tiles, are allocated: `nothing`
  (no preference, as `:arbitrary`), an `AbstractArray{<:Processor,N}`
  assigning a processor to each tile (repeated cyclically when smaller than
  the tile grid), or a `Dagger.CyclicProcGrid`/`Dagger.BlockedProcGrid`.
  `procs` are the processors of the current scope, in the acceleration's
  canonical order; only they may be used. It must be a pure function of its
  arguments (under MPI, every rank calls it).
- `Dagger.autotune_placement_name(p)`: a name, unique and the same in every
  process, such as `"MyPackage.Grid2D"`, under which learned choices are saved.

Register a placement with `Dagger.autotune_register_placement!` from the
defining package's `__init__` so that saved choices naming it can be restored.
"""
abstract type AutotunePlacement end

"""
    Dagger.autotune_place(p::AutotunePlacement, dims, blocksize, procs)

See `Dagger.AutotunePlacement`.
"""
function autotune_place end

"""
    Dagger.autotune_placement_name(p::AutotunePlacement) -> String

See `Dagger.AutotunePlacement`.
"""
function autotune_placement_name end

const AUTOTUNE_BUILTIN_PLACEMENTS = (:arbitrary, :cyclicrow, :cycliccol, :blockrow, :blockcol)

# Placements by name, for restoring saved choices. Guarded by `AUTOTUNE_LOCK`.
const AUTOTUNE_PLACEMENTS = Dict{String,AutotunePlacement}()

"""
    Dagger.autotune_register_placement!(p::AutotunePlacement)

Make saved choices that name `p` restorable. Call it from the `__init__` of the
package that defines `p`, before replay is enabled: saved choices naming a
placement that is not registered when they are restored are ignored with a
warning. Choices learned with an unregistered placement are kept in memory but
not saved.
"""
function autotune_register_placement!(p::AutotunePlacement)
    name = autotune_placement_name(p)::String
    isempty(name) && throw(ArgumentError("an autotuning placement name must be nonempty"))
    Symbol(name) in AUTOTUNE_BUILTIN_PLACEMENTS &&
        throw(ArgumentError("\"$name\" is a built-in placement"))
    @lock AUTOTUNE_LOCK AUTOTUNE_PLACEMENTS[name] = p
    return p
end

# The registered placement saved as `name`, or `nothing`. Caller holds
# `AUTOTUNE_LOCK`.
_autotune_registered_placement(name::String) = get(AUTOTUNE_PLACEMENTS, name, nothing)
