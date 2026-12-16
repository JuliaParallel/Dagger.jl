module EnzymeExt

# =============================================================================
# Reverse-mode AD for Dagger via an intercepting task queue ("Option B")
# =============================================================================
#
# Design summary
# --------------
# Instead of writing per-function Enzyme rules (`sum`, `map`, `lu`, ...), we
# treat Dagger's *task graph itself* as the AD tape and run reverse-mode at the
# queue layer. Enzyme is demoted to a per-node local VJP engine: it only ever
# differentiates a single task's payload function on already-materialized,
# concrete arguments, on one worker -- never the scheduler, never any
# `Any`-typed plumbing.
#
# The integration point is an `AbstractTaskQueue` (cf. `src/queue.jl`,
# `src/datadeps/queue.jl`). Our `EnzymeTaskQueue` is a *transparent
# record-and-forward layer*: every `Dagger.@spawn` inside the differentiated
# region is recorded onto the tape and immediately forwarded to the queue below
# us for normal (eager) execution. Because we forward immediately rather than
# buffering, ordinary code that *fetches* mid-region -- e.g. `sum(::DArray)`
# which ends in `only(collect(...))` -- works unchanged: the forward pass really
# runs while we tape it. This is the key difference from `DataDepsTaskQueue`,
# which must buffer a whole region for aliasing analysis.
#
# Reading access metadata from task options (the core enabler)
# ------------------------------------------------------------
# Datadeps-based algorithms (tiled LU/Cholesky/QR, ...) open their own
# `spawn_datadeps` region, whose `DataDepsTaskQueue` sits *above* us: by the time
# their tasks reach us, Datadeps has stripped the `In`/`Out`/`InOut`/`Deps`
# wrappers and may have relocated the data. While `spawn_enzyme` runs it sets
# `Dagger.RECORD_ARG_ACCESSES`, which makes Datadeps stamp each task it forwards
# with its resolved accesses and the *logical* identity of each argument
# (`spec.options.arg_accesses`, see `Dagger.ArgumentAccess`). We read those via
# `Dagger.arg_access`, so `spawn_enzyme` differentiates through both functional
# code and Datadeps-based algorithms without those algorithms knowing about AD.

# Two kinds of graph edges, two reverse paths (both over the same tape):
#
#   * FUNCTIONAL tasks  -- args are plain values or upstream `DTask`s (the
#     `sum`/`map` case). Edges are explicit data dependencies. Classic dataflow
#     tape: each backward task accumulates `argᵢ̄ += VJP_f(args, ȳ)` into the
#     adjoint of whatever produced `argᵢ`. The output adjoint is seeded at the
#     tape's *sinks* (tasks whose result is not consumed by another taped task).
#
#   * MUTATING / Datadeps tasks  -- args carry `Out`/`InOut` in their recorded
#     access metadata. Edges come from memory aliasing. Adjoints live on the
#     *buffers* (keyed by buffer identity), and the reverse rule is Enzyme's
#     reverse VJP of the kernel over `Duplicated(primal, shadow)` arguments,
#     emitted inside a nested `spawn_datadeps` so Datadeps derives the backward
#     syncdeps for us.
#
# Primal availability at backward time:
#   The reverse pass re-runs each kernel, so it needs each task's inputs as the
#   task saw them. Before forwarding a task that writes (a region of) a buffer,
#   we insert copies of what earlier tasks read of that region (ordered after
#   those readers) and of what the task itself reads of it (ordered after its
#   predecessors). Reads never overwritten use the buffer itself. This works the
#   same for whole chunks and for (overlapping) views of them, and for
#   non-differentiable inputs (pivots, flags). Frees issued during the region
#   are deferred until the reverse pass ends.
#
# Failure policy: a task Enzyme cannot differentiate raises a `TaskVJPError`.
# We never substitute a guessed derivative.

using Dagger
using Enzyme
import Enzyme: EnzymeRules
import Dagger: DTaskPair, DTaskSpec, AbstractTaskQueue, enqueue!, Options
import Dagger: value, ispositional, pos_kw
import Dagger: arg_access
import DifferentiationInterface as DI
using LinearAlgebra: LinearAlgebra, UnitLowerTriangular, LowerTriangular, UpperTriangular, Diagonal, tril, triu, LU

const DArrayLike = Dagger.DArray

# -----------------------------------------------------------------------------
# Custom Enzyme rule: reverse-mode VJP of the unpivoted LU panel kernel
# -----------------------------------------------------------------------------
# Dagger's tiled `lu(A, NoPivot())` factors each diagonal block with
# `Dagger._lufact_nopivot!` (a call to `LinearAlgebra.generic_lufact!`) and
# updates the rest with BLAS `trsm!`/`gemm!`. The rule is on Dagger's own
# function, so other code calling `generic_lufact!` keeps Enzyme's own
# handling.
# Enzyme differentiates the BLAS kernels natively, but cannot differentiate
# `generic_lufact!` (it hits an internal `invoke` during type analysis). We
# supply the standard LU pullback (Seth Axen / ChainRules) for the square,
# in-place, no-pivot case so the whole tiled factorization composes:
#
#   F = factored block (L unit-lower + U upper, stored in place)
#   F̄ = tril₋(Lᴴ L̄) + triu(Ū Uᴴ)        (L̄ = tril₋(F̄ₒᵤₜ), Ū = triu(F̄ₒᵤₜ))
#   Ā = L⁻ᴴ F̄ U⁻ᴴ
#
# The factor adjoint arrives in the shadow `A.dval` (the factors alias `A`); we
# overwrite it in place with the input-block adjoint `Ā`.

"""
    _lu_factors_pullback(F, F̄) -> Ā

Reverse-mode pullback of an LU factorization without row permutation. `F` is
the `m×n` packed factor matrix of `A = L*U` (`L` unit-lower in the strict lower
part, `U` upper in the upper part) and `F̄` the cotangent of `F`; returns the
cotangent of `A`. Handles square, tall (`m > n`) and wide (`m < n`) factors,
writing `q = min(m, n)`:

    square:  Ā = L⁻ᴴ (tril₋(Lᴴ L̄) + triu(Ū Uᴴ)) U⁻ᴴ
    tall:    A = [L₁; L₂] U  ⇒  Ā₂ = L̄₂ U⁻ᴴ,  Ū ← Ū - L₂ᴴ Ā₂,  then square on block 1
    wide:    A = L [U₁ U₂]   ⇒  Ā₂ = L⁻ᴴ Ū₂,  L̄ ← L̄ - Ā₂ U₂ᴴ,  then square on block 1
"""
function _lu_factors_pullback(F::AbstractMatrix, Fbar::AbstractMatrix)
    m, n = size(F)
    q = min(m, n)
    F1 = F[1:q, 1:q]
    L1 = UnitLowerTriangular(F1)
    U1 = UpperTriangular(F1)
    Lbar = tril(Fbar[1:q, 1:q], -1)
    Ubar = triu(Fbar[1:q, 1:q])
    Abar = similar(F, float(eltype(F)), m, n)
    if m > n
        L2 = F[q+1:m, :]
        A2bar = Fbar[q+1:m, :] / U1'
        Ubar = triu(Ubar - L2' * A2bar)
        Abar[q+1:m, :] .= A2bar
    elseif m < n
        U2 = F[:, q+1:n]
        A2bar = L1' \ Fbar[:, q+1:n]
        Lbar = tril(Lbar - A2bar * U2', -1)
        Abar[:, q+1:n] .= A2bar
    end
    Abar[1:q, 1:q] .= L1' \ ((tril(L1' * Lbar, -1) + triu(Ubar * U1')) / U1')
    return Abar
end

function EnzymeRules.augmented_primal(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger._lufact_nopivot!)},
        ::Type{RT}, A::Duplicated; kwargs...) where {RT}
    res = func.val(A.val; kwargs...)
    tape = copy(A.val)   # the factored block (L/U), needed by the reverse pass
    primal = EnzymeRules.needs_primal(config) ? res : nothing
    shadow = EnzymeRules.needs_shadow(config) ? LU(A.dval, res.ipiv, res.info) : nothing
    return EnzymeRules.AugmentedReturn(primal, shadow, tape)
end

function EnzymeRules.reverse(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger._lufact_nopivot!)},
        ::Type{RT}, tape, A::Duplicated; kwargs...) where {RT}
    A.dval .= _lu_factors_pullback(tape, A.dval)
    return (nothing,)
end

# -----------------------------------------------------------------------------
# Custom Enzyme rule: reverse-mode VJP of the pivoted LU panel kernel
# -----------------------------------------------------------------------------
# Dagger's pivoted `lu` (and so `A \ b`) factors each block column with
# `factor_panel_lapack!`, which stacks the column's blocks into one panel and
# calls LAPACK `getrf!` (not differentiable by Enzyme). The panel is factored as
# `P * panel = L * U`; its pivots are written (offset by the panel's first row)
# into `ipiv_chunk`, and every block is overwritten with its rows of the packed
# factors. The pullback is the (tall) LU pullback, with the rows of the result
# un-permuted (the swaps undone in reverse order).
function EnzymeRules.augmented_primal(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.factor_panel_lapack!)}, ::Type{RT},
        ipiv_chunk::Const, info::Const, k::Const, mb::Const,
        diag_block::Duplicated, offdiag_blocks::Duplicated...) where {RT}
    func.val(ipiv_chunk.val, info.val, k.val, mb.val, diag_block.val,
             map(b -> b.val, offdiag_blocks)...)
    F = vcat(diag_block.val, map(b -> b.val, offdiag_blocks)...)
    npiv = min(size(F)...)
    piv = ipiv_chunk.val[1:npiv] .- (k.val - 1) * mb.val
    return EnzymeRules.AugmentedReturn(nothing, nothing, (F, piv))
end

function EnzymeRules.reverse(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.factor_panel_lapack!)}, ::Type{RT}, tape,
        ipiv_chunk::Const, info::Const, k::Const, mb::Const,
        diag_block::Duplicated, offdiag_blocks::Duplicated...) where {RT}
    F, piv = tape
    shadows = (diag_block.dval, map(b -> b.dval, offdiag_blocks)...)
    Abar = _lu_factors_pullback(F, vcat(shadows...))
    # Forward applied swaps p = 1:npiv in order, so row `perm[i]` of the input
    # became row `i`; scatter the rows back. (A gather with an index array, so
    # this also runs on GPU arrays.)
    perm = collect(1:size(Abar, 1))
    for p in eachindex(piv)
        perm[p], perm[piv[p]] = perm[piv[p]], perm[p]
    end
    iperm = similar(Abar, Int, length(perm))
    copyto!(iperm, invperm(perm))
    Abar = Abar[iperm, :]
    off = 0
    for s in shadows
        s .= view(Abar, off+1:off+size(s, 1), :)
        off += size(s, 1)
    end
    return (nothing, nothing, nothing, nothing, nothing, map(_ -> nothing, offdiag_blocks)...)
end

# -----------------------------------------------------------------------------
# Custom Enzyme rule: reverse-mode VJP of the Cholesky panel kernel
# -----------------------------------------------------------------------------
# Dagger's tiled `cholesky` factors each diagonal block with `potrf_checked!`
# (wrapping `LAPACK.potrf!`) and updates the rest with BLAS `trsm!`/`syrk!`/
# `herk!`/`gemm!`. Enzyme differentiates the BLAS kernels natively but cannot
# differentiate `potrf!` (LAPACK), so we supply the standard symmetric Cholesky
# pullback (Murray 2016 / ChainRules) for the in-place panel:
#
#   uplo='U': A = UᴴU, factor U upper      uplo='L': A = LLᴴ, factor L lower
#   Φ(M) = tril(M) with halved diagonal
#   S = U⁻¹ Φ(U Ūᴴ) U⁻ᴴ                    S = L⁻ᴴ Φ(Lᴴ L̄) L⁻¹
#
# `potrf!` references only the `uplo` triangle of `A`, so the adjoint w.r.t. the
# (independently-perturbed) stored entries is the relevant triangle of the
# symmetric sensitivity `S` with off-diagonals doubled. The other triangle is
# neither read nor written, so its adjoint passes through unchanged.
# --- LU row swaps ---------------------------------------------------------------
#
# `swaprows_panel!` and `swaprows_trail!` exchange rows between two blocks (the
# same block, when both are the diagonal one) according to the pivots. Enzyme
# could differentiate the swaps themselves, but on GPU arrays (and under MPI,
# whose processors wrap `ThreadProc`) the kernels run inside
# `GPUArraysCore.allowscalar`, which uses `task_local_storage` and has no
# derivative. A swap is its own adjoint, so the reverse simply undoes the
# forward's swaps, in reverse order, on the shadows. Row views keep this free of
# scalar indexing, so it runs on GPU arrays too.

_dval(x::Const) = nothing
_dval(x) = x.dval
_row(X::AbstractMatrix, i) = view(X, i, :)
_row(X::AbstractVector, i) = view(X, i:i)

# Exchange row `i` of `X` with row `j` of `Y` (either may be absent: a constant
# argument, whose adjoint is zero). Safe when `X === Y`.
function _swap_rows!(X, i, Y, j)
    if X !== nothing && Y !== nothing
        xi = copy(_row(X, i))
        _row(X, i) .= _row(Y, j)
        _row(Y, j) .= xi
    elseif X !== nothing
        fill!(_row(X, i), zero(eltype(X)))
    elseif Y !== nothing
        fill!(_row(Y, j), zero(eltype(Y)))
    end
    return
end

# The swaps (row of `A`, row of `M`) a call applied, in order.
function _applied_swaps(ipiv, m, mb, ps)
    piv = Array(ipiv)
    swaps = Tuple{Int,Int}[]
    for p in ps
        q = div(piv[p] - 1, mb) + 1
        r = (piv[p] - 1) % mb + 1
        m == q && push!(swaps, (p, r))
    end
    return swaps
end

function _undo_swaps!(A, M, swaps)
    Abar, Mbar = _dval(A), _dval(M)
    for (p, r) in Iterators.reverse(swaps)
        _swap_rows!(Abar, p, Mbar, r)
    end
    return
end

_swap_shadow(config, res, A) =
    EnzymeRules.needs_shadow(config) && res !== nothing ? _dval(A) : nothing

function EnzymeRules.augmented_primal(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.swaprows_panel!)}, ::Type{RT},
        A::Enzyme.Annotation, M::Enzyme.Annotation, ipiv::Const,
        m::Const, p::Const, mb::Const) where {RT}
    res = func.val(A.val, M.val, ipiv.val, m.val, p.val, mb.val)
    swaps = _applied_swaps(ipiv.val, m.val, mb.val, p.val:p.val)
    primal = EnzymeRules.needs_primal(config) ? res : nothing
    return EnzymeRules.AugmentedReturn(primal, _swap_shadow(config, res, A), swaps)
end
function EnzymeRules.reverse(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.swaprows_panel!)}, ::Type{RT}, swaps,
        A::Enzyme.Annotation, M::Enzyme.Annotation, ipiv::Const,
        m::Const, p::Const, mb::Const) where {RT}
    _undo_swaps!(A, M, swaps)
    return (nothing, nothing, nothing, nothing, nothing, nothing)
end

function EnzymeRules.augmented_primal(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.swaprows_trail!)}, ::Type{RT},
        A::Enzyme.Annotation, M::Enzyme.Annotation, ipiv::Const,
        m::Const, mb::Const) where {RT}
    res = func.val(A.val, M.val, ipiv.val, m.val, mb.val)
    swaps = _applied_swaps(ipiv.val, m.val, mb.val, eachindex(ipiv.val))
    primal = EnzymeRules.needs_primal(config) ? res : nothing
    return EnzymeRules.AugmentedReturn(primal, _swap_shadow(config, res, A), swaps)
end
function EnzymeRules.reverse(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.swaprows_trail!)}, ::Type{RT}, swaps,
        A::Enzyme.Annotation, M::Enzyme.Annotation, ipiv::Const,
        m::Const, mb::Const) where {RT}
    _undo_swaps!(A, M, swaps)
    return (nothing, nothing, nothing, nothing, nothing)
end

# --- Data movement inside tile kernels -----------------------------------------
#
# Kernels such as the stencil's halo loaders end with `move(task_processor(), x)`.
# `task_processor()` is only known at runtime, so Julia union-splits that call
# over the few matching `move` methods and compiles a direct call to each, e.g.
# oneAPI's host-to-device move, even in a task running on a CPU thread. Enzyme
# would analyze those never-taken branches too, and its type analysis rejects
# oneAPI's context-switching code (IllegalTypeAnalysisException). With this rule,
# Enzyme calls `move` as ordinary code instead. The derivative of a move is the
# identity: when the move returns `x` itself (a host move), the output's shadow is
# `x`'s; when it copies, the copy's adjoint is added back into `x`'s.
function EnzymeRules.augmented_primal(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.move)}, ::Type{RT},
        proc::Const{<:Dagger.Processor}, x::Enzyme.Annotation{<:AbstractArray}) where {RT}
    y = func.val(proc.val, x.val)
    shadow = nothing
    copied = nothing
    if EnzymeRules.needs_shadow(config)
        if x isa Const
            shadow = Enzyme.make_zero(y)
        elseif y === x.val
            shadow = x.dval
        else
            shadow = copied = Enzyme.make_zero(y)
        end
    end
    primal = EnzymeRules.needs_primal(config) ? y : nothing
    # When the call's return type is not concrete (e.g. a Union over the
    # union-split `move` methods, as under MPI), Enzyme requires exactly the
    # AugmentedReturn type it computes for `RT`, not the one inferred here.
    return EnzymeRules.augmented_rule_return_type(config, RT)(primal, shadow, copied)
end
function EnzymeRules.reverse(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.move)}, ::Type{RT}, copied,
        proc::Const{<:Dagger.Processor}, x::Enzyme.Annotation{<:AbstractArray}) where {RT}
    if copied !== nothing && !(x isa Const)
        x.dval .+= _same_device(x.dval, copied)
    end
    return (nothing, nothing)
end

_halve_diag!(M) = (view(M, LinearAlgebra.diagind(M)) .*= 1//2; M)
_copy_diag!(R, S) = (view(R, LinearAlgebra.diagind(R)) .= view(S, LinearAlgebra.diagind(S)); R)

function EnzymeRules.augmented_primal(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.potrf_checked!)},
        ::Type{RT}, uplo::Const, A::Duplicated, info::Const; kwargs...) where {RT}
    res = func.val(uplo.val, A.val, info.val)
    tape = (copy(A.val), uplo.val)   # the factored block + uplo for the reverse
    primal = EnzymeRules.needs_primal(config) ? res : nothing
    return EnzymeRules.AugmentedReturn(primal, nothing, tape)
end

function EnzymeRules.reverse(config::EnzymeRules.RevConfig,
        func::Const{typeof(Dagger.potrf_checked!)},
        ::Type{RT}, tape, uplo::Const, A::Duplicated, info::Const; kwargs...) where {RT}
    F, ul = tape
    Abar = A.dval
    # Written with whole-array operations (no scalar indexing), so this also
    # runs on GPU arrays.
    upper = ul == 'U' || ul == 'u'
    if upper
        U = UpperTriangular(F)
        P = tril(U * triu(Abar)')               # Φ(U Ūᴴ)ᴴ, before halving the diagonal
        S = U \ (_halve_diag!(P) / U')            # U⁻¹ Φ U⁻ᴴ
        S = (S + S') ./ 2                         # symmetric sensitivity
        R = triu(2 .* S)
        Abar .= _copy_diag!(R, S) .+ tril(Abar, -1)
    else
        L = LowerTriangular(F)
        P = tril(L' * tril(Abar))               # Φ(Lᴴ L̄), before halving the diagonal
        S = (L') \ (_halve_diag!(P) / L)          # L⁻ᴴ Φ L⁻¹
        S = (S + S') ./ 2
        R = tril(2 .* S)
        Abar .= _copy_diag!(R, S) .+ triu(Abar, 1)
    end
    return (nothing, nothing, nothing)
end

# -----------------------------------------------------------------------------
# Dagger runtime queries are not differentiable data
# -----------------------------------------------------------------------------
# Kernels such as `swaprows_trail!` and the stencil halo loaders ask which
# processor they run on (`task_processor()` reads task-local state through an
# `IdDict`). Enzyme has no derivative for those runtime internals, and needs
# none: they carry no floating-point data.
EnzymeRules.inactive(::typeof(Dagger.task_processor)) = nothing
EnzymeRules.inactive(::typeof(Dagger.get_tls)) = nothing

# -----------------------------------------------------------------------------
# Shadow construction: `make_zero` for `DArray`
# -----------------------------------------------------------------------------
# Enzyme's reflection-based `make_zero` would recurse into a `DArray`'s
# scheduling internals (chunk refs, subdomains). Override it to produce a
# same-blocking `DArray` of zeros, with the zeroing itself distributed.

_zeros_chunk(::Type{T}, sz) where {T} = zeros(T, sz)

# Tasks that `spawn_enzyme` creates for its own bookkeeping (snapshots, zero
# and seed buffers, frees, gradient assembly) and the whole reverse pass never
# run through Reactant, even inside a `Dagger.@reactant` block: the `reactant`
# task option propagates to every task spawned in its dynamic scope, and these
# kernels (try/catch, `IdDict` staging, runtime dispatch) are not meant to be
# traced. The reverse pass also opens its own Datadeps region, which full mode
# would otherwise take over. The user's own forward tasks keep the option.
# `Options` only has a `reactant` field when Dagger's Reactant support is
# present, so this is a no-op without it.
function _without_reactant(f)
    if hasfield(Dagger.Options, :reactant)
        return Dagger.with_options(f; reactant=nothing)
    else
        return f()
    end
end

function Enzyme.EnzymeCore.make_zero(::Type{DT}, seen::IdDict, prev::DT,
                                      ::Val{copy_if_inactive}=Val(false)) where {DT<:DArrayLike, copy_if_inactive}
    haskey(seen, prev) && return seen[prev]::DT
    T = eltype(prev)
    cs = Dagger.chunks(prev)
    dcs = Dagger.domainchunks(prev)
    newchunks = similar(cs, Any)
    _without_reactant() do
        for i in eachindex(cs)
            newchunks[i] = Dagger.@spawn _zeros_chunk(T, size(dcs[i]))
        end
    end
    z = Dagger.DArray(T, Dagger.domain(prev), dcs, newchunks, prev.partitioning, prev.concat)
    seen[prev] = z
    return z
end


# -----------------------------------------------------------------------------
# Buffer identity
# -----------------------------------------------------------------------------
#
# Adjoints and primal snapshots are tracked per *buffer*. A buffer is identified
# by a canonical key:
#   * a `Chunk` by its storage handle, as Datadeps does (`_identity_hash`): the
#     same data can be referenced by distinct `Chunk` objects across workers (or
#     ranks), but never by different handles;
#   * a `ChunkView` by `(key of its chunk, slices)`: a *region* of that buffer;
#   * a `DTask` by the key of the `Chunk` it produced (only once it finished);
#   * anything else (host arrays, `Ref`s) by object identity.
# A key's *base* is the whole buffer it refers to; its *region* is the slices
# (or `nothing` for the whole buffer).

struct ChunkKey
    id::UInt
end
_akey(x) = x
_akey(t::Dagger.DTask) = _akey(fetch(t; raw=true))
_akey(c::Dagger.Chunk) = ChunkKey(Dagger._identity_hash(c))
_akey(v::Dagger.ChunkView) = (_akey(v.chunk), v.slices)

_basekey(k) = k
_basekey(k::Tuple{ChunkKey,Tuple}) = k[1]
_region(k) = nothing
_region(k::Tuple{ChunkKey,Tuple}) = k[2]

# The whole buffer behind a logical value (for shaping its adjoint).
_base_value(x) = x
_base_value(t::Dagger.DTask) = fetch(t; raw=true)
_base_value(v::Dagger.ChunkView) = v.chunk

# Whether two regions of one buffer overlap (`nothing` is the whole buffer).
_overlaps(::Nothing, ::Nothing) = true
_overlaps(::Nothing, _) = true
_overlaps(_, ::Nothing) = true
_overlaps(a::Tuple, b::Tuple) = all(map(_slice_overlaps, a, b))
_slice_overlaps(::Colon, ::Colon) = true
_slice_overlaps(::Colon, _) = true
_slice_overlaps(_, ::Colon) = true
_slice_overlaps(a, b) = !isempty(intersect(a, b))

# Values whose contents can change under us (and so may need a snapshot).
_is_buffer(::Union{Dagger.Chunk,Dagger.ChunkView,Dagger.DTask,AbstractArray,Base.RefValue}) = true
_is_buffer(_) = false

# -----------------------------------------------------------------------------
# The intercepting queue
# -----------------------------------------------------------------------------

# One task argument, as seen by the tape.
struct ArgView
    pos::Any          # ArgPosition
    val::Any          # the physical value passed to the task (buffer/DTask/scalar)
    key::Any          # the *logical* identity of the argument: the access's
                      # `alias` when Datadeps recorded one (stable across the
                      # copies Datadeps makes), else `val`.
    readdep::Bool
    writedep::Bool
    positional::Bool
end

# A recorded task. The function and argument views are captured *before* the
# task is forwarded downstream, because submission rewrites `spec.fargs` in
# place (e.g. `DTask` arguments become `ThunkID`s).
struct TapeEntry
    f::Any
    views::Vector{ArgView}
    task::Dagger.DTask
    scope::Any
    mutating::Bool
    # Per view: a `DTask` holding a copy of what the task read, when that was
    # later overwritten (or, for an argument the task itself writes, its state
    # just before the task ran); `nothing` means the value is still current.
    primals::Vector{Any}
end

# A recorded read whose buffer has not been overwritten (yet).
struct PendingRead
    entry::TapeEntry
    idx::Int
    region::Any
end

"""
    EnzymeTaskQueue <: AbstractTaskQueue

A transparent record-and-forward task queue: it records every spawned task onto
the AD tape and forwards it to the queue below for normal, eager execution.
Constructed and used via `Dagger.spawn_enzyme`.

The reverse pass re-runs each task's kernel, so it needs every input as the task
saw it. Before forwarding a task that writes (part of) a buffer, the queue
inserts, ahead of it in the same batch, copies of that buffer's state: of each
earlier read of an overlapping region that hasn't been preserved yet (ordered
after that reader), and of the region the task itself reads and writes (ordered
after the task's own predecessors). Frees spawned during the region
(`Dagger.unsafe_free!`, e.g. by Datadeps or `copy_buffered`) are replaced with
no-ops and replayed once the reverse pass is done, because the reverse pass may
still read the buffers they free.
"""
mutable struct EnzymeTaskQueue <: AbstractTaskQueue
    upper_queue::AbstractTaskQueue
    lock::ReentrantLock
    tape::Vector{TapeEntry}
    # Reads not yet preserved: by base key, plus reads of `DTask`s whose
    # result (and so key) isn't known yet.
    pending::IdDict{Any,Vector{PendingRead}}
    pending_tasks::Vector{PendingRead}
    deferred_frees::Vector{Tuple{Any,Any}}   # (value, scope) of intercepted frees
    adjoints::IdDict{Any,Any}
    seed::Any
end
EnzymeTaskQueue(upper, seed) =
    EnzymeTaskQueue(upper, ReentrantLock(), TapeEntry[], IdDict{Any,Vector{PendingRead}}(),
                    PendingRead[], Tuple{Any,Any}[], IdDict{Any,Any}(), seed)

function enqueue!(q::EnzymeTaskQueue, pair::DTaskPair)
    out = DTaskPair[]
    @lock q.lock _record!(q, pair, out)
    enqueue!(q.upper_queue, out)
end
function enqueue!(q::EnzymeTaskQueue, pairs::Vector{DTaskPair})
    out = DTaskPair[]
    @lock q.lock for pair in pairs
        _record!(q, pair, out)
    end
    enqueue!(q.upper_queue, out)
end

_task_scope(spec::DTaskSpec) =
    @something(spec.options.compute_scope, spec.options.scope, Dagger.DefaultScope())

# Record `pair` onto the tape and push what should be forwarded in its place
# (the pair itself, preceded by any snapshot tasks) onto `out`.
function _record!(q::EnzymeTaskQueue, pair::DTaskPair, out::Vector{DTaskPair})
    spec = pair.spec
    f = value(first(spec.fargs))
    if f === Dagger.unsafe_free!
        _defer_free!(q, pair, out)
        return
    end
    views = decode_task(spec)
    mutating = any(v -> v.writedep, views)
    entry = TapeEntry(f, views, pair.task, _task_scope(spec), mutating,
                      Any[nothing for _ in views])
    if mutating
        snaps = Dagger.DTask[]
        captured = Dagger.LazyTaskQueue()
        _without_reactant() do
            Dagger.with_options(; task_queue=captured) do
                _preserve_overwritten!(q, entry, spec, snaps)
            end
        end
        append!(out, captured.tasks)
        if spec.options.syncdeps === nothing
            spec.options.syncdeps = Set{Dagger.ThunkSyncdep}()
        end
        for snap in snaps
            push!(spec.options.syncdeps, Dagger.ThunkSyncdep(snap))
        end
    end
    _register_reads!(q, entry)
    push!(q.tape, entry)
    push!(out, pair)
    return
end

# Reads are filed under their buffer's base key. A `DTask`'s buffer only exists
# once it has finished, so reads of `DTask`s are filed when the next write
# arrives, waiting for them then. (Deciding by whether a task happens to be
# finished already would make the bookkeeping, and so the order of the snapshot
# tasks we spawn, differ between MPI ranks.) The wait can't deadlock: such
# reads come from tasks spawned outside Datadeps, which are already submitted.
function _register_reads!(q::EnzymeTaskQueue, e::TapeEntry)
    for (i, v) in enumerate(e.views)
        (v.readdep && !v.writedep && _is_buffer(v.val)) || continue
        if v.key isa Dagger.DTask
            push!(q.pending_tasks, PendingRead(e, i, nothing))
        else
            _file_read!(q, PendingRead(e, i, nothing), _akey(v.key))
        end
    end
end
_file_read!(q::EnzymeTaskQueue, r::PendingRead, k) =
    push!(get!(() -> PendingRead[], q.pending, _basekey(k)),
          PendingRead(r.entry, r.idx, _region(k)))

# Before `e` overwrites (part of) a buffer, preserve what earlier tasks read of
# it, and what `e` itself reads of it. Spawned snapshot tasks are pushed onto
# `snaps`; `e` must wait on them.
function _preserve_overwritten!(q::EnzymeTaskQueue, e::TapeEntry, spec::DTaskSpec,
                                snaps::Vector{Dagger.DTask})
    for r in q.pending_tasks
        _file_read!(q, r, _akey(r.entry.views[r.idx].key))
    end
    empty!(q.pending_tasks)

    written = Tuple{Any,Any}[]   # (base key, region) of each write
    for v in e.views
        v.writedep || continue
        k = _akey(v.key)
        push!(written, (_basekey(k), _region(k)))
    end
    overwrites(base, region) =
        any(w -> w[1] === base && _overlaps(w[2], region), written)

    # Earlier reads of an overwritten region: copy what the reader saw, after
    # it ran. Readers of the same value share one copy.
    shared = IdDict{Any,Dagger.DTask}()
    for (base, _) in written
        rs = get(q.pending, base, nothing)
        rs === nothing && continue
        keep = PendingRead[]
        for r in rs
            if overwrites(base, r.region)
                v = r.entry.views[r.idx]
                dedup = _akey(v.val)
                snap = get!(shared, dedup) do
                    Dagger.@spawn scope=r.entry.scope syncdeps=Set([Dagger.ThunkSyncdep(r.entry.task)]) tag=Dagger.datadeps_task_tag() _snapshot(v.val)
                end
                r.entry.primals[r.idx] = snap
                push!(snaps, snap)
            else
                push!(keep, r)
            end
        end
        q.pending[base] = keep
    end

    # What `e` itself reads of the buffers it writes: copy after its
    # predecessors, before it runs. (Write-only arguments need no copy: the
    # reverse pass only needs their shape.)
    preds = spec.options.syncdeps === nothing ? Set{Dagger.ThunkSyncdep}() :
            copy(spec.options.syncdeps)
    for (i, v) in enumerate(e.views)
        v.readdep || continue
        _is_buffer(v.val) || continue
        if !v.writedep
            k = _akey(v.key)
            overwrites(_basekey(k), _region(k)) || continue
        end
        e.primals[i] = Dagger.@spawn scope=e.scope syncdeps=copy(preds) tag=Dagger.datadeps_task_tag() _snapshot(v.val)
        push!(snaps, e.primals[i])
    end
    return
end

_deferred_free(_...) = nothing
function _defer_free!(q::EnzymeTaskQueue, pair::DTaskPair, out::Vector{DTaskPair})
    spec = pair.spec
    scope = _task_scope(spec)
    for idx in 2:length(spec.fargs)
        push!(q.deferred_frees, (value(spec.fargs[idx]), scope))
    end
    new_spec = DTaskSpec(Dagger.with_fargs(spec, 1, _deferred_free), spec.options)
    push!(out, DTaskPair(new_spec, pair.task))
    return
end

_snapshot(x::AbstractArray) = copy(x)
_snapshot(x::Base.RefValue) = Ref(x[])
_snapshot(x) = deepcopy(x)

# -----------------------------------------------------------------------------
# Region entry point
# -----------------------------------------------------------------------------

# --- Where the reverse pass runs ----------------------------------------------
#
# Reverse tasks run on CPU threads. Enzyme can't yet reliably differentiate
# device kernels (CUDA broadcasts inside kernel launches, vendor BLAS/LAPACK,
# which its built-in BLAS rules would hand to host BLAS with device pointers,
# KernelAbstractions kernels, ...), while every Dagger tile kernel also has a
# host method. So when the compute scope includes GPUs, the reverse pass runs on
# the CPU threads of the GPUs' workers: Dagger moves the primals and adjoints
# there, kernels that consult `task_processor()` take their host paths, and
# Datadeps copies updated adjoints back. The finished gradient is moved to the
# input's devices (`gradient_darray`). The forward pass is unaffected.
_inner_proc(p) = hasproperty(p, :innerProc) ? _inner_proc(p.innerProc) : p
_is_host_proc(p) = _inner_proc(p) isa Dagger.ThreadProc

# The scope for the reverse pass, or `nothing` to keep the current one. Under
# MPI, processors are `MPIProcessor` wrappers (their parent's children are the
# rank's wrapped CPU threads); the result is sorted so every rank builds the same
# scope.
function _reverse_scope()
    procs = collect(Dagger.compatible_processors(Dagger.get_compute_scope()))
    all(_is_host_proc, procs) && return nothing
    host = Dagger.Processor[]
    for p in procs
        if _is_host_proc(p)
            push!(host, p)
        else
            for h in Dagger.get_processors(Dagger.get_parent(p))
                _is_host_proc(h) && push!(host, h)
            end
        end
    end
    unique!(sort!(host; by=repr))
    return Dagger.UnionScope(map(Dagger.ExactScope, host)...)
end

# All reverse-pass tasks have finished when this returns.
function Dagger.spawn_enzyme(f; seed=nothing)
    upper = Dagger.get_options(:task_queue, Dagger.DefaultTaskQueue())
    q = EnzymeTaskQueue(upper, seed)

    # Forward pass: runs eagerly through `q`, which tapes every task. Datadeps
    # regions inside `f` record each task's resolved argument accesses into its
    # options as they forward it to us.
    primal = Dagger.with(Dagger.RECORD_ARG_ACCESSES => true) do
        Dagger.with_options(f; task_queue=q)
    end

    # Reverse pass, then the frees the forward pass asked for.
    _without_reactant() do
        try
            rscope = _reverse_scope()
            Dagger.wait_all(; check_errors=true) do
                if rscope === nothing
                    build_reverse!(q, primal)
                else
                    Dagger.with_options(; scope=rscope, compute_scope=rscope) do
                        build_reverse!(q, primal)
                    end
                end
            end
        finally
            for (val, scope) in q.deferred_frees
                Dagger.@spawn scope=scope Dagger.unsafe_free!(val)
            end
        end
    end

    return primal, q.adjoints
end

# -----------------------------------------------------------------------------
# Tape decoding helpers
# -----------------------------------------------------------------------------

# Decode a task spec into a `Vector{ArgView}`. Tasks forwarded by a Datadeps
# region carry their resolved accesses in `spec.options.arg_accesses` (the
# `In`/`Out`/`InOut`/`Deps` wrappers are already stripped by then); any other
# argument is a plain read, keyed by its own identity.
function decode_task(spec::DTaskSpec)
    fargs = spec.fargs
    views = ArgView[]
    for idx in 2:length(fargs)
        arg = fargs[idx]
        val = value(arg)
        acc = arg_access(spec.options, arg.pos)
        if acc !== nothing
            rd, wr, key = acc.readdep, acc.writedep, _unwrap_view(acc.alias)
        else
            rd, wr, key = true, false, val
        end
        push!(views, ArgView(arg.pos, val, key, rd, wr, ispositional(arg)))
    end
    return views
end

# Outside uniform (MPI) execution, Datadeps wraps a `ChunkView` argument in a
# `Chunk` of its own (`datadeps_arg_wrap`), created on the spawning process.
# Key the argument by the view itself (a region of the underlying chunk), not by
# that wrapper.
_unwrap_view(x) = x
function _unwrap_view(c::Dagger.Chunk)
    Dagger.chunktype(c) <: Dagger.ChunkView || return c
    h = c.handle
    h isa Dagger.DRef && h.owner == Dagger.myid() || return c
    return Dagger.MemPool.poolget(h)
end

# -----------------------------------------------------------------------------
# Activity inference
# -----------------------------------------------------------------------------

is_active_type(::Type{Union{}}) = false
is_active_type(::Type{<:AbstractFloat}) = true
is_active_type(::Type{<:AbstractArray{<:AbstractFloat}}) = true
is_active_type(::Type{<:DArrayLike}) = true
is_active_type(::Type) = false

_value_type(x::Dagger.DTask) = Dagger.chunktype(x)
_value_type(x::Dagger.Chunk) = Dagger.chunktype(x)
_value_type(x::Dagger.ChunkView) = Dagger.chunktype(x.chunk)
_value_type(x) = typeof(x)

is_active_concrete(::AbstractFloat) = true
is_active_concrete(::AbstractArray{<:AbstractFloat}) = true
is_active_concrete(::DArrayLike) = true
is_active_concrete(_) = false

# Whether a task argument carries a derivative. Literal numbers passed from the
# host (e.g. BLAS `alpha`/`beta`) are constants: nothing upstream produced them.
# Prefer the static type, but Dagger task return types are often uninferred
# (`Union{}`/`Any`); fall back to the materialized value then (the forward pass
# has already run by reverse time, so fetching is cheap).
is_active_value(::Number) = false
function is_active_value(x)
    T = _value_type(x)
    if T === Union{} || T === Any
        return is_active_concrete(_materialize(x))
    end
    return is_active_type(T)
end

_materialize(x) = x
_materialize(t::Dagger.DTask) = fetch(t)
_materialize(c::Dagger.Chunk) = fetch(c)

# -----------------------------------------------------------------------------
# Adjoint map
# -----------------------------------------------------------------------------
#
# `q.adjoints` maps a base key to the adjoint of that whole buffer (or, for a
# task output only ever used functionally, of that value). When the reverse
# pass runs inside a Datadeps region, adjoints of buffers are allocated up front
# (`q.shadowed`) and updated in place, through views for regions; otherwise
# contributions are summed functionally.

_add(a, b) = a .+ _same_device(a, b)
_addto!(a, b) = (a .+= _same_device(a, b); nothing)

# Adjoint contributions and seeds are passed between tasks as plain values, so
# Dagger doesn't move them to the device the receiving task runs on. Bring an
# array onto the same kind of storage as `like` (e.g. host -> GPU) before
# combining them.
_storage_root(x::AbstractArray) = (p = parent(x); p === x ? x : _storage_root(p))
_same_device(like, x) = x

function _same_device(like::AbstractArray, x::AbstractArray)
    Base.typename(typeof(_storage_root(like))) === Base.typename(typeof(_storage_root(x))) && return x
    return copyto!(similar(like, eltype(x), size(x)), x)
end

# Output-adjoint seeding.
_one_like(x::AbstractFloat) = one(x)
_one_like(x::AbstractArray) = fill!(similar(x, float(eltype(x))), one(float(eltype(x))))
_seed_like(::Nothing, out) = _one_like(out)
_seed_like(seed::Number, out::Number) = oftype(float(out), seed)
_seed_like(seed::Number, out::AbstractArray) = fill!(similar(out, float(eltype(out))), seed)
_seed_like(seed, out) = seed

# -----------------------------------------------------------------------------
# Reverse-pass construction
# -----------------------------------------------------------------------------

# The tape, ready for the reverse pass: entries in program (spawn) order, and
# each argument's canonical key.
struct ResolvedTape
    entries::Vector{TapeEntry}
    keys::Vector{Vector{Any}}
    in_region::Bool
end

function resolve_tape(q::EnzymeTaskQueue)
    # `DTask` uids are assigned at spawn, so they follow program order even
    # when Datadeps forwards tasks in a different (e.g. batched or
    # per-partition) order.
    entries = sort(q.tape; by = e -> e.task.uid)
    keys = [Any[_akey(v.key) for v in e.views] for e in entries]
    # Mutating tasks and regions of buffers need Datadeps to order the reverse
    # tasks updating their adjoints in place.
    in_region = any(e -> e.mutating, entries) ||
                any(ks -> any(k -> _region(k) !== nothing, ks), keys)
    return ResolvedTape(entries, keys, in_region)
end

# The value argument `i` of `e` held when `e` ran.
primal_of(e::TapeEntry, i::Int) = something(e.primals[i], e.views[i].val)

function build_reverse!(q::EnzymeTaskQueue, primal)
    rt = resolve_tape(q)
    seed_outputs!(q, rt, primal)

    if rt.in_region
        shadowed = allocate_buffer_adjoints!(q, rt)
        # N.B. The flat planner: the hierarchical one has mis-ordered tasks
        # that mutate buffers created inside the same region. All in-place
        # targets here are allocated before the region, which avoids that
        # pattern, but the flat planner is also the conservative choice for
        # the long chains of in-place accumulation the reverse pass emits.
        Dagger.spawn_datadeps(; hierarchical=false) do
            _reverse_walk!(q, rt, shadowed)
        end
    else
        _reverse_walk!(q, rt, nothing)
    end
    return q.adjoints
end

# Allocate the adjoint of every differentiable buffer the tape reads or writes
# (whole buffers, even when only regions are accessed), starting from its seed
# if it has one, so the reverse tasks can update it in place. Returns the set
# of base keys allocated this way.
function allocate_buffer_adjoints!(q::EnzymeTaskQueue, rt::ResolvedTape)
    shadowed = Base.IdSet{Any}()
    for (e, ks) in zip(rt.entries, rt.keys), (i, v) in enumerate(e.views)
        v.positional || continue
        (e.mutating || _region(ks[i]) !== nothing) || continue
        _is_buffer(v.val) && is_active_value(v.val) || continue
        base = _basekey(ks[i])
        base in shadowed && continue
        adj = get(q.adjoints, base, nothing)
        if adj === nothing
            adj = Dagger.@spawn make_zero_buffer(_base_value(v.key))
        end
        # A `Chunk`, so it can be viewed and tracked by Datadeps.
        q.adjoints[base] = adj isa Dagger.DTask ? fetch(adj; raw=true) : adj
        push!(shadowed, base)
    end
    return shadowed
end
make_zero_buffer(x) = Enzyme.make_zero(x)

# The adjoint of key `k` as an argument: the buffer's adjoint, or a view of it.
function _adjoint_arg(q::EnzymeTaskQueue, k)
    adj = q.adjoints[_basekey(k)]
    region = _region(k)
    return region === nothing ? adj : view(adj, region...)
end

# Accumulate `contrib` into the adjoint of `key` (`+=`).
function _accumulate!(q::EnzymeTaskQueue, shadowed, key, contrib)
    base = _basekey(key)
    if shadowed !== nothing && base in shadowed
        Dagger.@spawn _addto!(InOut(_adjoint_arg(q, key)), In(contrib))
    elseif haskey(q.adjoints, base)
        prev = q.adjoints[base]
        q.adjoints[base] = Dagger.@spawn _add(prev, contrib)
    else
        q.adjoints[base] = contrib
    end
    return
end

function _reverse_walk!(q::EnzymeTaskQueue, rt::ResolvedTape, shadowed)
    for idx in reverse(eachindex(rt.entries))
        e = rt.entries[idx]
        ks = rt.keys[idx]
        if e.mutating
            emit_mutating_vjp!(q, e, ks)
        else
            ybar = get(q.adjoints, _akey(e.task), nothing)
            ybar === nothing && continue   # no adjoint flows back through it
            emit_functional_vjp!(q, shadowed, e, ks, ybar)
        end
    end
end

# Output seeds: the chunks of the region's result to seed, each with the part
# of the chunk that holds output entries. `nothing` means the whole chunk; else a
# `(kind, rows, cols)` triangle mask in global indices (`kind` is `:upper`,
# `:lower`, `:strict_upper` or `:strict_lower`).
function _output_seeds(p::DArrayLike, kind=nothing)
    cs = Dagger.chunks(p)
    dcs = Dagger.domainchunks(p)
    seeds = Tuple{Any,Any}[]
    for i in eachindex(cs)
        if kind === nothing
            push!(seeds, (cs[i], nothing))
        else
            rows, cols = Dagger.indexes(dcs[i])
            _mask_any(kind, rows, cols) && push!(seeds, (cs[i], (kind, rows, cols)))
        end
    end
    return seeds
end
_output_seeds(p::LU{<:Any,<:DArrayLike}) = _output_seeds(p.factors)
_output_seeds(p::LinearAlgebra.Cholesky{<:Any,<:DArrayLike}) =
    _output_seeds(p.factors, p.uplo == 'U' ? :upper : :lower)
_output_seeds(p::LinearAlgebra.QRCompactWY{<:Any,<:DArrayLike}) = _output_seeds(p.factors, :upper)
_output_seeds(p::UpperTriangular{<:Any,<:DArrayLike}) = _output_seeds(parent(p), :upper)
_output_seeds(p::LowerTriangular{<:Any,<:DArrayLike}) = _output_seeds(parent(p), :lower)
_output_seeds(p::LinearAlgebra.UnitUpperTriangular{<:Any,<:DArrayLike}) = _output_seeds(parent(p), :strict_upper)
_output_seeds(p::UnitLowerTriangular{<:Any,<:DArrayLike}) = _output_seeds(parent(p), :strict_lower)
_output_seeds(p::Tuple) = reduce(vcat, map(_output_seeds, p); init=Tuple{Any,Any}[])
_output_seeds(p) = throw(ArgumentError(
    "Enzyme AD over Dagger: don't know how to seed an output of type $(typeof(p)); " *
    "return a scalar, a DArray, or a factorization of one"))

_in_mask(kind, r, c) =
    kind === :upper ? r <= c : kind === :lower ? r >= c :
    kind === :strict_upper ? r < c : r > c
_mask_any(kind, rows, cols) = any(r -> any(c -> _in_mask(kind, r, c), cols), rows)

function seed_buffer(val, seed, mask)
    s = _seed_like(seed, val)
    if mask !== nothing
        kind, rows, cols = mask
        # Built on the host and copied over, so this also works for GPU arrays.
        m = similar(s)
        copyto!(m, [eltype(s)(_in_mask(kind, r, c)) for r in rows, c in cols])
        s .*= m
    end
    return s
end

_is_seedable(::AbstractFloat) = true
_is_seedable(::AbstractArray{<:AbstractFloat}) = true
_is_seedable(_) = false

# Seed the output adjoint.
#  * Scalar result (e.g. `sum`): seed the one functional *sink* -- a taped task
#    whose floating-point result no other taped task consumes -- that holds the
#    returned number (as a scalar, or as the only element of an array, which is
#    what Dagger's full reductions produce before `collect`). The tape only sees
#    Dagger tasks, so a scalar finished on the host (`2 * sum(x)`, or a sum of
#    several fetched results) matches no sink. That is an error, not a guess:
#    seeding every sink instead silently differentiated the wrong function
#    (and also seeded results the caller never used).
#  * Array/factorization result: seed exactly its output entries.
function seed_outputs!(q::EnzymeTaskQueue, rt::ResolvedTape, primal)
    if primal isa Number
        consumed = Base.IdSet{Any}()
        for ks in rt.keys, k in ks
            push!(consumed, _basekey(k))
        end
        matches = Tuple{Any,Any}[]
        nsinks = 0
        for e in rt.entries
            e.mutating && continue
            k = _akey(e.task)
            (k in consumed || haskey(q.adjoints, k)) && continue
            out = _materialize(e.task)
            _is_seedable(out) || continue
            nsinks += 1
            _holds_value(out, primal) && push!(matches, (k, out))
        end
        length(matches) == 1 || throw(UntracedScalarError(primal, nsinks, length(matches)))
        k, out = only(matches)
        q.adjoints[k] = _seed_like(q.seed, out)
    else
        for (c, mask) in _output_seeds(primal)
            q.adjoints[_akey(c)] = Dagger.@spawn seed_buffer(c, q.seed, mask)
        end
    end
    return
end

_holds_value(out::Number, primal) = isequal(out, primal)
_holds_value(out::AbstractArray, primal) =
    length(out) == 1 && isequal(only(Array(out)), primal)

struct UntracedScalarError <: Exception
    primal::Any
    nsinks::Int
    nmatches::Int
end
function Base.showerror(io::IO, e::UntracedScalarError)
    print(io, "UntracedScalarError: cannot differentiate the returned scalar ", e.primal, ": ")
    if e.nmatches == 0
        print(io, "it is not the result of any Dagger task (", e.nsinks,
              " unused floating-point task result(s) were candidates), so part of it ",
              "was computed on the host after fetching, where the autodiff tape cannot ",
              "see it. Do the final arithmetic on a DArray or inside a Dagger task, ",
              "e.g. `sum(2 .* x)` instead of `2 * sum(x)`.")
    else
        print(io, e.nmatches, " unused Dagger task results equal it, so which one it ",
              "came from is ambiguous.")
    end
end

# --- Functional / dataflow path ----------------------------------------------
#
# For `y = f(a, b, ...)` with no mutation: accumulate `argᵢ̄ += VJP_f(args, ȳ)`
# into each active input's adjoint. A single backward task runs the local Enzyme
# reverse VJP over all active inputs at once and returns their contributions.
function emit_functional_vjp!(q::EnzymeTaskQueue, shadowed, e::TapeEntry,
                              ks::Vector{Any}, ybar)
    posvals = Any[]
    poskeys = Any[]
    kwpairs = Pair{Symbol,Any}[]
    for (i, v) in enumerate(e.views)
        if v.positional
            push!(posvals, primal_of(e, i))
            push!(poskeys, ks[i])
        else
            push!(kwpairs, pos_kw(v.pos) => v.val)
        end
    end
    kw = NamedTuple(kwpairs)

    active = Tuple(is_active_value(v) for v in posvals)
    any(active) || return

    contrib = Dagger.@spawn functional_vjp_kernel(Dagger.host_function(e.f), kw, active, ybar, posvals...)
    for i in 1:length(posvals)
        active[i] || continue
        _accumulate!(q, shadowed, poskeys[i], Dagger.@spawn _get_contrib(contrib, i))
    end
    return
end
_get_contrib(r, i) = r.contribs[i]

# The per-input contributions of one functional VJP. They are never mutated, so
# Datadeps (the reverse pass may run inside a Datadeps region) must not treat
# them as aliasing data to track and copy between workers.
struct VJPContribs{T<:Tuple}
    contribs::T
end
Dagger.type_may_alias(::Type{<:VJPContribs}) = false

const REVERSE_RA = Enzyme.set_runtime_activity(Enzyme.Reverse)

"""
    TaskVJPError(f, err)

Enzyme could not differentiate the Dagger task running `f`. Dagger surfaces this
rather than guessing a derivative, since a guessed one would silently be wrong.
"""
struct TaskVJPError <: Exception
    f::Any
    err::Any
end
function Base.showerror(io::IO, e::TaskVJPError)
    print(io, "TaskVJPError: Enzyme failed to differentiate the Dagger task running `",
          e.f, "`: ")
    showerror(io, e.err)
end

# `out .= g(a...)`, with `g`'s result asserted to the type `Y` it had when run
# forward. A tile function may not infer to one type: under MPI, a stencil halo
# ends in `move(task_processor(), x)`, which returns either a host or a device
# array depending on the processor. Enzyme's type analysis rejects broadcasting
# from such a union (IllegalTypeAnalysisException), even though only one branch
# runs. `Y` is a type parameter, so the assertion is a compile-time constant.
struct _InplaceVJP{Y,G}
    g::G
end
_InplaceVJP{Y}(g::G) where {Y,G} = _InplaceVJP{Y,G}(g)
function (h::_InplaceVJP{Y})(out, a...) where {Y}
    out .= h.g(a...)::Y
    return nothing
end

# Local node: reverse-mode VJP of a functional kernel `f` over its active
# inputs. Handles scalar- and array-returning `f`, and scalar (`Active`) or array
# (`Duplicated`) inputs. Returns the contributions (`nothing` for inactive
# args) as `VJPContribs`, already scaled by the output adjoint `ybar`.
function functional_vjp_kernel(f, kw::NamedTuple, active::Tuple, ybar, prim_args::Vararg{Any})
    n = length(prim_args)
    g = isempty(kw) ? f : ((a...) -> f(a...; kw...))
    annots = Vector{Any}(undef, n)
    shadows = Vector{Any}(undef, n)
    for i in 1:n
        a = prim_args[i]
        if active[i]
            if a isa Number
                annots[i] = Enzyme.Active(a)
                shadows[i] = nothing
            else
                s = Enzyme.make_zero(a)
                shadows[i] = s
                annots[i] = Enzyme.Duplicated(a, s)
            end
        else
            annots[i] = Enzyme.Const(a)
            shadows[i] = nothing
        end
    end

    try
        if ybar isa Number
            ret = Enzyme.autodiff(REVERSE_RA, Enzyme.Const(g), Enzyme.Active, annots...)[1]
            return VJPContribs(ntuple(n) do i
                active[i] || return nothing
                prim_args[i] isa Number ? ret[i] * ybar : shadows[i] .* ybar
            end)
        else
            y = g(prim_args...)
            ybuf = y isa AbstractArray ? copy(y) : [y]
            ybar_buf = ybar isa AbstractArray ? copy(_same_device(ybuf, ybar)) : fill!(similar(ybuf), ybar)
            ginplace! = _InplaceVJP{typeof(y)}(g)
            ret = Enzyme.autodiff(REVERSE_RA, Enzyme.Const(ginplace!), Enzyme.Const,
                                  Enzyme.Duplicated(ybuf, ybar_buf), annots...)[1]
            return VJPContribs(ntuple(n) do i
                active[i] || return nothing
                # `ret` is offset by 1 because `ybuf` is the first arg of `ginplace!`.
                prim_args[i] isa Number ? ret[i+1] : shadows[i]
            end)
        end
    catch err
        throw(TaskVJPError(f, err))
    end
end

# --- Mutating / aliasing path ------------------------------------------------
#
# Adjoints live on the buffers. Walking the tape in reverse, each kernel's
# reverse VJP runs over `Duplicated(primal, adjoint)` arguments, inside the
# `spawn_datadeps` region opened by `build_reverse!`. Enzyme re-runs the
# kernel's forward on the primals, so arguments the kernel writes are copied
# first (inside the VJP task): their snapshots may be shared with other VJPs.

function emit_mutating_vjp!(q::EnzymeTaskQueue, e::TapeEntry, ks::Vector{Any})
    # Keyword arguments (e.g. `check` for `_lufact_nopivot!`) are passed through
    # as constants; we keep them as kwargs so custom rules that dispatch on the
    # kwarg form still fire.
    kwpairs = Pair{Symbol,Any}[]
    access = Symbol[]
    written = Bool[]
    bw_args = Any[]
    for (i, v) in enumerate(e.views)
        if !v.positional
            push!(kwpairs, pos_kw(v.pos) => v.val)
            continue
        end
        push!(bw_args, Dagger.In(primal_of(e, i)))
        push!(written, v.writedep)
        if _is_buffer(v.val) && is_active_value(v.val)
            push!(bw_args, Dagger.InOut(_adjoint_arg(q, ks[i])))
            push!(access, :dup)
        else
            push!(access, :const)
        end
    end
    # A task that writes nothing differentiable (e.g. a pivot search, which
    # writes only integer pivots) has no derivative: nothing it computed
    # carries an adjoint back to its inputs.
    any(j -> access[j] === :dup && written[j], eachindex(access)) || return
    # Reverse tasks run on CPU threads (`_reverse_scope`), so undo any swap
    # of a host function for a vendor GPU one made when the forward task was
    # placed on a GPU.
    Dagger.@spawn enzyme_vjp_mutating!(Dagger.host_function(e.f), NamedTuple(kwpairs), Tuple(access), Tuple(written), bw_args...)
    return
end

# Local node: reverse-mode VJP of a mutating kernel `f` over concrete buffers.
# `access` tags each positional arg as `:const` or `:dup`; `args` holds, per
# original arg, `(primal,)` for `:const` and `(primal, adjoint)` for `:dup`.
function enzyme_vjp_mutating!(f, kw::NamedTuple, access::Tuple, written::Tuple, args...)
    annotated = Any[]
    # Enzyme needs a primal and its shadow to have the same type. They differ
    # when a task used a view of a buffer: its primal is then a copy of what
    # the view held (a plain array), while its adjoint is the matching view of
    # the buffer's adjoint. Such adjoints go through a temporary of the
    # primal's type, written back afterwards. (One temporary per adjoint, so
    # an adjoint passed twice stays shared.)
    staged = IdDict{Any,Any}()
    k = 1
    for (j, a) in enumerate(access)
        primal = written[j] ? _snapshot(args[k]) : args[k]
        if a === :const
            push!(annotated, Enzyme.Const(primal)); k += 1
        else
            shadow = args[k+1]
            if typeof(shadow) !== typeof(primal)
                shadow = get!(staged, shadow) do
                    copyto!(similar(primal), shadow)
                end
            end
            push!(annotated, Enzyme.Duplicated(primal, shadow)); k += 2
        end
    end
    g = isempty(kw) ? f : ((a...) -> f(a...; kw...))
    try
        Enzyme.autodiff(REVERSE_RA, Enzyme.Const(g), Enzyme.Const, annotated...)
    catch err
        throw(TaskVJPError(f, err))
    end
    for (shadow, tmp) in staged
        copyto!(shadow, tmp)
    end
    return nothing
end

# -----------------------------------------------------------------------------
# Gradient assembly + DifferentiationInterface glue
# -----------------------------------------------------------------------------

# Build a gradient `DArray` matching `A`'s domain/blocking, reading each chunk's
# adjoint out of the `adjoints` map (zero where no adjoint flowed back).
function gradient_darray(A::DArrayLike, adjoints::IdDict)
    cs = Dagger.chunks(A)
    dcs = Dagger.domainchunks(A)
    T = float(eltype(A))
    newchunks = similar(cs, Any)
    _without_reactant() do
        for i in eachindex(cs)
            adj = get(adjoints, _akey(cs[i]), nothing)
            proc = _chunk_processor(cs[i])
            if proc === nothing || _is_host_proc(proc)
                newchunks[i] = adj !== nothing ? adj : Dagger.@spawn make_zero_buffer(cs[i])
            else
                # The reverse pass ran on the host (`_reverse_scope`); put the
                # gradient where the input lives.
                scope = Dagger.ExactScope(proc)
                newchunks[i] = adj !== nothing ? (Dagger.@spawn scope=scope copy(adj)) :
                                                 (Dagger.@spawn scope=scope make_zero_buffer(cs[i]))
            end
        end
    end
    return Dagger.DArray(T, Dagger.domain(A), dcs, newchunks, A.partitioning, A.concat)
end

_chunk_processor(c::Dagger.Chunk) = c.processor
_chunk_processor(t::Dagger.DTask) = _chunk_processor(fetch(t; raw=true))
_chunk_processor(_) = nothing

"""
    value_and_gradient(f, AutoEnzyme(), x::DArray) -> (value, gradient::DArray)

Differentiate `f` at the `DArray` `x` using Dagger's task-graph-level
reverse-mode AD. The returned gradient is a `DArray` with the same blocking as
`x`.

When `f` returns a scalar (e.g. a reduction such as `sum`), the gradient is of
that scalar. When `f` returns a `DArray` or a factorization (e.g. `x * B` or
`lu(x, NoPivot())`), the gradient is of the sum of its output entries: all of a
`DArray` or of an `LU`'s factors, the factor triangle of a `Cholesky`, and `R`
of a `QR`.
"""
function DI.value_and_gradient(f, ::DI.AutoEnzyme, x::DArrayLike)
    primal, adjoints = Dagger.spawn_enzyme(() -> f(x))
    return primal, gradient_darray(x, adjoints)
end
DI.gradient(f, backend::DI.AutoEnzyme, x::DArrayLike) =
    last(DI.value_and_gradient(f, backend, x))

end # module EnzymeExt
