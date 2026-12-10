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
# Primal availability at backward time (versioned buffers):
#   Before forwarding a task that writes a buffer, we insert a copy of the
#   buffer's pre-task state (ordered via syncdeps). At reverse time, walking the
#   tape in spawn order, any task -- functional or mutating -- that read a
#   buffer gets the copy taken before the *next* write to it (or the buffer
#   itself if nothing overwrote it). So every task's VJP sees exactly the
#   inputs it ran on, including non-differentiable ones (pivots, flags).
#   Frees issued during the region are deferred until the reverse pass ends.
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
# `LinearAlgebra.generic_lufact!` and updates the rest with BLAS `trsm!`/`gemm!`.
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
        func::Const{typeof(LinearAlgebra.generic_lufact!)},
        ::Type{RT}, A::Duplicated, pivot::Const{LinearAlgebra.NoPivot}; kwargs...) where {RT}
    res = func.val(A.val, pivot.val; kwargs...)
    tape = copy(A.val)   # the factored block (L/U), needed by the reverse pass
    primal = EnzymeRules.needs_primal(config) ? res : nothing
    shadow = EnzymeRules.needs_shadow(config) ? LU(A.dval, res.ipiv, res.info) : nothing
    return EnzymeRules.AugmentedReturn(primal, shadow, tape)
end

function EnzymeRules.reverse(config::EnzymeRules.RevConfig,
        func::Const{typeof(LinearAlgebra.generic_lufact!)},
        ::Type{RT}, tape, A::Duplicated, pivot::Const{LinearAlgebra.NoPivot}; kwargs...) where {RT}
    A.dval .= _lu_factors_pullback(tape, A.dval)
    return (nothing, nothing)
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
    # Forward applied swaps p = 1:npiv in order; undo them in reverse.
    for p in length(piv):-1:1
        r = piv[p]
        r == p && continue
        for c in axes(Abar, 2)
            Abar[p, c], Abar[r, c] = Abar[r, c], Abar[p, c]
        end
    end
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
    upper = ul == 'U' || ul == 'u'
    if upper
        U = UpperTriangular(F)
        Ubar = triu(Abar)
        M = U * Ubar'
        P = tril(M) - Diagonal(M) ./ 2          # Φ(U Ūᴴ)
        S = U \ (P / U')                         # U⁻¹ Φ U⁻ᴴ
        S = (S + S') ./ 2                         # symmetric sensitivity
        Abar .= triu(2 .* S) .- Diagonal(S) .+ tril(Abar, -1)
    else
        L = LowerTriangular(F)
        Lbar = tril(Abar)
        M = L' * Lbar
        P = tril(M) - Diagonal(M) ./ 2          # Φ(Lᴴ L̄)
        S = (L') \ (P / L)                       # L⁻ᴴ Φ L⁻¹
        S = (S + S') ./ 2
        Abar .= tril(2 .* S) .- Diagonal(S) .+ triu(Abar, 1)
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

function Enzyme.EnzymeCore.make_zero(::Type{DT}, seen::IdDict, prev::DT,
                                      ::Val{copy_if_inactive}=Val(false)) where {DT<:DArrayLike, copy_if_inactive}
    haskey(seen, prev) && return seen[prev]::DT
    T = eltype(prev)
    cs = Dagger.chunks(prev)
    dcs = Dagger.domainchunks(prev)
    newchunks = similar(cs, Any)
    for i in eachindex(cs)
        newchunks[i] = Dagger.@spawn _zeros_chunk(T, size(dcs[i]))
    end
    z = Dagger.DArray(T, Dagger.domain(prev), dcs, newchunks, prev.partitioning, prev.concat)
    seen[prev] = z
    return z
end

# -----------------------------------------------------------------------------
# The intercepting queue
# -----------------------------------------------------------------------------

# One task argument, as seen by the tape.
struct ArgView
    pos::Any          # ArgPosition
    val::Any          # the physical value passed to the task (buffer/DTask/scalar)
    key::Any          # the *logical* identity of the argument: the access's
                      # `alias` when Datadeps recorded one (stable across the
                      # copies Datadeps makes), else `val`. Canonicalized with
                      # `_akey` at reverse time.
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
    mutating::Bool
    # Per view: for each argument the task writes, a `DTask` holding a copy of
    # that argument's state from just before the task ran; else `nothing`.
    pre::Vector{Any}
end

"""
    EnzymeTaskQueue <: AbstractTaskQueue

A transparent record-and-forward task queue: it records every spawned task onto
the AD tape and forwards it to the queue below for normal, eager execution.
Constructed and used via `Dagger.spawn_enzyme`.

Before forwarding a task that writes an argument, the queue inserts (ahead of it,
in the same batch) a task copying that argument's current state, so the reverse
pass can re-run the kernel on its true inputs. Frees spawned during the region
(`Dagger.unsafe_free!`, e.g. by Datadeps or `copy_buffered`) are replaced with
no-ops and replayed once the reverse pass is done, because the reverse pass may
still read the buffers they free.
"""
mutable struct EnzymeTaskQueue <: AbstractTaskQueue
    upper_queue::AbstractTaskQueue
    lock::ReentrantLock
    tape::Vector{TapeEntry}
    deferred_frees::Vector{Tuple{Any,Any}}   # (value, scope) of intercepted frees
    adjoints::IdDict{Any,Any}
    seed::Any
end
EnzymeTaskQueue(upper, seed) =
    EnzymeTaskQueue(upper, ReentrantLock(), TapeEntry[], Tuple{Any,Any}[], IdDict{Any,Any}(), seed)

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
    pre = Any[nothing for _ in views]
    mutating = any(v -> v.writedep, views)
    mutating && snapshot_pre_state!(spec, views, pre, out)
    push!(q.tape, TapeEntry(f, views, pair.task, mutating, pre))
    push!(out, pair)
    return
end

_deferred_free(_...) = nothing
function _defer_free!(q::EnzymeTaskQueue, pair::DTaskPair, out::Vector{DTaskPair})
    spec = pair.spec
    scope = @something(spec.options.compute_scope, spec.options.scope, Dagger.DefaultScope())
    for idx in 2:length(spec.fargs)
        push!(q.deferred_frees, (value(spec.fargs[idx]), scope))
    end
    new_spec = DTaskSpec(Dagger.with_fargs(spec, 1, _deferred_free), spec.options)
    push!(out, DTaskPair(new_spec, pair.task))
    return
end

# Spawn (without submitting) one copy task per argument the task writes,
# capturing its pre-task state: each copy waits on the task's predecessors, and
# the task waits on the copies. The copies go ahead of the task in `out`, so they
# are submitted after any predecessors in the same batch.
function snapshot_pre_state!(spec::DTaskSpec, views::Vector{ArgView}, pre::Vector{Any},
                             out::Vector{DTaskPair})
    scope = @something(spec.options.compute_scope, spec.options.scope, Dagger.DefaultScope())
    preds = spec.options.syncdeps === nothing ? Set{Dagger.ThunkSyncdep}() :
            copy(spec.options.syncdeps)
    captured = Dagger.LazyTaskQueue()
    Dagger.with_options(; task_queue=captured) do
        for (i, v) in enumerate(views)
            v.writedep || continue
            pre[i] = Dagger.@spawn scope=scope syncdeps=copy(preds) _snapshot(v.val)
        end
    end
    append!(out, captured.tasks)
    if spec.options.syncdeps === nothing
        spec.options.syncdeps = Set{Dagger.ThunkSyncdep}()
    end
    for snap in pre
        snap === nothing || push!(spec.options.syncdeps, Dagger.ThunkSyncdep(snap))
    end
    return
end
_snapshot(x::AbstractArray) = copy(x)
_snapshot(x::Base.RefValue) = Ref(x[])
_snapshot(x) = deepcopy(x)

# -----------------------------------------------------------------------------
# Region entry point
# -----------------------------------------------------------------------------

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
    try
        Dagger.wait_all(; check_errors=true) do
            build_reverse!(q, primal)
        end
    finally
        for (val, scope) in q.deferred_frees
            Dagger.@spawn scope=scope Dagger.unsafe_free!(val)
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
            rd, wr, key = acc.readdep, acc.writedep, acc.alias
        else
            rd, wr, key = true, false, val
        end
        push!(views, ArgView(arg.pos, val, key, rd, wr, ispositional(arg)))
    end
    return views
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
# Adjoint map and buffer identity
# -----------------------------------------------------------------------------

# Canonical identity of a value. Functional edges reference their producing
# `DTask`, while Datadeps-recorded aliases (and stored chunks) reference the
# `Chunk` behind it; mapping a `DTask` to its `Chunk` makes the two agree, so a
# functional reduction of a mutated buffer (e.g. `sum(lu(x).factors)`) connects
# to the tasks that wrote it. Only valid once the forward pass has finished.
#
# A `Chunk` is identified by its storage handle, not by object identity: across
# workers the same data can be referenced by distinct `Chunk` (and `DRef`)
# objects, as Datadeps also assumes (see `_identity_hash(::Chunk)`).
_akey(x) = x
_akey(t::Dagger.DTask) = _akey(fetch(t; raw=true))
_akey(c::Dagger.Chunk) = ChunkKey(_handle_key(c.handle))
_akey(v::Dagger.ChunkView) = (_akey(v.chunk), v.slices)
struct ChunkKey{H}
    handle::H
end
_handle_key(h::Dagger.DRef) = (h.owner, h.id)
_handle_key(h) = h

# Datadeps tracks overlapping sub-chunk accesses (`ChunkView`s) by memory
# overlap; the adjoint map tracks whole objects. Mixing different views of one
# chunk (or a view and the whole chunk) would silently split its adjoint, so
# refuse it instead.
function _check_views(keys)
    seen = IdDict{Any,Any}()
    for k in keys
        k isa Tuple{ChunkKey,Any} || continue
        c, slices = k
        prev = get!(seen, c, slices)
        prev == slices || throw(ArgumentError(
            "Enzyme AD over Dagger does not support differentiating through different " *
            "views of the same chunk"))
    end
    for k in keys
        k isa ChunkKey && haskey(seen, k) && throw(ArgumentError(
            "Enzyme AD over Dagger does not support differentiating through both a " *
            "chunk and a view of it"))
    end
end

# Accumulate `contrib` into the adjoint of `key` (`+=`), allocating on first
# contribution (a value used by several tasks sums their contributions).
function _accumulate!(q::EnzymeTaskQueue, key, contrib)
    if haskey(q.adjoints, key)
        prev = q.adjoints[key]
        q.adjoints[key] = Dagger.@spawn _add(prev, contrib)
    else
        q.adjoints[key] = contrib
    end
    return
end
_add(a, b) = a .+ b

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

# The tape, resolved for the reverse pass: entries in program (spawn) order,
# each argument's canonical key, and for each written buffer the pre-state
# snapshots in program order.
struct ResolvedTape
    entries::Vector{TapeEntry}
    keys::Vector{Vector{Any}}
    writers::IdDict{Any,Vector{Tuple{UInt,Any}}}
end

function resolve_tape(q::EnzymeTaskQueue)
    # `DTask` uids are assigned at spawn, so they follow program order even
    # when Datadeps forwards tasks in a different (e.g. batched or
    # per-partition) order.
    entries = sort(q.tape; by = e -> e.task.uid)
    keys = [Any[_akey(v.key) for v in e.views] for e in entries]
    _check_views(Iterators.flatten(keys))
    writers = IdDict{Any,Vector{Tuple{UInt,Any}}}()
    for (e, ks) in zip(entries, keys), (i, v) in enumerate(e.views)
        v.writedep || continue
        push!(get!(() -> Tuple{UInt,Any}[], writers, ks[i]), (e.task.uid, e.pre[i]))
    end
    return ResolvedTape(entries, keys, writers)
end

# The value argument `i` of `e` held when `e` ran: the snapshot taken before
# the next task (in program order) that overwrote it, or its current value if
# nothing did. A task that writes the argument itself saw its own snapshot.
function primal_of(rt::ResolvedTape, e::TapeEntry, ks::Vector{Any}, i::Int)
    v = e.views[i]
    v.writedep && return e.pre[i]
    ws = get(rt.writers, ks[i], nothing)
    ws === nothing && return v.val
    for (uid, snap) in ws
        uid > e.task.uid && return snap
    end
    return v.val
end

function build_reverse!(q::EnzymeTaskQueue, primal)
    rt = resolve_tape(q)
    seed_outputs!(q, rt, primal)

    # Functional VJPs use plain spawns; mutating VJPs are emitted inside a
    # Datadeps region so Datadeps orders them (and everything reading or
    # accumulating into their adjoint buffers) for us.
    #
    # N.B. The region uses the flat planner: the adjoint buffers are created by
    # tasks inside the region and then mutated (`InOut`), and the hierarchical
    # planner orders that pattern incorrectly across workers (wrong results,
    # no error), which made e.g. `x \ b` and `qr` gradients wrong under
    # multiprocessing.
    if any(e -> e.mutating, rt.entries)
        Dagger.spawn_datadeps(; hierarchical=false) do
            _reverse_walk!(q, rt)
        end
    else
        _reverse_walk!(q, rt)
    end
    return q.adjoints
end

function _reverse_walk!(q::EnzymeTaskQueue, rt::ResolvedTape)
    for idx in reverse(eachindex(rt.entries))
        e = rt.entries[idx]
        ks = rt.keys[idx]
        if e.mutating
            emit_mutating_vjp!(q, rt, e, ks)
        else
            ybar = get(q.adjoints, _akey(e.task), nothing)
            ybar === nothing && continue   # no adjoint flows back through it
            emit_functional_vjp!(q, rt, e, ks, ybar)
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
        for (j, c) in enumerate(cols), (i, r) in enumerate(rows)
            _in_mask(kind, r, c) || (s[i, j] = zero(eltype(s)))
        end
    end
    return s
end

_is_seedable(::AbstractFloat) = true
_is_seedable(::AbstractArray{<:AbstractFloat}) = true
_is_seedable(_) = false

# Seed the output adjoint.
#  * Scalar result (e.g. `sum`): seed the functional *sinks* -- taped tasks
#    with floating-point results that no other taped task consumes. (Dead ends
#    with other results, e.g. the `Bool` of a symmetry check, carry no
#    derivative.)
#  * Array/factorization result: seed exactly its output entries.
function seed_outputs!(q::EnzymeTaskQueue, rt::ResolvedTape, primal)
    if primal isa Number
        consumed = Base.IdSet{Any}()
        for ks in rt.keys, k in ks
            push!(consumed, k)
        end
        for e in rt.entries
            e.mutating && continue
            k = _akey(e.task)
            (k in consumed || haskey(q.adjoints, k)) && continue
            out = _materialize(e.task)
            _is_seedable(out) || continue
            q.adjoints[k] = _seed_like(q.seed, out)
        end
    else
        for (c, mask) in _output_seeds(primal)
            q.adjoints[_akey(c)] = Dagger.@spawn seed_buffer(c, q.seed, mask)
        end
    end
    return
end

# --- Functional / dataflow path ----------------------------------------------
#
# For `y = f(a, b, ...)` with no mutation: accumulate `argᵢ̄ += VJP_f(args, ȳ)`
# into each active input's adjoint. A single backward task runs the local Enzyme
# reverse VJP over all active inputs at once and returns their contributions.
function emit_functional_vjp!(q::EnzymeTaskQueue, rt::ResolvedTape, e::TapeEntry,
                              ks::Vector{Any}, ybar)
    posvals = Any[]
    poskeys = Any[]
    kwpairs = Pair{Symbol,Any}[]
    for (i, v) in enumerate(e.views)
        if v.positional
            push!(posvals, primal_of(rt, e, ks, i))
            push!(poskeys, ks[i])
        else
            push!(kwpairs, pos_kw(v.pos) => v.val)
        end
    end
    kw = NamedTuple(kwpairs)

    active = Tuple(is_active_value(v) for v in posvals)
    any(active) || return

    contrib = Dagger.@spawn functional_vjp_kernel(e.f, kw, active, ybar, posvals...)
    for i in 1:length(posvals)
        active[i] || continue
        _accumulate!(q, poskeys[i], Dagger.@spawn _get_contrib(contrib, i))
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
            ybar_buf = ybar isa AbstractArray ? copy(ybar) : fill(convert(eltype(ybuf), ybar), size(ybuf))
            ginplace! = (out, a...) -> (out .= g(a...); nothing)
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
# Adjoints live on the buffers (keyed by logical buffer identity). Walking the
# tape in reverse, each kernel's reverse VJP runs over
# `Duplicated(primal, shadow)` arguments, inside the `spawn_datadeps` region
# opened by `build_reverse!`. Enzyme re-runs the kernel's forward on the
# primals, so arguments the kernel writes are copied first (inside the VJP
# task): their snapshots are shared with the VJPs of earlier readers.

function get_buffer_adjoint!(q::EnzymeTaskQueue, key, val)
    return get!(q.adjoints, key) do
        Dagger.@spawn make_zero_buffer(val)
    end
end
make_zero_buffer(x) = Enzyme.make_zero(x)

function emit_mutating_vjp!(q::EnzymeTaskQueue, rt::ResolvedTape, e::TapeEntry, ks::Vector{Any})
    # Keyword arguments (e.g. `check` for `generic_lufact!`) are passed through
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
        push!(bw_args, Dagger.In(primal_of(rt, e, ks, i)))
        push!(written, v.writedep)
        if is_active_value(v.val)
            push!(bw_args, Dagger.InOut(get_buffer_adjoint!(q, ks[i], v.val)))
            push!(access, :dup)
        else
            push!(access, :const)
        end
    end
    # Nothing differentiable (e.g. a permutation update): no adjoint to move.
    any(==(:dup), access) || return
    Dagger.@spawn enzyme_vjp_mutating!(e.f, NamedTuple(kwpairs), Tuple(access), Tuple(written), bw_args...)
    return
end

# Local node: reverse-mode VJP of a mutating kernel `f` over concrete buffers.
# `access` tags each positional arg as `:const` or `:dup`; `args` holds, per
# original arg, `(primal,)` for `:const` and `(primal, shadow)` for `:dup`.
function enzyme_vjp_mutating!(f, kw::NamedTuple, access::Tuple, written::Tuple, args...)
    annotated = Any[]
    k = 1
    for (j, a) in enumerate(access)
        primal = written[j] ? _snapshot(args[k]) : args[k]
        if a === :const
            push!(annotated, Enzyme.Const(primal)); k += 1
        else
            push!(annotated, Enzyme.Duplicated(primal, args[k+1])); k += 2
        end
    end
    g = isempty(kw) ? f : ((a...) -> f(a...; kw...))
    try
        Enzyme.autodiff(REVERSE_RA, Enzyme.Const(g), Enzyme.Const, annotated...)
    catch err
        throw(TaskVJPError(f, err))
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
    for i in eachindex(cs)
        adj = get(adjoints, _akey(cs[i]), nothing)
        newchunks[i] = adj !== nothing ? adj : Dagger.@spawn _zeros_chunk(T, size(dcs[i]))
    end
    return Dagger.DArray(T, Dagger.domain(A), dcs, newchunks, A.partitioning, A.concat)
end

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
