# Linear-algebra re-tile edge
#
# Several linear-algebra entry points cannot work on the tiles they are given
# (non-square tiles, or operands whose tilings do not line up), so they copy
# their operands into square tiles first (`maybe_copy_buffered`). Each of them
# used to hard-code the edge of those square tiles, usually `min(mb, nb)`.
# They now ask `la_retile_edge` instead, so that one place decides it.

"""
    la_retile_edge(op::Symbol, A::DArray, dims::NTuple{3,Int}, legacy::Int) -> Int

Internal. The square tile edge that linear-algebra operation `op` should
re-tile its operands to, given that it is about to re-tile them anyway.
`legacy` is the edge the call site has always used; the default answer is
`legacy`, so this hook changes no behavior by itself.

A call site asks only when it really re-tiles: an operand that already has a
usable tiling is never copied because of this hook. The answer is computed on
the calling task, before any copy or task is created, and only chooses the
`Blocks` a buffer is allocated with; it never changes the functions that tasks
run (GPU extensions replace those, see AGENTS.md lesson 130).

`A` is the operation's representative matrix operand (for a product, its first
input; for a factorization or solve, the matrix being factored or solved
with). It is passed through untouched, so the default path does no work for
it; an override can derive the element type or tile type from it lazily.

`op` and `dims` are:

| `op`          | Site                                           | `dims`                                    |
|:------------- |:---------------------------------------------- |:----------------------------------------- |
| `:gemm`       | `C = op(A) * op(B)`, `_repartition_matmatmul`  | `(m, n, k)`: `op(A)` is m×k, `op(B)` k×n  |
| `:syrk`       | `C = A' * A` or `A * A'`, same function        | `(m, n, k)`, as for `:gemm` (`m == n`)    |
| `:cholesky`   | `cholesky!` (upper and lower)                  | `(m, n, 0)`: `A` is m×n                   |
| `:lu`         | `lu!` (`NoPivot` and `RowMaximum`)             | `(m, n, 0)`                               |
| `:qr`         | `qr!`                                          | `(m, n, 0)`                               |
| `:trsm`       | triangular `ldiv!` with a matrix right side    | `(n, nrhs, 0)`: `A` is n×n, `B` n×nrhs    |
| `:trsv`       | triangular `ldiv!` with a vector right side    | `(n, 1, 0)`                               |
| `:chol_solve` | `ldiv!(::Cholesky, B)`                         | `(n, nrhs, 0)`; `nrhs == 1` for a vector  |

Every returned edge must be at least 1. For `:qr` it must also divide both `m`
and `n`, because QR needs uniform square tiles. For `:gemm`/`:syrk`, returning
`legacy` keeps the legacy partitions of `C`, `A` and `B` exactly as they were
(they are not always square); any other edge `e` re-tiles all of them to
`Blocks(e, e)`.

Tests (and, later, an autotuner) can choose a different edge with
`with_la_retile_override`.
"""
function la_retile_edge(op::Symbol, @nospecialize(A::DArray), dims::NTuple{3,Int}, legacy::Int)
    override = LA_RETILE_OVERRIDE[]
    override === nothing && return legacy
    # The assertion keeps this function's inferred return type `Int` whatever
    # inference concludes about the override path. Without it, that path's
    # `Int(edge)` (`edge::Integer`) decides the result, and it infers as `Any`
    # once a package adds a fourth `Int64(::Integer)` method (SentinelArrays,
    # loaded by DataFrames, does) on Julia 1.12 and later.
    return _la_retile_override(override, op, A, dims, legacy)::Int
end

# `nothing`, or a callable `(op, A, dims, legacy) -> Int` that replaces the
# default answer. A `Ref{Any}` keeps the default path to one load and one
# comparison: no allocation, an inferred `Int`, and no dispatch.
const LA_RETILE_OVERRIDE = Ref{Any}(nothing)

@noinline function _la_retile_override(override, op::Symbol, @nospecialize(A::DArray), dims::NTuple{3,Int}, legacy::Int)
    edge = override(op, A, dims, legacy)
    edge isa Integer || throw(ArgumentError("LA re-tile override returned $(repr(edge)) for :$op, expected an Int"))
    edge = Int(edge)::Int
    edge >= 1 || throw(ArgumentError("LA re-tile override returned edge $edge for :$op, expected >= 1"))
    if op === :qr && (dims[1] % edge != 0 || dims[2] % edge != 0)
        throw(ArgumentError("LA re-tile override returned edge $edge for :qr, which does not divide $(dims[1])×$(dims[2])"))
    end
    return edge
end

"""
    with_la_retile_override(f, override)

Internal. Run `f()` with `override(op, A, dims, legacy) -> Int` answering
`la_retile_edge` instead of the default. The override is
process-global (not task-local) and is restored when `f` returns or throws, so
do not nest it with concurrent callers.
"""
function with_la_retile_override(f, override)
    old = LA_RETILE_OVERRIDE[]
    LA_RETILE_OVERRIDE[] = override
    try
        return f()
    finally
        LA_RETILE_OVERRIDE[] = old
    end
end
