module FinchExt

import Finch
import LinearAlgebra
import Dagger
import Dagger: Blocks, AutoBlocks, BlocksOrAuto, AssignmentType, DSparseArray, DSparseMatrix

Dagger._sparse_collect(A::Finch.Tensor) = Array(A)
# Finch's generic `similar` produces tensor formats that destabilize later
# `@finch`/`@einsum` kernels (observed as segfaults during tile moves), so
# allocate an empty COO-backed tile explicitly instead.
Dagger._sparse_similar(::Finch.Tensor, ::Type{T}, dims::Dims) where {T} =
    Finch.fspzeros(T, dims...)
Dagger.wraps_as_sparse_tile(::Finch.Tensor) = true

function Finch.fspzeros(p::Blocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary)
    d = Dagger.ArrayDomain(map(x->1:x, dims))
    N = length(dims)
    a = Dagger.AllocateArray(T, (T, _dims) -> DSparseArray(Finch.fspzeros(T, _dims...)), false, d, Dagger.partition(p, d), p, assignment;
                             return_type=DSparseArray{T,N})
    return Dagger._to_darray(a)
end
Finch.fspzeros(p::BlocksOrAuto, T::Type, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    Finch.fspzeros(p, T, dims; assignment)
Finch.fspzeros(p::BlocksOrAuto, dims::Integer...; assignment::AssignmentType = :arbitrary) =
    Finch.fspzeros(p, Float64, dims; assignment)
Finch.fspzeros(p::BlocksOrAuto, dims::Dims; assignment::AssignmentType = :arbitrary) =
    Finch.fspzeros(p, Float64, dims; assignment)
Finch.fspzeros(::AutoBlocks, T::Type, dims::Dims; assignment::AssignmentType = :arbitrary) =
    Finch.fspzeros(Dagger.auto_blocks(dims), T, dims; assignment)

function Finch.fsprand(p::Blocks, T::Type, dims::Dims, sparsity::AbstractFloat; assignment::AssignmentType = :arbitrary)
    d = Dagger.ArrayDomain(map(x->1:x, dims))
    N = length(dims)
    a = Dagger.AllocateArray(T, (T, _dims) -> DSparseArray(Finch.fsprand(T, _dims..., sparsity)), false, d, Dagger.partition(p, d), p, assignment;
                             return_type=DSparseArray{T,N})
    return Dagger._to_darray(a)
end
Finch.fsprand(p::BlocksOrAuto, T::Type, dims_and_sparsity::Real...; assignment::AssignmentType = :arbitrary) =
    Finch.fsprand(p, T, dims_and_sparsity[1:end-1], dims_and_sparsity[end]; assignment)
Finch.fsprand(p::BlocksOrAuto, dims_and_sparsity::Real...; assignment::AssignmentType = :arbitrary) =
    Finch.fsprand(p, Float64, dims_and_sparsity[1:end-1], dims_and_sparsity[end]; assignment)
Finch.fsprand(p::BlocksOrAuto, dims::Dims, sparsity::AbstractFloat; assignment::AssignmentType = :arbitrary) =
    Finch.fsprand(p, Float64, dims, sparsity; assignment)
Finch.fsprand(::AutoBlocks, T::Type, dims::Dims, sparsity::AbstractFloat; assignment::AssignmentType = :arbitrary) =
    Finch.fsprand(Dagger.auto_blocks(dims), T, dims, sparsity; assignment)

# Materialize a (possibly lazy/`SwizzleArray`) result into a concrete sparse
# `Tensor`. `@einsum` returns a lazy `SwizzleArray` for transposed-output
# patterns, which is not itself a `Finch.Tensor` and corrupts subsequent
# accumulation steps; copying through `@finch` produces a clean `SparseCOO`.
function _finch_materialize(X, ::Type{T}, dims) where {T}
    out = Finch.fspzeros(T, dims...)
    Finch.@finch begin
        out .= 0
        for j = _, i = _
            if X[i, j] != 0
                out[i, j] = X[i, j]
            end
        end
    end
    return out
end

# Finch tensors do not define `Base.copy`; build a fresh equivalent tensor.
Dagger._sparse_copy(mat::Finch.Tensor) = _finch_materialize(mat, eltype(mat), size(mat))

# Finch tensors do not support `setindex!`, so copy-buffering writeback into a
# Finch tile densifies, applies the (partial-range) copy, then re-sparsifies.
function Dagger._sparse_copyto_view!(mat::Finch.Tensor, Brange, src)
    dense = Array(mat)
    copyto!(view(dense, Brange), src)
    return _finch_materialize(dense, eltype(mat), size(mat))
end

# Finch 1 retains its existing contraction path. Finch 2 removed @einsum;
# its COO output requires each output position to be grouped before reduction.
@static if isdefined(Finch, Symbol("@einsum"))
# Compute `C_out += alpha * op(A) * op(B)` via Finch's `@einsum`, choosing the
# right index pattern for each transpose option. We deliberately use *explicit*
# index patterns (`A[k,i]`) rather than `Finch.swizzle`, because feeding a
# swizzled tensor into `@einsum` makes it return a lazy `SwizzleArray` (rather
# than a materialized `Tensor`), which breaks subsequent accumulation steps.
# Adjoint ('C') additionally applies `conj` inside the einsum.
function _finch_einsum_matmul!(C_out, A, B, transA::Char, transB::Char, alpha)
    aT = transA == 'T' || transA == 'C'
    aC = transA == 'C'
    bT = transB == 'T' || transB == 'C'
    bC = transB == 'C'
    if !aT && !bT
        bC ? Finch.@einsum(C_out[i,j] += alpha * (A[i,k] * conj(B[k,j]))) :
             Finch.@einsum(C_out[i,j] += alpha * (A[i,k] * B[k,j]))
    elseif !aT && bT
        bC ? Finch.@einsum(C_out[i,j] += alpha * (A[i,k] * conj(B[j,k]))) :
             Finch.@einsum(C_out[i,j] += alpha * (A[i,k] * B[j,k]))
    elseif aT && !bT
        aC ? Finch.@einsum(C_out[i,j] += alpha * (conj(A[k,i]) * B[k,j])) :
             Finch.@einsum(C_out[i,j] += alpha * (A[k,i] * B[k,j]))
    else # aT && bT
        if aC && bC
            Finch.@einsum C_out[i,j] += alpha * (conj(A[k,i]) * conj(B[j,k]))
        elseif aC
            Finch.@einsum C_out[i,j] += alpha * (conj(A[k,i]) * B[j,k])
        elseif bC
            Finch.@einsum C_out[i,j] += alpha * (A[k,i] * conj(B[j,k]))
        else
            Finch.@einsum C_out[i,j] += alpha * (A[k,i] * B[j,k])
        end
    end
    return C_out
end

_finch_accumulate(A, B, beta) = A + beta * B

else
# Compute a sparse contraction with Finch's explicit loop notation, available
# in both Finch 1 and Finch 2 (which removed the `@einsum` shorthand).
# Explicit transpose index patterns avoid lazy SwizzleArray output wrappers.
function _finch_einsum_matmul!(C_out, A, B, transA::Char, transB::Char, alpha)
    aT = transA == 'T' || transA == 'C'
    aC = transA == 'C'
    bT = transB == 'T' || transB == 'C'
    bC = transB == 'C'
    if !aT && !bT
        Finch.@finch begin
            C_out .= 0
            for j = _, i = _, k = _
                C_out[i,j] += alpha * (A[i,k] * B[k,j])
            end
        end
    elseif !aT && bT
        if bC
            Finch.@finch begin
                C_out .= 0
                for j = _, i = _, k = _
                    C_out[i,j] += alpha * (A[i,k] * conj(B[j,k]))
                end
            end
        else
            Finch.@finch begin
                C_out .= 0
                for j = _, i = _, k = _
                    C_out[i,j] += alpha * (A[i,k] * B[j,k])
                end
            end
        end
    elseif aT && !bT
        if aC
            Finch.@finch begin
                C_out .= 0
                for j = _, i = _, k = _
                    C_out[i,j] += alpha * (conj(A[k,i]) * B[k,j])
                end
            end
        else
            Finch.@finch begin
                C_out .= 0
                for j = _, i = _, k = _
                    C_out[i,j] += alpha * (A[k,i] * B[k,j])
                end
            end
        end
    elseif aC && bC
        Finch.@finch begin
            C_out .= 0
            for j = _, i = _, k = _
                C_out[i,j] += alpha * (conj(A[k,i]) * conj(B[j,k]))
            end
        end
    elseif aC
        Finch.@finch begin
            C_out .= 0
            for j = _, i = _, k = _
                C_out[i,j] += alpha * (conj(A[k,i]) * B[j,k])
            end
        end
    elseif bC
        Finch.@finch begin
            C_out .= 0
            for j = _, i = _, k = _
                C_out[i,j] += alpha * (A[k,i] * conj(B[j,k]))
            end
        end
    else
        Finch.@finch begin
            C_out .= 0
            for j = _, i = _, k = _
                C_out[i,j] += alpha * (A[k,i] * B[j,k])
            end
        end
    end
    return C_out
end

function _finch_accumulate(A, B, beta)
    C = Finch.fspzeros(eltype(A), size(A)...)
    Finch.@finch begin
        C .= 0
        for j = _, i = _
            C[i,j] = A[i,j] + beta * B[i,j]
        end
    end
    return C
end

end

function Dagger.matmatmul!(
    C::DSparseMatrix,
    transA::Char,
    transB::Char,
    A::Finch.Tensor,
    B::Finch.Tensor,
    alpha,
    beta
)
    transA in ('N', 'T', 'C') || throw(ArgumentError("Invalid transA: $transA"))
    transB in ('N', 'T', 'C') || throw(ArgumentError("Invalid transB: $transB"))

    # `@einsum` cannot write into an existing sparse tensor in place, so we build
    # a fresh output tensor and (re)assign it to the wrapper. `DSparseMatrix`
    # hides this reallocation from Datadeps.
    #
    # N.B. BEWARE: `@einsum Cm[i,j] = ...` (assignment into an existing tensor)
    # does not work; use a fresh `C_out` with `+=`.
    Cm = C.mat
    C_out = Finch.fspzeros(eltype(Cm), size(Cm)...)
    C_out = _finch_einsum_matmul!(C_out, A, B, transA, transB, alpha)
    # `@einsum` may return a lazy `SwizzleArray`; materialize to a concrete
    # sparse `Tensor` so accumulation and later iterations stay well-typed.
    C_out = _finch_materialize(C_out, eltype(Cm), size(Cm))
    if beta != 0
        # `similar(::DArray)` may initially allocate host CSC tiles. The
        # wrapper permits replacing their storage with the Finch result, but
        # accumulation must first bring the previous values into Finch too.
        C_prev = Cm isa Finch.Tensor ? Cm : _finch_materialize(Cm, eltype(Cm), size(Cm))
        C_out = _finch_accumulate(C_out, C_prev, beta)
    end
    C.mat = C_out

    return C
end

# Sparse matrix-vector multiply tile kernel: `C = alpha*op(A)*B + beta*C` with a
# Finch tensor `A` and dense vectors `B`/`C`. Finch's `@einsum` does not reliably
# accumulate into a dense output, so we densify the single sparse tile and use a
# dense BLAS-backed `mul!`; this is a per-tile densification, not the whole matrix.
function Dagger.matvecmul!(C::AbstractVector, transA::Char, A::Finch.Tensor, B::AbstractVector, alpha, beta)
    Ad = Array(A)
    opA = transA == 'N' ? Ad :
          transA == 'C' ? adjoint(Ad) :
          transA == 'T' ? transpose(Ad) :
          throw(ArgumentError("Invalid transA: $transA"))
    LinearAlgebra.mul!(C, opA, B, alpha, beta)
    return C
end

# Tile transpose/symmetrization used by `copytri!`. Finch tensors don't support
# in-place `setindex!`, so we densify, build the result, and re-sparsify via
# `_finch_materialize`.
# - `uplo === nothing`: off-diagonal tile, return the conjugate transpose.
# - `uplo == 'U'`/`'L'`: diagonal tile, build the full Hermitian tile from the
#   given triangle (matching the dense `copydiagtile!` semantics).
function Dagger.transpose_tile(B::Finch.Tensor, uplo=nothing)
    _B = Array(B)
    if uplo === nothing
        C = adjoint(_B)
        return _finch_materialize(C, eltype(_B), size(C))
    end
    n = LinearAlgebra.checksquare(_B)
    C = zeros(eltype(_B), n, n)
    if uplo == 'U'
        for j in 1:n, i in 1:n
            C[i, j] = i <= j ? _B[i, j] : conj(_B[j, i])
        end
    elseif uplo == 'L'
        for j in 1:n, i in 1:n
            C[i, j] = i >= j ? _B[i, j] : conj(_B[j, i])
        end
    else
        throw(ArgumentError("uplo must be 'U' or 'L', got $uplo"))
    end
    return _finch_materialize(C, eltype(_B), size(C))
end

end # module FinchExt
