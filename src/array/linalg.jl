function LinearAlgebra.norm2(A::DArray{T,N}) where {T,N}
    Ac = A.chunks
    recording_tasks() && return _norm2_in_tasks(real(T), Ac)
    norms = [Dagger.@spawn mapreduce(LinearAlgebra.norm_sqr, +, chunk) for chunk in Ac]::Array{DTask,N}
    zeroRT = zero(real(T))
    return sqrt(sum(map(norm->fetch(norm)::real(T), norms); init=zeroRT))
end
# The last tile's task also adds up the other tiles' sums and takes the square
# root, so the whole norm runs in tasks without an extra combining task.
function _norm2_in_tasks(::Type{RT}, Ac) where RT
    isempty(Ac) && return zero(RT)
    partials = DTask[Dagger.@spawn _norm_sqr(RT, Ac[i]) for i in 1:length(Ac)-1]
    return fetch(Dagger.@spawn _norm_finish(RT, Ac[end], partials...))::RT
end
# (No `init`: with one, `mapreduce` folds sequentially instead of pairwise.)
_norm_sqr(::Type{RT}, x) where RT = RT(mapreduce(LinearAlgebra.norm_sqr, +, x))
_norm_finish(::Type{RT}, x, partials...) where RT =
    sqrt(_norm_sqr(RT, x) + sum(partials; init=zero(RT)))

function _diag_chunk!(Bpart, Brange, Apart, row, col)
    Ainds = range(LinearIndices(Apart)[row, col]; step=size(Apart, 1)+1, length=length(Brange))
    view(Bpart, Brange) .= view(Apart, Ainds)
    return
end

# `Base`'s fallback indexes with `diagind`, a stepped range of `CartesianIndex`,
# which `getindex(::DArray, ...)` cannot split across partitions. Copy each
# partition's stretch of the diagonal instead, so only the partitions that the
# diagonal crosses are read.
function LinearAlgebra.diag(A::DMatrix{T}, k::Integer=0) where T
    m, n = size(A)
    bs = min(A.partitioning.blocksize...)
    # Like `diag(::Matrix, k)`, a `k` outside of the matrix gives an empty
    # diagonal. Compare before converting: `n - k` wraps for an unsigned `k`.
    -m <= k <= n || return DArray{T}(undef, Blocks(bs), 0)
    k = Int(k)

    # The k-th diagonal holds the entries (i, i+k)
    rows = max(1, 1-k):min(m, n-k)
    B = DArray{T}(undef, Blocks(bs), length(rows))
    isempty(rows) && return B

    Asd = A.subdomains
    Bsd = B.subdomains
    Dagger.spawn_datadeps() do
        for Aidx in CartesianIndices(A.chunks)
            Arows, Acols = indexes(Asd[Aidx])
            # Rows of this partition whose diagonal entry is also in its columns
            r = intersect(Arows, Acols .- k)
            isempty(r) && continue
            Apart = A.chunks[Aidx]

            # Where those entries land in the result
            p = r .- (first(rows) - 1)
            for Bidx in fld1(first(p), bs):fld1(last(p), bs)
                Bpos = only(indexes(Bsd[Bidx]))
                q = intersect(p, Bpos)
                Brange = q .- (first(Bpos) - 1)
                row = first(q) + (first(rows) - 1)
                Dagger.@spawn _diag_chunk!(InOut(B.chunks[Bidx]), Brange, In(Apart),
                                           row - (first(Arows) - 1),
                                           row + k - (first(Acols) - 1))
            end
        end
    end

    return B
end

function _clamp_band(k::Integer, m::Int, n::Int)
    # The diagonals of an m-by-n matrix run from -(m-1) to n-1, so any `k` past
    # either end behaves exactly like the nearest endpoint. Clamping before any
    # arithmetic keeps the per-partition offsets below from overflowing for an
    # extreme `k`, and lets a `k` that is unsigned or wider than `Int` be
    # compared before it is converted.
    k >= n && return n
    k <= -m && return -m
    return Int(k)
end

# `Base`'s generic `tril!`/`triu!` walk the matrix one element at a time with
# scalar `setindex!`, which on a `DArray` schedules an operation per element and
# is an error under `allowscalar!(false)`. Classify each partition against the
# k-th diagonal instead: a partition lying wholly on the kept side is left
# alone, one lying wholly on the zeroed side is filled with zeros, and only the
# partitions the diagonal actually crosses run a local `tril!`/`triu!`.
#
# For a partition spanning global rows `rows` and columns `cols`, the offsets
# `j - i` of the entries it holds run from `first(cols) - last(rows)` up to
# `last(cols) - first(rows)`, and an offset is local to the partition once it is
# shifted by `first(cols) - first(rows)`.
function LinearAlgebra.tril!(A::DMatrix{T}, k::Integer=0) where T
    m, n = size(A)
    k = _clamp_band(k, m, n)
    Asd = A.subdomains
    Dagger.spawn_datadeps() do
        for idx in CartesianIndices(A.chunks)
            rows, cols = indexes(Asd[idx])
            if last(cols) - first(rows) <= k
                continue  # wholly on or below the k-th diagonal
            elseif first(cols) - last(rows) > k
                Dagger.@spawn fill!(InOut(A.chunks[idx]), zero(T))
            else
                Dagger.@spawn LinearAlgebra.tril!(InOut(A.chunks[idx]),
                                                  k - (first(cols) - first(rows)))
            end
        end
    end
    return A
end

function LinearAlgebra.triu!(A::DMatrix{T}, k::Integer=0) where T
    m, n = size(A)
    k = _clamp_band(k, m, n)
    Asd = A.subdomains
    Dagger.spawn_datadeps() do
        for idx in CartesianIndices(A.chunks)
            rows, cols = indexes(Asd[idx])
            if first(cols) - last(rows) >= k
                continue  # wholly on or above the k-th diagonal
            elseif last(cols) - first(rows) < k
                Dagger.@spawn fill!(InOut(A.chunks[idx]), zero(T))
            else
                Dagger.@spawn LinearAlgebra.triu!(InOut(A.chunks[idx]),
                                                  k - (first(cols) - first(rows)))
            end
        end
    end
    return A
end

# `LinearAlgebra`'s generic `copytrito!` copies element by element through
# scalar indexing, which for a `DArray` is one host round trip per element (and
# work done outside Dagger tasks, which autodiff cannot see).
# `cholesky(Hermitian(A, :L))` reaches it through `cholcopy`. Copy one tile per
# task instead; entries of `B` outside the triangle are left as they were.
# (`copytrito!` is new in Julia 1.11, so the tiled copy has its own name.)
@static if isdefined(LinearAlgebra, :copytrito!)
    function LinearAlgebra.copytrito!(B::DMatrix, A::DMatrix, uplo::AbstractChar)
        # Different shapes (copying into a larger `B`) keep the generic method.
        size(B) == size(A) || return invoke(LinearAlgebra.copytrito!,
                                            Tuple{AbstractMatrix,AbstractMatrix,AbstractChar}, B, A, uplo)
        return _copytrito!(B, A, uplo)
    end
end
# `cholcopy` copies a `Hermitian`/`Symmetric` through `eigencopy_oftype`. Julia
# 1.12+ copies only the stored triangle there, with `copytrito!` into
# `similar(parent, S, size)` (which re-blocks a `DArray` to `auto_blocks`);
# 1.10 and 1.11 copy the whole wrapper element by element. Copy the stored
# triangle tile by tile on every version, keeping the parent's blocking.
@static if isdefined(LinearAlgebra, :eigencopy_oftype)
    for W in (:Hermitian, :Symmetric)
        @eval LinearAlgebra.eigencopy_oftype(A::LinearAlgebra.$W{<:Any,<:DMatrix}, ::Type{S}) where {S} =
            LinearAlgebra.$W(_copytrito!(similar(parent(A), S), parent(A), A.uplo), Symbol(A.uplo))
    end
end
function _copytrito!(B::DMatrix, A::DMatrix, uplo::AbstractChar)
    LinearAlgebra.BLAS.chkuplo(uplo)
    size(B) == size(A) ||
        throw(DimensionMismatch("B has size $(size(B)), A has size $(size(A))"))
    # Different blocking: bring `A` to `B`'s, so tiles line up.
    if B.partitioning != A.partitioning
        A = repartition(A, B.partitioning)
    end
    Bsd = B.subdomains
    Dagger.spawn_datadeps() do
        for idx in CartesianIndices(B.chunks)
            rows, cols = indexes(Bsd[idx])
            # Local diagonal offset of the global main diagonal in this tile.
            d = first(rows) - first(cols)
            if uplo == 'L'
                first(cols) - last(rows) > 0 && continue  # wholly above
                Dagger.@spawn _copytri_tile!(InOut(B.chunks[idx]), In(A.chunks[idx]), 'L', d)
            else
                first(rows) - last(cols) > 0 && continue  # wholly below
                Dagger.@spawn _copytri_tile!(InOut(B.chunks[idx]), In(A.chunks[idx]), 'U', d)
            end
        end
    end
    return B
end
# Copy the entries of `A` on or below (`'L'`) / above (`'U'`) its `d`-th
# diagonal into `B`, keeping the rest of `B`. Whole-array operations only, so
# this also runs on GPU arrays.
function _copytri_tile!(B, A, uplo, d)
    if uplo == 'L'
        B .= LinearAlgebra.tril(A, d) .+ LinearAlgebra.triu(B, d + 1)
    else
        B .= LinearAlgebra.triu(A, d) .+ LinearAlgebra.tril(B, d - 1)
    end
    return B
end

# `Base`'s out-of-place `tril`/`triu` allocate the result with `similar`, which
# for a `DArray` re-blocks to `auto_blocks(size)` instead of keeping `A`'s own
# partitioning, and then fill it either with `copytrito!` (which has no `DArray`
# method) or with one distributed assignment per column. Copy once and clear the
# copy in place instead.
LinearAlgebra.tril(A::DMatrix, k::Integer=0) = LinearAlgebra.tril!(copy(A), k)
LinearAlgebra.triu(A::DMatrix, k::Integer=0) = LinearAlgebra.triu!(copy(A), k)

# --- BLAS-1 vector operations ---------------------------------------------
# Efficient, distributed level-1 operations needed by iterative (Krylov)
# solvers. These run one BLAS-1 kernel per chunk (avoiding the generic
# scalar-indexing fallbacks, which are slow and trigger scalar access on GPUs).
# Operands may be partitioned differently: we align them with
# `maybe_copy_buffered` (a no-op when they already share a layout, and which
# copies results back to the originals for in-place operations), so users keep
# full control over their own (possibly sub-optimal) partitioning.

function LinearAlgebra.dot(x::DArray{Tx,N}, y::DArray{Ty,N}) where {Tx,Ty,N}
    size(x) == size(y) || throw(DimensionMismatch("dot: x has size $(size(x)), y has size $(size(y))"))
    R = typeof(LinearAlgebra.dot(zero(Tx), zero(Ty)))
    return maybe_copy_buffered(x => x.partitioning, y => x.partitioning) do x, y
        xc, yc = x.chunks, y.chunks
        parts = [Dagger.@spawn LinearAlgebra.dot(xc[i], yc[i]) for i in eachindex(xc)]
        sum(fetch, parts; init=zero(R))
    end
end

function LinearAlgebra.axpy!(a::Number, x::DArray{Tx,N}, y::DArray{Ty,N}) where {Tx,Ty,N}
    size(x) == size(y) || throw(DimensionMismatch("axpy!: x has size $(size(x)), y has size $(size(y))"))
    # Align the read-only `x` to `y`'s layout so only `x` may be buffered; `y` is
    # updated in place (and copied back by `maybe_copy_buffered` if it was buffered).
    maybe_copy_buffered(x => y.partitioning, y => y.partitioning) do x, y
        xc, yc = x.chunks, y.chunks
        Dagger.spawn_datadeps() do
            for i in eachindex(xc)
                Dagger.@spawn LinearAlgebra.axpy!(a, In(xc[i]), InOut(yc[i]))
            end
        end
    end
    return y
end

function LinearAlgebra.axpby!(a::Number, x::DArray{Tx,N}, b::Number, y::DArray{Ty,N}) where {Tx,Ty,N}
    size(x) == size(y) || throw(DimensionMismatch("axpby!: x has size $(size(x)), y has size $(size(y))"))
    maybe_copy_buffered(x => y.partitioning, y => y.partitioning) do x, y
        xc, yc = x.chunks, y.chunks
        Dagger.spawn_datadeps() do
            for i in eachindex(xc)
                Dagger.@spawn LinearAlgebra.axpby!(a, In(xc[i]), b, InOut(yc[i]))
            end
        end
    end
    return y
end

function LinearAlgebra.rmul!(x::DArray, a::Number)
    Dagger.spawn_datadeps() do
        for c in x.chunks
            Dagger.@spawn LinearAlgebra.rmul!(InOut(c), a)
        end
    end
    return x
end

function LinearAlgebra.lmul!(a::Number, x::DArray)
    Dagger.spawn_datadeps() do
        for c in x.chunks
            Dagger.@spawn LinearAlgebra.lmul!(a, InOut(c))
        end
    end
    return x
end
function LinearAlgebra.norm2(A::UpperTriangular{T,<:DArray{T,2}}) where T
    Ac = parent(A).chunks
    Ac_upper = []
    for i in 1:size(Ac, 1)
        append!(Ac_upper, Ac[i, (i+1):end])
    end
    upper_norms = [Dagger.@spawn mapreduce(LinearAlgebra.norm_sqr, +, chunk) for chunk in Ac_upper]
    Ac_diag = [Dagger.spawn(UpperTriangular, Ac[i,i]) for i in 1:size(Ac, 1)]
    diag_norms = [Dagger.@spawn mapreduce(LinearAlgebra.norm_sqr, +, chunk) for chunk in Ac_diag]
    upper_norms_values = map(fetch, upper_norms)
    diag_norms_values = map(fetch, diag_norms)
    zeroRT = zero(real(T))
    return sqrt(sum(upper_norms_values; init=zeroRT) + sum(diag_norms_values; init=zeroRT))
end
function LinearAlgebra.norm2(A::LowerTriangular{T,<:DArray{T,2}}) where T
    Ac = parent(A).chunks
    Ac_lower = []
    for i in 1:size(Ac, 1)
        append!(Ac_lower, Ac[(i+1):end, i])
    end
    lower_norms = [Dagger.@spawn mapreduce(LinearAlgebra.norm_sqr, +, chunk) for chunk in Ac_lower]
    Ac_diag = [Dagger.spawn(LowerTriangular, Ac[i,i]) for i in 1:size(Ac, 1)]
    diag_norms = [Dagger.@spawn mapreduce(LinearAlgebra.norm_sqr, +, chunk) for chunk in Ac_diag]
    lower_norms_values = map(fetch, lower_norms)
    diag_norms_values = map(fetch, diag_norms)
    zeroRT = zero(real(T))
    return sqrt(sum(lower_norms_values; init=zeroRT) + sum(diag_norms_values; init=zeroRT))
end

# Frobenius norm via sum(abs2, ...) to avoid scalar indexing on GPU arrays (LinearAlgebra.norm
# can dispatch to norm_recursive_check which iterates).
function _frobenius_norm(A)
    return sqrt(sum(abs2, A))
end

# Chunkwise equality via norms (broadcast reductions on GPU); avoids scalar ≈.
function is_cross_hermitian(A1, A2)
    B = A2'
    Tf = float(real(promote_type(eltype(A1), eltype(B))))
    rtol = sqrt(eps(Tf))
    return _frobenius_norm(A1 - B) <= rtol * max(_frobenius_norm(A1), _frobenius_norm(B))
end
function is_cross_symmetric(A1, A2)
    B = LinearAlgebra.transpose(A2)
    Tf = float(real(promote_type(eltype(A1), eltype(B))))
    rtol = sqrt(eps(Tf))
    return _frobenius_norm(A1 - B) <= rtol * max(_frobenius_norm(A1), _frobenius_norm(B))
end
function LinearAlgebra.issymmetric(A::DArray{T,2}) where T
    if size(A, 1) != size(A, 2)
        return false
    end

    mb, nb = A.partitioning.blocksize

    # Block-based check requires a square chunk grid (equal row/column block sizes)
    if mb != nb
        # Use maybe_copy_buffered to reshape to square blocks
        min_bs = min(mb, nb)
        return maybe_copy_buffered(A => Blocks(min_bs, min_bs)) do A_square
            issymmetric(A_square)
        end
    end

    Ac = A.chunks
    mt = size(Ac, 1)

    # The cross-block checks read pairs of blocks that may live in different
    # memory spaces (e.g. different MPI ranks); datadeps handles the transfers
    to_check = DTask[]
    Dagger.spawn_datadeps() do
        for i in 1:mt
            push!(to_check, Dagger.@spawn issymmetric(In(Ac[i, i])))
        end
        for i in 2:mt
            for j in 1:i-1
                push!(to_check, Dagger.@spawn is_cross_symmetric(In(Ac[i, j]), In(Ac[j, i])))
            end
        end
    end

    return all(fetch, to_check)
end
function LinearAlgebra.ishermitian(A::DArray{T,2}) where T
    if size(A, 1) != size(A, 2)
        return false
    end

    mb, nb = A.partitioning.blocksize

    # Block-based check requires a square chunk grid (equal row/column block sizes)
    if mb != nb
        # Use maybe_copy_buffered to reshape to square blocks
        min_bs = min(mb, nb)
        return maybe_copy_buffered(A => Blocks(min_bs, min_bs)) do A_square
            ishermitian(A_square)
        end
    end

    Ac = A.chunks
    mt = size(Ac, 1)

    # The cross-block checks read pairs of blocks that may live in different
    # memory spaces (e.g. different MPI ranks); datadeps handles the transfers
    to_check = DTask[]
    Dagger.spawn_datadeps() do
        for i in 1:mt
            push!(to_check, Dagger.@spawn ishermitian(In(Ac[i, i])))
        end
        for i in 2:mt
            for j in 1:i-1
                push!(to_check, Dagger.@spawn is_cross_hermitian(In(Ac[i, j]), In(Ac[j, i])))
            end
        end
    end

    return all(fetch, to_check)
end

# Check finiteness of a single chunk. For GPU arrays uses all(isfinite, A) (GPU
# reduction via mapreduce); for CPU arrays uses LAPACK.chkfinite. Throws
# ArgumentError("matrix has Inf or NaN") if any element is non-finite.
function _chkfinite_chunk(A)
    if A isa GPUArraysCore.AbstractGPUArray
        all(isfinite, A) || throw(ArgumentError("matrix has Inf or NaN"))
    else
        LinearAlgebra.LAPACK.chkfinite(A)
    end
    return nothing
end

function LinearAlgebra.LAPACK.chkfinite(A::DArray)
    Ac = A.chunks
    chunk_finite = [Ref(true) for _ in Ac]
    chkfinite!(finite, A) = (_chkfinite_chunk(A); finite[] = true)
    Dagger.spawn_datadeps() do
        for idx in eachindex(Ac)
            Dagger.@spawn chkfinite!(Out(chunk_finite[idx]), In(Ac[idx]))
        end
    end
    return all(getindex, chunk_finite)
end

DMatrix{T}(::LinearAlgebra.UniformScaling, m::Int, n::Int, IBlocks::Blocks) where T = DMatrix(Matrix{T}(I, m, n), IBlocks)
DMatrix(::LinearAlgebra.UniformScaling{T}, m::Int, n::Int, IBlocks::Blocks) where T = DMatrix(Matrix{T}(I, m, n), IBlocks)

DMatrix{T}(::LinearAlgebra.UniformScaling, size::Tuple, IBlocks::Blocks) where T = DMatrix(Matrix{T}(I, size), IBlocks)
DMatrix(::LinearAlgebra.UniformScaling{T}, size::Tuple, IBlocks::Blocks) where T = DMatrix(Matrix{T}(I, size), IBlocks)

function LinearAlgebra.inv(F::LU{T,<:DMatrix}) where T 
    n = size(F, 1)
    dest = DMatrix{T}(I, n, n, F.factors.partitioning)
    LinearAlgebra.ldiv!(F, dest)
    return dest
end

function LinearAlgebra.inv(A::LowerTriangular{T,<:DMatrix}) where T
    S = typeof(LinearAlgebra.inv(oneunit(T)))
    dest = DMatrix{S}(I, size(A), A.data.partitioning)
    LinearAlgebra.ldiv!(convert(AbstractArray{S}, A), dest)
    dest = LowerTriangular(dest)
    return dest
end

function LinearAlgebra.inv(A::UpperTriangular{T,<:DMatrix}) where T
    S = typeof(LinearAlgebra.inv(oneunit(T)))
    dest = DMatrix{S}(I, size(A), A.data.partitioning)
    LinearAlgebra.ldiv!(convert(AbstractArray{S}, A), dest)
    dest = UpperTriangular(dest)
    return dest
end

function LinearAlgebra.inv(A::UnitLowerTriangular{T,<:DMatrix}) where T
    S = typeof(LinearAlgebra.inv(oneunit(T)))
    dest = DMatrix{S}(I, size(A), A.data.partitioning)
    LinearAlgebra.ldiv!(convert(AbstractArray{S}, A), dest)
    dest = UnitLowerTriangular(dest)
    return dest
end

function LinearAlgebra.inv(A::UnitUpperTriangular{T,<:DMatrix}) where T
    S = typeof(LinearAlgebra.inv(oneunit(T)))
    dest = DMatrix{S}(I, size(A), A.data.partitioning)
    LinearAlgebra.ldiv!(convert(AbstractArray{S}, A), dest)
    dest = UnitUpperTriangular(dest)
    return dest
end

function LinearAlgebra.inv(A::DMatrix{T}) where T
    n = LinearAlgebra.checksquare(A)
    S = typeof(zero(T)/one(T))      # dimensionful
    S0 = typeof(zero(T)/oneunit(T)) # dimensionless
    dest = DMatrix{S0}(I, n, n, A.partitioning)
    F = LinearAlgebra.lu(convert(AbstractMatrix{S}, A))
    LinearAlgebra.ldiv!(F, dest)
    unsafe_free!(F.factors)
    unsafe_free!(F.ipiv)
    return dest
end


# Base's generic `ldiv(F::Factorization, B)` (used by `\`) stages the
# right-hand side into a plain `zeros(...)`-allocated `Vector`/`Matrix`
# (via `_zeros`), discarding any block structure `B` might have had -- even
# when `B` was already a `DVector`/`DMatrix`. Our `ldiv!` methods below then
# have no choice but to wrap that plain array with `AutoBlocks()`, which
# picks a block size based on the number of processors (e.g. 683 for 6
# threads on a 4096-long vector) that's essentially never going to match
# `F.factors`' actual block size (e.g. 1024). That mismatch forces
# `maybe_copy_buffered` to silently re-block (copy!) the *entire* `L`/`U`
# factor matrices on every triangular solve, which for a large matrix costs
# far more than the solve itself. Overriding `ldiv` here lets us stage `B`
# into a `DVector`/`DMatrix` that already matches `F.factors`' blocking, so
# no re-blocking copy is ever needed.
function LinearAlgebra.ldiv(F::LU{T,<:DMatrix}, B::AbstractVecOrMat) where T
    LinearAlgebra.require_one_based_indexing(B)
    m, n = size(F)
    if m != size(B, 1)
        throw(DimensionMismatch("arguments must have the same number of rows"))
    end
    if m != n
        # Non-square (under/overdetermined) systems aren't handled by the
        # fast path below; fall back to the generic implementation.
        return invoke(LinearAlgebra.ldiv, Tuple{Factorization,AbstractVecOrMat}, F, B)
    end

    TFB = typeof(oneunit(eltype(B)) / oneunit(T))
    mb = F.factors.partitioning.blocksize[1]

    BB = if B isa AbstractVector
        zeros(Blocks(mb), TFB, n)
    else
        zeros(Blocks(mb, mb), TFB, n, size(B,2))
    end
    copyto!(BB, B)

    FF = TFB === T ? F : LinearAlgebra.LU(convert(AbstractArray{TFB}, F.factors), F.ipiv, F.info)
    LinearAlgebra.ldiv!(FF, BB)
    return BB
end

function LinearAlgebra.ldiv!(A::LU{<:Any,<:DMatrix}, B::AbstractVecOrMat)
    LinearAlgebra._apply_ipiv_rows!(A, B)
    LinearAlgebra.ldiv!(UnitLowerTriangular(A.factors), B)
    LinearAlgebra.ldiv!(UpperTriangular(A.factors), B)
    return B
end

# The generic (Base) `_apply_ipiv_rows!` swaps rows one at a time via scalar
# `getindex`/`setindex!`, which for a `DVecOrMat` means thousands of
# individual, separately-scheduled Dagger operations for even
# moderately-sized systems -- each of these swaps costs far more in
# scheduling overhead than the actual data movement. Since `A.ipiv` is
# already block-partitioned the same way as `A.factors`' rows, we can apply
# the whole permutation with one task per (source block, destination block)
# pair instead, reusing the same `swaprows_trail!` kernel that `lu!` uses
# internally to permute trailing columns.
function LinearAlgebra._apply_ipiv_rows!(A::LU{<:Any,<:DMatrix}, B::AbstractVecOrMat)
    mb = A.factors.partitioning.blocksize[1]

    dB = B isa DVecOrMat ? B : (B isa AbstractMatrix ? view(B, A.factors.partitioning) : view(B, AutoBlocks()))

    if isa(B, AbstractVector)
        Dagger.maybe_copy_buffered(dB => Blocks(mb)) do dB
            _dagger_apply_ipiv_rows!(A.ipiv, dB, mb)
        end
    else
        nb_col = dB.partitioning.blocksize[2]
        Dagger.maybe_copy_buffered(dB => Blocks(mb, nb_col)) do dB
            _dagger_apply_ipiv_rows!(A.ipiv, dB, mb)
        end
    end

    return B
end
function _dagger_apply_ipiv_rows!(ipiv::DVector, B::DVector, mb::Int)
    ipivc = ipiv.chunks
    Bc = B.chunks
    mt = length(Bc)
    Dagger.spawn_datadeps() do
        for k in 1:length(ipivc)
            for i in k:mt
                Dagger.@spawn swaprows_trail!(InOut(Bc[k]), InOut(Bc[i]), In(ipivc[k]), i, mb)
            end
        end
    end
    return B
end
function _dagger_apply_ipiv_rows!(ipiv::DVector, B::DMatrix, mb::Int)
    ipivc = ipiv.chunks
    Bc = B.chunks
    mt, nt = size(Bc)
    Dagger.spawn_datadeps() do
        for k in 1:length(ipivc)
            for i in k:mt
                for j in 1:nt
                    Dagger.@spawn swaprows_trail!(InOut(Bc[k,j]), InOut(Bc[i,j]), In(ipivc[k]), i, mb)
                end
            end
        end
    end
    return B
end

function LinearAlgebra.ldiv!(A::Union{LowerTriangular{<:Any,<:DMatrix},UnitLowerTriangular{<:Any,<:DMatrix},UpperTriangular{<:Any,<:DMatrix},UnitUpperTriangular{<:Any,<:DMatrix}}, B::AbstractVecOrMat)
    alpha = one(eltype(A))
    trans = 'N'
    diag = isa(A, UnitUpperTriangular) || isa(A, UnitLowerTriangular) ? 'U' : 'N'

    if isa(A, UpperTriangular) || isa(A, UnitUpperTriangular)
        uplo = 'U'
    elseif isa(A, LowerTriangular) || isa(A, UnitLowerTriangular)
        uplo = 'L'
    end

    dB = B isa DVecOrMat ? B : (B isa AbstractMatrix ? view(B, A.data.partitioning) : view(B, AutoBlocks()))

    parent_A = parent(A)
    if isa(B, AbstractVector)
        min_bsa = min(min(parent_A.partitioning.blocksize...), dB.partitioning.blocksize[1])
        Dagger.maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB=>Blocks(min_bsa)) do parent_A, dB
            Dagger.trsv!(uplo, trans, diag, alpha, parent_A, dB)
        end
    elseif isa(B, AbstractMatrix)
        min_bsa = min(parent_A.partitioning.blocksize...)
        Dagger.maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB=>Blocks(min_bsa, min_bsa)) do parent_A, dB
            Dagger.trsm!('L', uplo, trans, diag, alpha, parent_A, dB)
        end
    end
    # `ldiv!` returns its solved argument. The solve above wrote into `B`
    # (through `dB`), but the `maybe_copy_buffered` block evaluates to the
    # kernel's return value (`nothing`), so it must not be the result.
    return B
end

function LinearAlgebra.ldiv!(Y::DArray, A::DMatrix, B::DArray)
    LinearAlgebra.ldiv!(A, copyto!(Y, B))
end

function LinearAlgebra.ldiv!(A::DMatrix, B::DArray)
    F = LinearAlgebra.lu(A)
    LinearAlgebra.ldiv!(F, B)
    unsafe_free!(F.factors)
    unsafe_free!(F.ipiv)
    return B
end

function LinearAlgebra.ldiv!(C::DVecOrMat, A::Union{LowerTriangular{<:Any,<:DMatrix},UnitLowerTriangular{<:Any,<:DMatrix},UpperTriangular{<:Any,<:DMatrix},UnitUpperTriangular{<:Any,<:DMatrix}}, B::DVecOrMat)
    LinearAlgebra.ldiv!(A, copyto!(C, B))
end

function LinearAlgebra.ldiv!(C::Cholesky{T,<:DMatrix}, B::DVecOrMat) where T
    # Solve directly with C.factors and the trans parameter to avoid
    # C.L / C.U which use copy(adjoint(factors)) — that creates a DMatrix
    # with inconsistent block metadata vs chunk layout, breaking darray_copyto!.
    factors = C.factors
    alpha = one(T)
    iscomplex = T <: Complex
    trans = iscomplex ? 'C' : 'T'  # conjugate transpose for complex, plain transpose for real

    parent_A = factors
    dB = B isa DVecOrMat ? B : (B isa AbstractMatrix ? view(B, factors.partitioning) : view(B, AutoBlocks()))
    min_bsa = min(parent_A.partitioning.blocksize...)
    partB = Blocks(ntuple(_->min_bsa, ndims(B))...)

    if B isa DVector
        if C.uplo == 'U'
            # A = U'U → solve U'y = B, then Ux = y
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsv!('U', trans, 'N', alpha, pA, pB)
            end
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsv!('U', 'N', 'N', alpha, pA, pB)
            end
        else
            # A = LL' → solve Ly = B, then L'x = y
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsv!('L', 'N', 'N', alpha, pA, pB)
            end
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsv!('L', trans, 'N', alpha, pA, pB)
            end
        end
    else
        if C.uplo == 'U'
            # A = U'U → solve U'y = B, then Ux = y
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsm!('L', 'U', trans, 'N', alpha, pA, pB)
            end
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsm!('L', 'U', 'N', 'N', alpha, pA, pB)
            end
        else
            # A = LL' → solve Ly = B, then L'x = y
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsm!('L', 'L', 'N', 'N', alpha, pA, pB)
            end
            maybe_copy_buffered(parent_A => Blocks(min_bsa, min_bsa), dB => partB) do pA, pB
                Dagger.trsm!('L', 'L', trans, 'N', alpha, pA, pB)
            end
        end
    end

    return B
end
