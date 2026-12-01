# Julia 1.9/1.10 do not accept `allowsingular` in generic_lufact!.
# Keep finite-input and unpivoted-zero checks while matching the newer API.
function _lu_generic_lufact!(A, pivot; check::Bool=true, allowsingular::Bool=false)
    @static if VERSION < v"1.11"
        check && LinearAlgebra.LAPACK.chkfinite(A)
        factorization = LinearAlgebra.generic_lufact!(A, pivot; check=false)
        if check && (pivot isa LinearAlgebra.NoPivot || !allowsingular)
            LinearAlgebra.checknonsingular(factorization.info, pivot)
        end
        return factorization
    else
        return LinearAlgebra.generic_lufact!(A, pivot; check=check, allowsingular=allowsingular)
    end
end

# This check has the same success/error convention on every supported Julia.
function _lu_check_success(info, allowsingular)
    info < 0 && throw(LinearAlgebra.ZeroPivotException(-info))
    !allowsingular && info > 0 && throw(LinearAlgebra.SingularException(info))
    return nothing
end

LinearAlgebra.lu(A::DMatrix{T}, pivot::Union{LinearAlgebra.RowMaximum,LinearAlgebra.NoPivot} = LinearAlgebra.RowMaximum(); check::Bool=true, allowsingular::Bool=false) where {T<:LinearAlgebra.BlasFloat} = LinearAlgebra.lu(A, pivot; check=check, allowsingular=allowsingular)

LinearAlgebra.lu!(A::DMatrix{T}, pivot::Union{LinearAlgebra.RowMaximum,LinearAlgebra.NoPivot} = LinearAlgebra.RowMaximum(); check::Bool=true, allowsingular::Bool=false) where {T<:LinearAlgebra.BlasFloat} = LinearAlgebra.lu(A, pivot; check=check, allowsingular=allowsingular)

function LinearAlgebra.lu(A::DMatrix{T}, ::LinearAlgebra.NoPivot; check::Bool = true, allowsingular::Bool = false) where {T<:LinearAlgebra.BlasFloat}
    A_copy = LinearAlgebra._lucopy(A, LinearAlgebra.lutype(T))
    return LinearAlgebra.lu!(A_copy, LinearAlgebra.NoPivot(); check=check, allowsingular=allowsingular)
end
function LinearAlgebra.lu!(A::DMatrix{T}, ::LinearAlgebra.NoPivot; check::Bool = true, allowsingular::Bool = false) where {T<:LinearAlgebra.BlasFloat}
  
    check && LinearAlgebra.LAPACK.chkfinite(A)

    zone = one(T)
    mzone = -one(T)

    mb, nb = A.partitioning.blocksize

    if mb != nb 
        mb = nb = min(mb, nb)
        factorization = maybe_copy_buffered(A => Blocks(nb, nb)) do buffer
            LinearAlgebra.lu!(buffer, LinearAlgebra.NoPivot(); check=check, allowsingular=allowsingular)
        end
        return LinearAlgebra.LU{T,DMatrix{T},DVector{Int}}(A, factorization.ipiv, factorization.info)
    end

    Ac = A.chunks
    mt, nt = size(Ac)

    info = 0

    Dagger.spawn_datadeps() do
        for k in range(1, min(mt, nt))
            Dagger.@spawn _lu_generic_lufact!(InOut(Ac[k, k]), LinearAlgebra.NoPivot(); check=check, allowsingular=allowsingular)
            for m in range(k+1, mt)
                Dagger.@spawn BLAS.trsm!('R', 'U', 'N', 'N', zone, In(Ac[k, k]), InOut(Ac[m, k]))
            end
            for n in range(k+1, nt)
                Dagger.@spawn BLAS.trsm!('L', 'L', 'N', 'U', zone, In(Ac[k, k]), InOut(Ac[k, n]))
                for m in range(k+1, mt)
                    Dagger.@spawn BLAS.gemm!('N', 'N', mzone, In(Ac[m, k]), In(Ac[k, n]), zone, InOut(Ac[m, n]))
                end
            end
        end
    end

    ipiv = DVector([i for i in 1:min(size(A)...)])

    check && _lu_check_success(info, allowsingular)

    return LinearAlgebra.LU{T,DMatrix{T},DVector{Int}}(A, ipiv, info)
end

function searchmax_pivot!(piv_idx::AbstractVector{Int}, piv_val::AbstractVector{T}, A::AbstractMatrix{T}, offset::Int=0) where T
    max_idx = LinearAlgebra.BLAS.iamax(A[:])
    piv_idx[1] = offset+max_idx
    piv_val[1] = A[max_idx]
end

function update_ipiv!(ipivl::AbstractVector{Int}, info::Ref{Int}, piv_idx::AbstractVector{Int}, piv_val::AbstractVector{T}, k::Int, nb::Int, p::Int=1) where T
    max_piv_idx = LinearAlgebra.BLAS.iamax(piv_val)
    max_piv_val = piv_val[max_piv_idx]
    if iszero(max_piv_val) && info[] == 0
        info[] = (k-1)*nb + p
    end
    ipivl[1] = (max_piv_idx+k-2)*nb + piv_idx[max_piv_idx]
end

function swaprows_panel!(A::AbstractMatrix{T}, M::AbstractMatrix{T}, ipivl::AbstractVector{Int}, m::Int, p::Int, nb::Int) where T
    q = div(ipivl[1]-1,nb) + 1
    r = (ipivl[1]-1)%nb+1
    if m == q
        A[p,:], M[r,:] = M[r,:], A[p,:]
    end
end

function update_panel!(M::AbstractMatrix{T}, A::AbstractMatrix{T}, p::Int) where T
    Acinv = one(T) / A[p,p]
    LinearAlgebra.BLAS.scal!(Acinv, view(M, :, p))
    LinearAlgebra.BLAS.ger!(-one(T), view(M, :, p), conj.(view(A, p, p+1:size(A,2))), view(M, :, p+1:size(M,2)))
end

function swaprows_trail!(A::AbstractMatrix{T}, M::AbstractMatrix{T}, ipiv::AbstractVector{Int}, m::Int, nb::Int) where T
    for p in eachindex(ipiv)
        q = div(ipiv[p]-1,nb) + 1
        r = (ipiv[p]-1)%nb+1
        if m == q
            A[p,:], M[r,:] = M[r,:], A[p,:]
        end
    end
end

function LinearAlgebra.lu(A::DMatrix{T}, ::LinearAlgebra.RowMaximum; check::Bool = true, allowsingular::Bool = false) where {T<:LinearAlgebra.BlasFloat}
    A_copy = LinearAlgebra._lucopy(A, LinearAlgebra.lutype(T))
    return LinearAlgebra.lu!(A_copy, LinearAlgebra.RowMaximum(); check=check, allowsingular=allowsingular)
end
function LinearAlgebra.lu!(A::DMatrix{T}, ::LinearAlgebra.RowMaximum; check::Bool = true, allowsingular::Bool = false) where {T<:LinearAlgebra.BlasFloat}
    
    check && LinearAlgebra.LAPACK.chkfinite(A)

    zone = one(T)
    mzone = -one(T)

    mb, nb = A.partitioning.blocksize

    if mb != nb 
        mb = nb = min(mb, nb)
        factorization = maybe_copy_buffered(A => Blocks(nb, nb)) do buffer
            LinearAlgebra.lu!(buffer, LinearAlgebra.RowMaximum(); check=check, allowsingular=allowsingular)
        end
        return LinearAlgebra.LU{T,DMatrix{T},DVector{Int}}(A, factorization.ipiv, factorization.info)
    end

    Ac = A.chunks
    mt, nt = size(Ac)
    m,  n  = size(A)

    ipiv = DVector(collect(1:min(m, n)), Blocks(nb))
    ipivc = ipiv.chunks

    info = Ref(0)

    max_piv_idx = zeros(Int,mt)
    max_piv_val = zeros(T, mt)

    Dagger.spawn_datadeps() do
        for k in 1:min(mt, nt)
            for p in 1:min(nb, m-(k-1)*nb, n-(k-1)*nb)
                Dagger.@spawn searchmax_pivot!(Out(view(max_piv_idx, k:k)), Out(view(max_piv_val, k:k)), In(view(Ac[k,k],p:min(nb,m-(k-1)*nb),p:p)), p-1)
                for i in k+1:mt
                    Dagger.@spawn searchmax_pivot!(Out(view(max_piv_idx, i:i)), Out(view(max_piv_val, i:i)), In(view(Ac[i,k],:,p:p)))
                end
                Dagger.@spawn update_ipiv!(InOut(view(ipivc[k],p:p)), InOut(info), In(view(max_piv_idx, k:mt)), In(view(max_piv_val, k:mt)), k, nb, p)
                for i in k:mt
                    Dagger.@spawn swaprows_panel!(InOut(Ac[k, k]), InOut(Ac[i, k]), In(view(ipivc[k],p:p)), i, p, nb)
                end
                Dagger.@spawn update_panel!(InOut(view(Ac[k,k],p+1:min(nb,m-(k-1)*nb),:)), In(Ac[k,k]), p)
                for i in k+1:mt
                    Dagger.@spawn update_panel!(InOut(Ac[i, k]), In(Ac[k,k]), p)
                end
            end
            for j in Iterators.flatten((1:k-1, k+1:nt))
                for i in k:mt
                    Dagger.@spawn swaprows_trail!(InOut(Ac[k, j]), InOut(Ac[i, j]), In(ipivc[k]), i, mb)
                end
            end
            for j in k+1:nt
                Dagger.@spawn BLAS.trsm!('L', 'L', 'N', 'U', zone, In(Ac[k, k]), InOut(Ac[k, j]))
                for i in k+1:mt
                    Dagger.@spawn BLAS.gemm!('N', 'N', mzone, In(Ac[i, k]), In(Ac[k, j]), zone, InOut(Ac[i, j]))
                end
            end
        end
    end

    check && _lu_check_success(info[], allowsingular)

    return LinearAlgebra.LU{T,DMatrix{T},DVector{Int}}(A, ipiv, info[])
end
