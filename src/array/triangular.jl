export LowerTriangular, UpperTriangular, tril, triu, tril!, triu!

function _GenericTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, eltype::Type, wrap, dims)
    @assert dims[1] == dims[2] "matrix is not square: dimensions are $dims (try using trapezoidal)"
    d = ArrayDomain(map(x->1:x, dims))
    dc = partition(p, d)
    if f isa UndefInitializer
        f = (eltype, x...) -> Array{eltype}(undef, x...)
    end
    diag = [(i,i) for i in 1:min(size(d)...)]
    thunks = []
    alloc(sz) = f(eltype, sz)
    transform = (wrap == LowerTriangular) ? tril! : triu!
    compar = (wrap == LowerTriangular) ? (>) : (<)
    for c in dc
        sz = size(c)
        if any(x -> x[1] in c.indexes[1] && x[2] in c.indexes[2], diag)
            push!(thunks, _DiagBuild(c.indexes, alloc(sz), diag, transform))
        else
            if compar(first(c.indexes[1]), first(c.indexes[2]))
                push!(thunks, Dagger.@spawn alloc(sz))
            else
                push!(thunks, Dagger.@spawn zeros(eltype, sz))
            end
        end
    end
    thunks = reshape(thunks, size(dc))
    return wrap(Dagger.DArray(eltype, d, dc, thunks, p))
end

"""
    LowerTriangular(f, p::Blocks{2}, [T,] m, n)
    LowerTriangular(f, p::Blocks{2}, [T,] (m, n))

Allocate a square tiled backing matrix and wrap it with LinearAlgebra's lower
triangular view. `f` accepts `(T, dims::Tuple)`, or is `undef`; `T` defaults to
`Float64`. Entries above the main diagonal are initialized to zero. The two
dimensions must be equal. `parent` returns the backing `DArray`.
"""
LinearAlgebra.LowerTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, dims::Integer...) = _GenericTriangular(f, p, Float64, LowerTriangular, dims)
LinearAlgebra.LowerTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, dims::Tuple) = _GenericTriangular(f, p, Float64, LowerTriangular, dims)
LinearAlgebra.LowerTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, eltype::Type, dims::Integer...) = _GenericTriangular(f, p, eltype, LowerTriangular, dims)
LinearAlgebra.LowerTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, eltype::Type, dims::Tuple) = _GenericTriangular(f, p, eltype, LowerTriangular, dims)

"""
    UpperTriangular(f, p::Blocks{2}, [T,] m, n)
    UpperTriangular(f, p::Blocks{2}, [T,] (m, n))

Allocate a square tiled backing matrix and wrap it with LinearAlgebra's upper
triangular view. `f` accepts `(T, dims::Tuple)`, or is `undef`; `T` defaults to
`Float64`. Entries below the main diagonal are initialized to zero. The two
dimensions must be equal. `parent` returns the backing `DArray`.
"""
LinearAlgebra.UpperTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, dims::Integer...) = _GenericTriangular(f, p, Float64, UpperTriangular, dims)
LinearAlgebra.UpperTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, dims::Tuple) = _GenericTriangular(f, p, Float64, UpperTriangular, dims)
LinearAlgebra.UpperTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, eltype::Type, dims::Integer...) = _GenericTriangular(f, p, eltype, UpperTriangular, dims)
LinearAlgebra.UpperTriangular(f::Union{Function, UndefInitializer}, p::Blocks{2}, eltype::Type, dims::Tuple) = _GenericTriangular(f, p, eltype, UpperTriangular, dims)

function _GenericTri!(A::Dagger.DArray{T, 2}, wrap) where {T}
    LinearAlgebra.checksquare(A)
    d = A.domain
    dc = A.subdomains
    Ac = A.chunks
    diag = [(i,i) for i in 1:min(size(d)...)]
    compar = (wrap == tril!) ? (>) : (<)
    for ind in CartesianIndices(dc)
        sz = size(dc[ind])
        if any(x -> x[1] in dc[ind].indexes[1] && x[2] in dc[ind].indexes[2], diag)
            Ac[ind] = _DiagBuild(dc[ind].indexes, fetch(Ac[ind]), diag, wrap)
        else
            if compar(first(dc[ind].indexes[2]), first(dc[ind].indexes[1]))
                Ac[ind] = Dagger.@spawn zeros(T, sz)
            end
        end
    end
    return A
end

"""
    triu!(A::DMatrix) -> A

Zero the entries below the main diagonal of tiled `A`, replacing or modifying
its tiles, and return `A`. Rectangular inputs use [`trau!`](@ref).
"""
function LinearAlgebra.triu!(A::Dagger.DArray{T,2}) where {T}
    if size(A, 1) != size(A, 2)
        trau!(A)
    else    
        _GenericTri!(A, triu!)
    end
end
"""
    triu(A::DMatrix) -> DMatrix

Return a copied tiled matrix with entries below the main diagonal zeroed.
"""
LinearAlgebra.triu(A::Dagger.DArray{T,2}) where {T} = triu!(copy(A))

"""
    tril!(A::DMatrix) -> A

Zero the entries above the main diagonal of tiled `A`, replacing or modifying
its tiles, and return `A`. Rectangular inputs use [`tral!`](@ref).
"""
function LinearAlgebra.tril!(A::Dagger.DArray{T,2}) where {T}
    if size(A, 1) != size(A, 2)
        tral!(A)
    else
        _GenericTri!(A, tril!)
    end
end
"""
    tril(A::DMatrix) -> DMatrix

Return a copied tiled matrix with entries above the main diagonal zeroed.
"""
LinearAlgebra.tril(A::Dagger.DArray{T,2}) where {T} = tril!(copy(A))

#TODO: matmul




