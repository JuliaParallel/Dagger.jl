"""
    tile_precision(A, global_norm, scalar_factor, tolerance)
    
it receives tile and it compute required precision per tile

### Input
- `A` -- tile of size m x n 
- `global_norm` -- global norm of the whole matrix
- `scalar_factor` -- scale tile by this value which is the number of tiles
- `tolerance` -- user defined tolerance as required aby the application

### Output
The required precision of the tile

"""
function tile_precision(A, global_norm, scalar_factor, tolerance)

    tile_sqr = mapreduce(LinearAlgebra.norm_sqr, +, A)

    tile_norm = sqrt(tile_sqr)

    decision_hp = tile_norm * scalar_factor / global_norm < tolerance / eps(Float16)
    decision_sp = tile_norm * scalar_factor / global_norm < tolerance / eps(Float32)

    #We are planning in near future to support fp8  E4M3 and E5M2 
    #decision_fp8 = tile_norm * scalar_factor / global_norm < tolerance / 0.0625
    #if decision_fp8
    #    return Float8
    if decision_hp
        return eltype(A) <: Complex ? Complex{Float16} : Float16
    elseif decision_sp
        return eltype(A) <: Complex ? ComplexF32 : Float32
    else
        return eltype(A) <: Complex ? ComplexF64 : Float64
    end
end

"""
    adapt_precision(A, tolerance)

Return a host matrix of precision types, one per tile of `A`. For a triangular
`DArray`, return the corresponding triangular wrapper and inspect only its
stored triangle. Diagonal tiles of a full matrix retain its element type.
The selection uses each tile's norm relative to the whole matrix and the
requested real tolerance; the input tiles are not converted. Complex tiles select
complex precisions with Float16, Float32 or Float64 components, preserving their
imaginary parts. This local norm heuristic is not an end-to-end factorization
error guarantee.
"""
adapt_precision(A::UpperTriangular{T,<:DArray{T,2}}, tolerance::Real) where {T} =
    _adapt_precision(parent(A), UpperTriangular, tolerance)
adapt_precision(A::LowerTriangular{T,<:DArray{T,2}}, tolerance::Real) where {T} =
    _adapt_precision(parent(A), LowerTriangular, tolerance)
adapt_precision(A::DArray{T,2}, tolerance::Real) where {T} =
    _adapt_precision(A, identity, tolerance)

# Wrap a resolved tile inside its task, rather than wrapping its DTask input.
wrapped_tile_precision(wrapper, tile, args...) = tile_precision(wrapper(tile), args...)
function _adapt_precision(A::DArray{T,2}, wrapper, tolerance) where {T}
    Ac = A.chunks
    mt, nt = size(Ac)
    global_norm = LinearAlgebra.norm2(wrapper(A))
    MP = fill(T, mt, nt)
    pending = Tuple{Int,Int,DTask}[]
    for n in 1:nt, m in 1:mt
        if wrapper === identity
            m == n && continue
        elseif wrapper === LowerTriangular
            m < n && continue
        else
            m > n && continue
        end
        task = if m == n
            Dagger.@spawn wrapped_tile_precision(wrapper, Ac[m,n], global_norm,
                                                 max(mt,nt), tolerance)
        else
            Dagger.@spawn tile_precision(Ac[m,n], global_norm, max(mt,nt), tolerance)
        end
        push!(pending, (m,n,task))
    end
    for (m,n,task) in pending
        MP[m,n] = fetch(task)
    end
    return wrapper(MP)
end


function tile_precision_and_convert(A, MP, global_norm, scalar_factor, tolerance)

    tile_sqr = mapreduce(LinearAlgebra.norm_sqr, +, A)

    tile_norm = sqrt(tile_sqr)

    decision_hp = tile_norm * scalar_factor / global_norm < tolerance / eps(Float16)
    decision_sp = tile_norm * scalar_factor / global_norm < tolerance / eps(Float32)

    #We are planning in near future to support fp8  E4M3 and E5M2 
    #decision_fp8 = tile_norm * scalar_factor / global_norm < tolerance / 0.0625
    #if decision_fp8
    #    return Float8
    if decision_hp
        return Float16
    elseif decision_sp
        return Float32
    else
        return Float64
    end
end


function adapt_precision_and_convert(A::DArray{T,2}, tolerance::T) where {T}

    Ac = parent(A).chunks
    mt, nt = size(Ac)

    global_norm = LinearAlgebra.norm2(A)

    MP = fill(T, mt, nt)
    DMP = view(MP, Blocks(1, 1))
    MPc = DMP.chunks


    for m in range(1, mt)
        for n in range(1, nt)
                Dagger.@spawn tile_precision(
                    InOut(Ac[m, n]),
                    Out(MPc[m, n]),
                    global_norm, 
                    max(mt, nt), 
                    tolerance)
        end
    end

    return collect(DMP)
end
