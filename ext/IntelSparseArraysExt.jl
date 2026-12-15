module IntelSparseArraysExt

# Sparse DArray support for oneAPI via DeviceSparseMatrixCSC (no vendor sparse
# library assumed). SpGEMM/SpMV fall back to host SparseArrays.

import Dagger
import Dagger: oneArrayDeviceProc
import oneAPI
import Adapt
import SparseArrays
import SparseArrays: SparseMatrixCSC, SparseVector
import LinearAlgebra
import oneAPI: oneArray

const CPUProc = Union{Dagger.OSProc,Dagger.ThreadProc}

Adapt.adapt_structure(::Type{<:oneArray}, S::SparseMatrixCSC) =
    Dagger.device_sparse_from_host(oneArray, S)

Dagger.allocate_sparse_zeros(::oneArrayDeviceProc, ::Type{T}, dims::Dims{2}) where T =
    Dagger.device_sparse_from_host(oneArray, SparseArrays.spzeros(T, dims...))
Dagger.allocate_sparse_zeros(::oneArrayDeviceProc, ::Type{T}, dims::Dims{1}) where T =
    SparseArrays.spzeros(T, dims...)
Dagger.allocate_sparse_rand(::oneArrayDeviceProc, ::Type{T}, dims::Dims{2}, sparsity::AbstractFloat) where T =
    Dagger.device_sparse_from_host(oneArray, SparseArrays.sprand(T, dims..., sparsity))
Dagger.allocate_sparse_rand(::oneArrayDeviceProc, ::Type{T}, dims::Dims{1}, sparsity::AbstractFloat) where T =
    SparseArrays.sprand(T, dims..., sparsity)

function Dagger.move(from_proc::CPUProc, to_proc::oneArrayDeviceProc, x::SparseMatrixCSC)
    Dagger.with_context(to_proc) do
        return Dagger.DSparseArray(Dagger.device_sparse_from_host(oneArray, x))
    end
end
function Dagger.move(from_proc::CPUProc, to_proc::oneArrayDeviceProc, x::SparseVector)
    return Dagger.DSparseArray(copy(x))
end

# A `DSparseArray`'s storage, converted for the host or for this device. The
# storage is not always sparse: a mixed sparse/dense tile product written into
# a sparse-tiled output stores its dense result (see
# `generic_tile_matmatmul!`), so a dense device array must move as a dense
# array. `SparseMatrixCSC` of one is scalar indexing.
_host_storage(mat::Dagger.DeviceSparseMatrixCSC) = SparseMatrixCSC(mat)
_host_storage(mat::oneArray) = Array(mat)
_host_storage(mat) = copy(mat)
_device_storage(mat::SparseMatrixCSC) = Dagger.device_sparse_from_host(oneArray, mat)
_device_storage(mat::Array) = oneArray(mat)
_device_storage(mat) = Dagger.device_sparse_from_host(oneArray, SparseMatrixCSC(mat))

function Dagger.move(from_proc::CPUProc, to_proc::oneArrayDeviceProc, x::Dagger.DSparseArray)
    Dagger.with_context(to_proc) do
        return Dagger.DSparseArray(_device_storage(x.mat))
    end
end
function Dagger.move(from_proc::oneArrayDeviceProc, to_proc::CPUProc, x::Dagger.DSparseArray)
    Dagger.with_context(from_proc) do
        oneAPI.synchronize()
        return Dagger.DSparseArray(_host_storage(x.mat))
    end
end
function Dagger.move(from_proc::oneArrayDeviceProc, to_proc::oneArrayDeviceProc, x::Dagger.DSparseArray)
    if from_proc == to_proc
        return x
    end
    # Stage through the host: read on the source device, upload on the target.
    host = Dagger.with_context(from_proc) do
        oneAPI.synchronize()
        return _host_storage(x.mat)
    end
    Dagger.with_context(to_proc) do
        return Dagger.DSparseArray(_device_storage(host))
    end
end

end # module IntelSparseArraysExt
