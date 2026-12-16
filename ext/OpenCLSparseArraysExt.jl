module OpenCLSparseArraysExt

# Sparse DArray support for OpenCL via DeviceSparseMatrixCSC (no vendor sparse
# library). SpGEMM/SpMV fall back to host SparseArrays.

import Dagger
import Dagger: CLArrayDeviceProc
import OpenCL
import Adapt
import SparseArrays
import SparseArrays: SparseMatrixCSC, SparseVector
import LinearAlgebra
import OpenCL: CLArray

const CPUProc = Union{Dagger.OSProc,Dagger.ThreadProc}

# Do not densify via Adapt (generic `adapt(CLArray, SparseMatrixCSC)` would).
Adapt.adapt_structure(::Type{<:CLArray}, S::SparseMatrixCSC) =
    Dagger.device_sparse_from_host(CLArray, S)

_empty_device_sparse(::Type{T}, dims::Dims{2}) where T =
    Dagger.device_sparse_from_host(CLArray, SparseArrays.spzeros(T, dims...))
_empty_device_sparse(::Type{T}, dims::Dims{1}) where T =
    # Store 1-D sparse as a 1-column DeviceSparseMatrixCSC
    Dagger.device_sparse_from_host(CLArray, SparseMatrixCSC(SparseArrays.spzeros(T, dims...)))

Dagger.allocate_sparse_zeros(::CLArrayDeviceProc, ::Type{T}, dims::Dims{2}) where T =
    _empty_device_sparse(T, dims)
Dagger.allocate_sparse_zeros(::CLArrayDeviceProc, ::Type{T}, dims::Dims{1}) where T =
    SparseArrays.spzeros(T, dims...)  # vectors stay host CSC; wrap still applies
Dagger.allocate_sparse_rand(::CLArrayDeviceProc, ::Type{T}, dims::Dims{2}, sparsity::AbstractFloat) where T =
    Dagger.device_sparse_from_host(CLArray, SparseArrays.sprand(T, dims..., sparsity))
Dagger.allocate_sparse_rand(::CLArrayDeviceProc, ::Type{T}, dims::Dims{1}, sparsity::AbstractFloat) where T =
    SparseArrays.sprand(T, dims..., sparsity)

function Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::SparseMatrixCSC)
    Dagger.with_context(to_proc) do
        return Dagger.DSparseArray(Dagger.device_sparse_from_host(CLArray, x))
    end
end
function Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::SparseVector)
    # Keep SparseVector on host (wrapped); OpenCL SpMV host-falls-back anyway.
    return Dagger.DSparseArray(copy(x))
end

# A `DSparseArray`'s storage, converted for the host or for this device. The
# storage is not always sparse: a mixed sparse/dense tile product written into
# a sparse-tiled output stores its dense result (see
# `generic_tile_matmatmul!`), so a dense device array must move as a dense
# array. `SparseMatrixCSC` of one is scalar indexing.
_host_storage(mat::Dagger.DeviceSparseMatrixCSC) = SparseMatrixCSC(mat)
_host_storage(mat::CLArray) = Array(mat)
_host_storage(mat) = copy(mat)
_device_storage(mat::SparseMatrixCSC) = Dagger.device_sparse_from_host(CLArray, mat)
_device_storage(mat::Array) = CLArray(mat)
_device_storage(mat) = Dagger.device_sparse_from_host(CLArray, SparseMatrixCSC(mat))

function Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::Dagger.DSparseArray)
    Dagger.with_context(to_proc) do
        return Dagger.DSparseArray(_device_storage(x.mat))
    end
end
function Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CPUProc, x::Dagger.DSparseArray)
    Dagger.with_context(from_proc) do
        OpenCL.cl.finish(OpenCL.cl.queue())
        return Dagger.DSparseArray(_host_storage(x.mat))
    end
end
function Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CLArrayDeviceProc, x::Dagger.DSparseArray)
    if from_proc == to_proc
        return x
    end
    # Stage through the host: read on the source device, upload on the target.
    host = Dagger.with_context(from_proc) do
        OpenCL.cl.finish(OpenCL.cl.queue())
        return _host_storage(x.mat)
    end
    Dagger.with_context(to_proc) do
        return Dagger.DSparseArray(_device_storage(host))
    end
end

end # module OpenCLSparseArraysExt
