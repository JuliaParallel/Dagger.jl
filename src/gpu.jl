export CuArrayDeviceProc, ROCArrayDeviceProc, oneArrayDeviceProc, MtlArrayDeviceProc, CLArrayDeviceProc

const CPUProc = Union{OSProc, ThreadProc}

"""
    host_function(f) -> Function

The host (CPU) function that `f` replaced, when moving a task to a GPU swapped a
host function for a vendor one (e.g. `LinearAlgebra.BLAS.gemm!` becomes cuBLAS's
`gemm!`; see the BLAS/LAPACK `move` methods in the GPU extensions), or `f`
itself otherwise. Used to re-run a task's work on the host, as the Enzyme
reverse pass does.
"""
host_function(f) = f

"""
    Kernel{F}

A type that wraps a KernelAbstractions kernel function. Can be passed to
`Dagger.@spawn` to launch a kernel on a GPU. Synchronization is handled
automatically, but you can also call `Dagger.gpu_synchronize()` to synchronize
kernels manually.
"""
struct Kernel{F} end

Kernel(f) = Kernel{f}()

function (::Kernel{F})(args...; ndrange) where F
    @nospecialize args
    dev = gpu_kernel_backend()
    kern = F(dev)
    kern(args...; ndrange)
end

"""
    gpu_kernel_lock(f, proc::Processor)

Run `f()` while holding whatever lock `proc`'s backend needs around a native
GPU call (kernel launch, buffer copy, ...). Defaults to no locking; backends
whose native calls aren't safe under concurrent use from multiple Julia
threads override this for their processor type. Used at call sites (like
`multi_span_copy!`) that can run from inside a task the backend has chosen not
to cover with a broader lock -- e.g. because that task can block for a long
time on non-GPU work first, and a broad lock would risk deadlocking against
another local task that needs it to produce the data being waited on.
"""
gpu_kernel_lock(f, ::Processor) = f()

macro gpuproc(PROC, T)
    PROC = esc(PROC)
    T = esc(T)
    quote
        # Assume that we can run anything
        Dagger.iscompatible_func(proc::$PROC, opts, f) = true
        Dagger.iscompatible_arg(proc::$PROC, opts, x) = true

        # CPUs shouldn't process our array type
        Dagger.iscompatible_arg(proc::ThreadProc, opts, x::$T) = false
    end
end

# GPU processor types live in Dagger so a GPU extension and its GPU×SparseArrays
# companion can share them. Extension load order is unspecified, so the sparse
# side must not `get_extension` the dense side (lesson 17). Fields are only
# owner + device id — no CUDA.jl / AMDGPU.jl / … types — so the structs can be
# defined without those packages. Backend handles, contexts, and streams stay
# in the GPU extensions.

"""
    CuArrayDeviceProc <: Processor

A CUDA GPU, identified by owning worker and device handle.
"""
struct CuArrayDeviceProc <: Processor
    owner::Int
    device::Int
end
get_parent(proc::CuArrayDeviceProc) = OSProc(proc.owner)
root_worker_id(proc::CuArrayDeviceProc) = proc.owner
Base.show(io::IO, proc::CuArrayDeviceProc) =
    print(io, "CuArrayDeviceProc(worker $(proc.owner), device $(proc.device))")
short_name(proc::CuArrayDeviceProc) = "W: $(proc.owner), CUDA: $(proc.device)"

"""
    ROCArrayDeviceProc <: Processor

A ROCm GPU, identified by owning worker and device id.
"""
struct ROCArrayDeviceProc <: Processor
    owner::Int
    device_id::Int
end
get_parent(proc::ROCArrayDeviceProc) = OSProc(proc.owner)
root_worker_id(proc::ROCArrayDeviceProc) = proc.owner
Base.show(io::IO, proc::ROCArrayDeviceProc) =
    print(io, "ROCArrayDeviceProc(worker $(proc.owner), device $(proc.device_id))")
short_name(proc::ROCArrayDeviceProc) = "W: $(proc.owner), ROCm: $(proc.device_id)"

"""
    oneArrayDeviceProc <: Processor

An Intel GPU, identified by owning worker and device id.
"""
struct oneArrayDeviceProc <: Processor
    owner::Int
    device_id::Int
end
get_parent(proc::oneArrayDeviceProc) = OSProc(proc.owner)
root_worker_id(proc::oneArrayDeviceProc) = proc.owner
Base.show(io::IO, proc::oneArrayDeviceProc) =
    print(io, "oneArrayDeviceProc(worker $(proc.owner), device $(proc.device_id))")
short_name(proc::oneArrayDeviceProc) = "W: $(proc.owner), oneAPI: $(proc.device_id)"

"""
    MtlArrayDeviceProc <: Processor

A Metal GPU, identified by owning worker and device id.
"""
struct MtlArrayDeviceProc <: Processor
    owner::Int
    device_id::UInt64
end
get_parent(proc::MtlArrayDeviceProc) = OSProc(proc.owner)
root_worker_id(proc::MtlArrayDeviceProc) = proc.owner
Base.show(io::IO, proc::MtlArrayDeviceProc) =
    print(io, "MtlArrayDeviceProc(worker $(proc.owner), device $(proc.device_id))")
short_name(proc::MtlArrayDeviceProc) = "W: $(proc.owner), Metal: $(proc.device_id)"

"""
    CLArrayDeviceProc <: Processor

An OpenCL device, identified by owning worker and device index.
"""
struct CLArrayDeviceProc <: Processor
    owner::Int
    device::Int
end
get_parent(proc::CLArrayDeviceProc) = OSProc(proc.owner)
root_worker_id(proc::CLArrayDeviceProc) = proc.owner
Base.show(io::IO, proc::CLArrayDeviceProc) =
    print(io, "CLArrayDeviceProc(worker $(proc.owner), device $(proc.device))")
short_name(proc::CLArrayDeviceProc) = "W: $(proc.owner), CL: $(proc.device)"

"""
    gpu_processor(kind::Symbol)

Get the processor type for the given kind of GPU. Supported kinds are
`:CPU`, `:CUDA`, `:ROC`, `:oneAPI`, `:Metal`, and `:OpenCL`.
"""
gpu_processor(kind::Symbol) = gpu_processor(Val(kind))
gpu_processor(::Val{:CPU}) = ThreadProc

"""
    gpu_can_compute(kind::Symbol)

Check if the given kind of GPU is ready and usable. Supported kinds are
`:CPU`, `:CUDA`, `:ROC`, `:oneAPI`, `:Metal`, and `:OpenCL`.
"""
gpu_can_compute(kind::Symbol) = gpu_can_compute(Val(kind))
gpu_can_compute(::Val{:CPU}) = true
gpu_can_compute(::Val) = false

function gpu_with_device end

move_optimized(from_proc::Processor,
               to_proc::Processor,
               x) = nothing

"""
    gpu_kernel_backend()
    gpu_kernel_backend(proc::Processor)

Get the KernelAbstractions backend for the current processor.
"""
gpu_kernel_backend() = gpu_kernel_backend(task_processor())
gpu_kernel_backend(::ThreadProc) = KernelAbstractions.CPU()

"""
    gpu_synchronize(proc::Processor)

Synchronize all kernels launched by Dagger tasks on the given processor.
"""
gpu_synchronize(proc::Processor) = nothing

"""
    gpu_synchronize()

Synchronize all kernels launched by Dagger tasks in the current scope.
"""
function gpu_synchronize()
    for proc in Dagger.compatible_processors()
        gpu_synchronize(proc)
    end
end
"""
    gpu_synchronize(kind::Symbol)

Synchronize all kernels launched by Dagger tasks in the current scope for the
given processor kind. Alternatively, if `kind == :all`, synchronize all
kernels on all processors. Supported kinds are `:CPU`, `:CUDA`, `:ROC`,
`:oneAPI`, `:Metal`, and `:OpenCL`.
"""
function gpu_synchronize(kind::Symbol)
    if kind == :all
        for proc in Dagger.all_processors()
            gpu_synchronize(proc)
        end
    else
        gpu_synchronize(Val(kind))
    end
end
gpu_synchronize(::Val{:CPU}) = nothing

"""
    gpu_order_caller()

Order the calling task's own GPU queues after the GPU work that Dagger tasks
have already submitted on this process, without blocking the host.

GPU tasks return without waiting for their kernels. Backends whose queues are
per-task, and whose arrays do not record which queue last wrote them
(oneAPI.jl), need this before the caller touches device memory a Dagger task
wrote: otherwise the caller's next copy or kernel runs on its own queue,
concurrently with Dagger's. Called when a `spawn_datadeps` region returns,
and by `wait`/`fetch` of a `DTask`. Backends extend
`gpu_order_caller(::Val{kind})`.
"""
function gpu_order_caller()
    gpu_order_caller(Val(:CUDA))
    gpu_order_caller(Val(:ROC))
    gpu_order_caller(Val(:oneAPI))
    gpu_order_caller(Val(:Metal))
    gpu_order_caller(Val(:OpenCL))
    return
end
gpu_order_caller(::Val) = nothing

with_context!(proc::Processor) = nothing
with_context!(space::MemorySpace) = nothing

"""
    with_context(f, x)

Run `f()` with the GPU context associated with processor or memory space `x`
bound. GPU extensions override this for their types so that the previous
context is restored afterwards. The default binds via `with_context!` (a
no-op unless a backend has specialized it) and does not restore.

Combo extensions (e.g. CUDA×SparseArrays) must call this Dagger generic
rather than reaching into the corresponding GPU extension.
"""
function with_context(f, x)
    with_context!(x)
    return f()
end

# Backend kind for an array or memory space (`:CPU`, `:CUDA`, `:ROC`, …).
# GPU extensions override for their array / VRAM space types.
gpu_memory_kind(x) = :CPU
gpu_memory_kind(::MemorySpace) = :CPU

# Page-lock a host buffer for faster DtoH/HtoD (GPU extensions override per Val).
# Unpinning happens via the buffer's GC finalizer. Used by MPI and Distributed.
pin_buffer!(kind::Symbol, buf) = pin_buffer!(Val(kind), buf)
pin_buffer!(::Val, buf) = nothing

### Host staging buffer pools (per GPU backend kind)
# Staging device payloads through fresh pageable allocations is slow and
# GC-heavy; transfers reuse pooled host buffers that GPU extensions
# page-lock (pinned memory roughly doubles DtoH/HtoD bandwidth).
# Pools are keyed by `gpu_memory_kind` (`:CPU`/`:CUDA`/`:ROC`, …) so
# differently pinned buffers never share a free-list.
const STAGE_POOLS = LockedObject(Dict{Symbol, Dict{Int,Vector{Vector{UInt8}}}}())
const STAGE_POOL_MAX_BYTES = Ref(256 * 1024 * 1024)
const STAGE_POOL_BYTES = Threads.Atomic{Int}(0)

function stage_acquire!(kind::Symbol, nbytes::Integer)
    cls = nextpow(2, max(Int(nbytes), 4096))
    buf = lock(STAGE_POOLS) do pools
        pool = get!(Dict{Int,Vector{Vector{UInt8}}}, pools, kind)
        bufs = get(pool, cls, nothing)
        (bufs === nothing || isempty(bufs)) ? nothing : pop!(bufs)
    end
    if buf === nothing
        buf = Vector{UInt8}(undef, cls)
        pin_buffer!(kind, buf)
    else
        Threads.atomic_sub!(STAGE_POOL_BYTES, cls)
    end
    return buf
end
function stage_release!(kind::Symbol, buf::Vector{UInt8})
    cls = length(buf)
    if STAGE_POOL_BYTES[] + cls > STAGE_POOL_MAX_BYTES[]
        return # drop it; GC unpins via the registration finalizer
    end
    Threads.atomic_add!(STAGE_POOL_BYTES, cls)
    lock(STAGE_POOLS) do pools
        pool = get!(Dict{Int,Vector{Vector{UInt8}}}, pools, kind)
        push!(get!(Vector{Vector{UInt8}}, pool, cls), buf)
    end
    return
end

# Copy a dense device payload into a pooled host buffer; returns
# (host_view, buf, kind) — keep `buf` rooted while using the view, then release
function stage_to_host!(value::DenseArray{T}) where T
    kind = gpu_memory_kind(value)
    buf = stage_acquire!(kind, sizeof(value))
    host = unsafe_wrap(Array, Ptr{T}(pointer(buf)), size(value))
    with_context!(memory_space(value))
    copyto!(host, value)
    return host, buf, kind
end

# Owned host Array for DtoH (Distributed remotecall / return paths): pin then copy
function pinned_host_array(value::DenseArray{T}) where T
    kind = gpu_memory_kind(value)
    host = Array{T}(undef, size(value))
    pin_buffer!(kind, host)
    with_context!(memory_space(value))
    copyto!(host, value)
    return host
end

### Same-node device IPC
# When both endpoints are device memory on the same node, the payload can stay
# on-device: the sender stages into an IPC-exportable allocation and ships only
# a small handle; the receiver maps it and copies device-to-device.
# GPU extensions override eligibility and export/import. Transport of the
# handle (MPI P2P vs Distributed remotecall) is acceleration-specific.
# DAGGER_IPC=0 disables the path.
ipc_eligible(from_inner::MemorySpace, to_inner::MemorySpace) = false
# Space-only `ipc_eligible` is not enough: a GPU-scoped task (collect's MPI cat
# tree densifies every tile to `Array`) can return a host `Array` whose chunk
# is still stamped VRAM. `ipc_export` exists only for device arrays, so the
# payload type must be a GPU array too. SPMD-uniform — derived from chunktype.
ipc_type_eligible(::Type{T}) where T =
    T <: GPUArraysCore.AbstractGPUArray && isbitstype(eltype(T))
# Transfers smaller than this stay on the staged path (handle exchange and
# ack latency dominate below the crossover, ~128KiB on PCIe-attached GPUs)
const IPC_MIN_BYTES = Ref{Int}(128 * 1024)
# Export `value`: returns `(info, token)` where `info` is a small serializable
# description and `token` keeps the staging allocation alive until release
ipc_export(value) = error("No IPC export implementation for $(typeof(value))")
ipc_release!(token) = nothing
# Copy the exported data into `dest` (receiver side)
ipc_copyto!(dest, info) = error("No IPC import implementation for $(typeof(dest))")
# Materialize a fresh device array from the exported data (receiver side)
ipc_materialize(info) = error("No IPC materialize implementation for $(typeof(info))")

# MPI/GPU interop hooks. GPU package extensions (which cannot depend on MPI)
# specialize these per array/space type, and MPIExt refines `mpi_library_gpu_aware`.
# Declared in core so both extension families extend the same Dagger generics
# (and so GPU extensions load even when MPIExt isn't present).
#
# Can `value` be handed to MPI directly as a device buffer? (needs GPU-aware MPI)
mpi_device_direct(value) = false
# Make pending device work on `value`/`space` visible to the host/MPI
mpi_device_sync(value) = nothing
mpi_device_sync(space::MemorySpace) = nothing
# Remap rank-local memory space stamps to the owning rank so spans from
# different ranks never falsely alias. GPU extensions stamp their VRAM spaces.
mpi_remap_space(space::CPURAMMemorySpace, owner::Int) = CPURAMMemorySpace(owner)
mpi_remap_space(space::MemorySpace, owner::Int) =
    throw(ArgumentError("mpi_remap_space not defined for $(typeof(space)); backends must stamp the owning MPI rank"))
# Whether the loaded MPI library supports device buffers of `kind`. Only invoked
# under MPI acceleration; MPIExt provides the method (queries the MPI library).
function mpi_library_gpu_aware end

# Distributed: same node iff workers share a system_uuid (CUDAExt IPC gate)
same_node(::DistributedAcceleration, w1::Integer, w2::Integer) =
    system_uuid(Int(w1)) == system_uuid(Int(w2))

# Adapt RefValue
mutable struct GPURef{T,S<:MemorySpace} <: Ref{T}
    value::T
    space::S # This is ignored for aliasing
end
Base.getindex(x::GPURef) = x.value
Base.setindex!(x::GPURef, value) = x.value = value
# FIXME: Wire up with adapt
function aliasing(x::GPURef)
    addr = UInt(Base.pointer_from_objref(x) + fieldoffset(typeof(x), 1))
    ptr = RemotePtr{Cvoid}(addr, x.space)
    ainfo = ObjectAliasing(ptr, sizeof(x.value))
    return CombinedAliasing([ainfo])
end
memory_space(x::GPURef) = x.space
function read_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, from::GPURef, from_ptr::UInt64, n::UInt64)
    if from_ptr == UInt64(Base.pointer_from_objref(from) + fieldoffset(typeof(from), 1))
        unsafe_copyto!(pointer(copies, copies_offset), Ptr{UInt8}(from_ptr), n)
    else
        read_remainder!(copies, copies_offset, from[], from_ptr, n)
    end
end
function write_remainder!(copies::Vector{UInt8}, copies_offset::UInt64, to::GPURef, to_ptr::UInt64, n::UInt64)
    if to_ptr == UInt64(Base.pointer_from_objref(to) + fieldoffset(typeof(to), 1))
        unsafe_copyto!(Ptr{UInt8}(to_ptr), pointer(copies, copies_offset), n)
    else
        write_remainder!(copies, copies_offset, to[], to_ptr, n)
    end
end