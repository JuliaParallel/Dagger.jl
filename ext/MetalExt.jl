module MetalExt

export MtlArrayDeviceProc

import Dagger, MemPool
import Dagger: CPURAMMemorySpace, Chunk, unwrap, MtlArrayDeviceProc
import MemPool: DRef, poolget
import Dagger: myid, remotecall_fetch
import LinearAlgebra
using KernelAbstractions, Adapt

const CPUProc = Union{Dagger.OSProc,Dagger.ThreadProc}

if isdefined(Base, :get_extension)
    import Metal
else
    import ..Metal
end
import Metal: MtlArray, MetalBackend
# FIXME: import Metal: MTLBLAS, MTLSOLVER
# Metal <1.10 (ObjectiveC <6): concrete devices are `MTLDeviceInstance <: MTLDevice`.
# Metal ≥1.10: ObjectiveC's type model was reworked and `MTLDevice` is concrete.
const MtlDevice = if isdefined(Metal.MTL, :MTLDeviceInstance)
    Metal.MTL.MTLDeviceInstance
else
    Metal.MTL.MTLDevice
end
const MtlStream = Metal.MTL.MTLCommandQueue

# MtlArrayDeviceProc is defined in Dagger so MetalSparseArraysExt can dispatch
# on it without reaching into this extension (load order is unspecified).
Dagger.@gpuproc(MtlArrayDeviceProc, MtlArray)

"Represents the memory space of a single Metal GPU's VRAM."
struct MetalVRAMMemorySpace <: Dagger.MemorySpace
    owner::Int
    device_id::Int
end
Dagger.root_worker_id(space::MetalVRAMMemorySpace) = space.owner
function Dagger.memory_space(x::MtlArray)
    dev = Metal.device(x)
    device_id = _device_id(dev)
    return MetalVRAMMemorySpace(myid(), device_id)
end
_device_id(dev::MtlDevice) = findfirst(other_dev->other_dev === dev, Metal.devices())
function _mtl_addr(x::MtlArray)
    mtl_ptr = pointer(x)
    # Metal ≥1.10 defines `UInt(::MtlPtr)` as the GPU virtual address, which
    # `span_copy` uses via `UInt64(pointer(x))`. Metal <1.10 has no such method;
    # keep the historical CPU contents+offset derivation there.
    addr = if applicable(Base.UInt, mtl_ptr)
        UInt(mtl_ptr)
    else
        Metal.contents(mtl_ptr.buffer) + mtl_ptr.offset
    end
    return UInt64(addr)
end
function Dagger.aliasing(x::MtlArray{T}) where T
    space = Dagger.memory_space(x)
    S = typeof(space)
    rptr = Dagger.RemotePtr{Cvoid}(_mtl_addr(x), space)
    return Dagger.ContiguousAliasing(Dagger.MemorySpan{S}(rptr, sizeof(T)*length(x)))
end
# Views locate themselves from their parent's address, which must match the
# address the parent's own aliasing reports
Dagger.data_address(x::MtlArray) = _mtl_addr(x)

# MPI (SPMD) integration: stamp owning rank on VRAM spaces
Dagger.mpi_remap_space(space::MetalVRAMMemorySpace, owner::Int) =
    MetalVRAMMemorySpace(owner, space.device_id)
Dagger.value_memory_space(x::MtlArray) = Dagger.memory_space(x)

# Staging-pool key; Metal has no CUDA-style pin of arbitrary host buffers
Dagger.gpu_memory_kind(::MtlArray) = :Metal
Dagger.gpu_memory_kind(::MetalVRAMMemorySpace) = :Metal
Dagger.pin_buffer!(::Val{:Metal}, buf::DenseArray) = nothing

function Dagger.unsafe_free!(x::MtlArray)
    Metal.unsafe_free!(x)
    return
end

# N.B. The returned `Set`s are cached and shared (mirroring the CPU caches in
# `src/memory-spaces.jl`); callers must not mutate them. No invalidation
# needed: a worker's device topology is fixed for the process lifetime.
const MEMORY_SPACES_CACHE = Dagger.LockedObject(Dict{MtlArrayDeviceProc,Set{MetalVRAMMemorySpace}}())
function Dagger.memory_spaces(proc::MtlArrayDeviceProc)
    Dagger.@safe_lock1 MEMORY_SPACES_CACHE cache begin
        value = get(cache, proc, nothing)
        if value === nothing
            value = Set([MetalVRAMMemorySpace(proc.owner, proc.device_id)])
            cache[proc] = value
        end
        return value
    end
end
const SPACE_PROCESSORS_CACHE = Dagger.LockedObject(Dict{MetalVRAMMemorySpace,Set{MtlArrayDeviceProc}}())
function Dagger.processors(space::MetalVRAMMemorySpace)
    Dagger.@safe_lock1 SPACE_PROCESSORS_CACHE cache begin
        value = get(cache, space, nothing)
        if value === nothing
            value = Set([MtlArrayDeviceProc(space.owner, space.device_id)])
            cache[space] = value
        end
        return value
    end
end

# A Chunk already resident on this exact GPU unwraps via a local `poolget`
# with no GPU API calls, so its scheduler move may run inline (like a local
# CPU move). Everything else — host values, CPU or other-device Chunks —
# stays async so uploads/transfers can overlap.
Dagger.argument_move_may_inline(to_proc::MtlArrayDeviceProc, @nospecialize(value)) =
    value isa Dagger.Chunk && Dagger.processor(value) == to_proc

function to_device(proc::MtlArrayDeviceProc)
    @assert Dagger.root_worker_id(proc) == myid()
    return DEVICES[proc.device_id]
end
function to_context(proc::MtlArrayDeviceProc)
    @assert Dagger.root_worker_id(proc) == myid()
    return Metal.global_queue(DEVICES[proc.device_id])
end
to_context(device_id::Integer) = Metal.global_queue(DEVICES[device_id])
to_context(dev::MtlDevice) = to_context(_device_id(dev))

function with_context!(device_id::Integer)
    Metal.device!(DEVICES[device_id])
end
function with_context!(proc::MtlArrayDeviceProc)
    @assert Dagger.root_worker_id(proc) == myid()
    with_context!(proc.device_id)
end
function with_context!(space::MetalVRAMMemorySpace)
    @assert Dagger.root_worker_id(space) == myid()
    with_context!(space.device_id)
end
Dagger.with_context!(proc::MtlArrayDeviceProc) = with_context!(proc)
Dagger.with_context!(space::MetalVRAMMemorySpace) = with_context!(space)
Dagger.with_context(f, x::Union{MtlArrayDeviceProc,MetalVRAMMemorySpace}) = with_context(f, x)
function with_context(f, x)
    old_dev = Metal.device()
    with_context!(x)
    try
        return f()
    finally
        Metal.device!(old_dev)
    end
end

function _sync_with_context(x::Union{Dagger.Processor,Dagger.MemorySpace})
    with_context(x) do
        # Metal ≥1.10 batches commands into task-local queues; Dagger executes on
        # Threads.@spawn, so queue-local synchronize() can miss in-flight work.
        Metal.device_synchronize()
    end
end
function sync_with_context(x::Union{Dagger.Processor,Dagger.MemorySpace})
    if Dagger.root_worker_id(x) == myid()
        _sync_with_context(x)
    else
        # Do nothing, as we have received our value over a serialization
        # boundary, which should synchronize for us
    end
end

# No Metal-aware MPI / CUDA-style IPC; always host-stage
Dagger.mpi_device_direct(::MtlArray) = false
function Dagger.mpi_device_sync(x::MtlArray)
    space = Dagger.memory_space(x)
    if Dagger.root_worker_id(space) == myid()
        _sync_with_context(space)
    end
    return
end
Dagger.mpi_device_sync(space::MetalVRAMMemorySpace) = sync_with_context(space)

# Allocations
Dagger.allocate_array_func(::MtlArrayDeviceProc, ::typeof(rand)) = Metal.rand
Dagger.allocate_array_func(::MtlArrayDeviceProc, ::typeof(randn)) = Metal.randn
Dagger.allocate_array_func(::MtlArrayDeviceProc, ::typeof(ones)) = Metal.ones
Dagger.allocate_array_func(::MtlArrayDeviceProc, ::typeof(zeros)) = Metal.zeros
struct AllocateUndef{S} end
(::AllocateUndef{S})(T, dims::Dims{N}) where {S,N} = MtlArray{S,N}(undef, dims)
Dagger.allocate_array_func(::MtlArrayDeviceProc, ::Dagger.AllocateUndef{S}) where S = AllocateUndef{S}()

# In-place
# N.B. These methods assume that later operations will implicitly or
# explicitly synchronize with their associated stream
function Dagger.move!(to_space::Dagger.CPURAMMemorySpace, from_space::MetalVRAMMemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
    if Dagger.root_worker_id(from_space) == myid()
        sync_with_context(from_space)
        with_context!(from_space)
    end
    if from isa DenseArray
        copyto!(to, from)
    else
        # A strided device view: gather it with a kernel first, since
        # `copyto!` would index it element by element from the host
        dense = similar(from, size(from))
        dense .= from
        copyto!(to, Array(dense))
    end
    # N.B. DtoH will synchronize
    return
end
function Dagger.move!(to_space::MetalVRAMMemorySpace, from_space::Dagger.CPURAMMemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
    with_context!(to_space)
    if to isa DenseArray
        # A host view (e.g. one tile of a host array being copied into a
        # device-tiled DArray): `copyto!` would write it element by element.
        copyto!(to, from isa DenseArray ? from : collect(from))
    else
        # A strided device view: upload densely, then scatter with a kernel
        dense = MtlArray{T,N}(undef, size(from))
        copyto!(dense, from isa DenseArray ? from : collect(from))
        to .= dense
    end
    return
end
function Dagger.move!(to_space::MetalVRAMMemorySpace, from_space::MetalVRAMMemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
    sync_with_context(from_space)
    with_context!(to_space)
    if Dagger.needs_multi_span_copy(to_space, from_space, to, from)
        Dagger.multi_span_move!(to, from)
    else
        copyto!(to, from)
    end
    return
end

# Out-of-place HtoD
function Dagger.move(from_proc::CPUProc, to_proc::MtlArrayDeviceProc, x)
    with_context(to_proc) do
        if x isa DenseArray && isbitstype(eltype(x))
            Dagger.pin_buffer!(:Metal, x)
        end
        arr = adapt(MtlArray, x)
        Metal.device_synchronize()
        return arr
    end
end
function Dagger.move(from_proc::CPUProc, to_proc::MtlArrayDeviceProc, x::Chunk)
    from_w = Dagger.root_worker_id(from_proc)
    to_w = Dagger.root_worker_id(to_proc)
    @assert myid() == to_w
    cpu_data = remotecall_fetch(unwrap, from_w, x)
    # A chunk labelled with a host processor can already hold device memory:
    # Datadeps rebuilding a view of a host array on a GPU passes the parent
    # it already moved there. Treating that as host memory throws.
    cpu_data isa MtlArray && return Dagger.move(from_proc, to_proc, cpu_data)
    with_context(to_proc) do
        if cpu_data isa DenseArray && isbitstype(eltype(cpu_data))
            Dagger.pin_buffer!(:Metal, cpu_data)
        end
        arr = adapt(MtlArray, cpu_data)
        Metal.device_synchronize()
        return arr
    end
end
function Dagger.move(from_proc::CPUProc, to_proc::MtlArrayDeviceProc, x::MtlArray)
    if Metal.device(x) == to_device(to_proc)
        return x
    end
    with_context(to_proc) do
        _x = similar(x)
        copyto!(_x, x)
        Metal.device_synchronize()
        return _x
    end
end

# Out-of-place DtoH
function Dagger.move(from_proc::MtlArrayDeviceProc, to_proc::CPUProc, x)
    with_context(from_proc) do
        Metal.device_synchronize()
        _x = x isa DenseArray && isbitstype(eltype(x)) ?
             Dagger.pinned_host_array(x) : adapt(Array, x)
        Metal.device_synchronize()
        return _x
    end
end
function Dagger.move(from_proc::MtlArrayDeviceProc, to_proc::CPUProc, x::Chunk)
    from_w = Dagger.root_worker_id(from_proc)
    to_w = Dagger.root_worker_id(to_proc)
    @assert myid() == to_w
    remotecall_fetch(from_w, x) do x
        arr = unwrap(x)
        return Dagger.move(from_proc, to_proc, arr)
    end
end
function Dagger.move(from_proc::MtlArrayDeviceProc, to_proc::CPUProc, x::MtlArray{T,N}) where {T,N}
    with_context(from_proc) do
        Metal.device_synchronize()
        _x = Dagger.pinned_host_array(x)
        Metal.device_synchronize()
        return _x
    end
end

# Out-of-place DtoD
function Dagger.move(from_proc::MtlArrayDeviceProc, to_proc::MtlArrayDeviceProc, x::Dagger.Chunk{T}) where T<:MtlArray
    if from_proc == to_proc
        # Same process and GPU, no change
        arr = unwrap(x)
        with_context(Metal.device_synchronize, from_proc)
        return arr
    elseif Dagger.root_worker_id(from_proc) == Dagger.root_worker_id(to_proc)
        # Same process but different GPUs, use DtoD copy
        from_arr = unwrap(x)
        with_context(Metal.device_synchronize, from_proc)
        return with_context(to_proc) do
            to_arr = similar(from_arr)
            copyto!(to_arr, from_arr)
            Metal.device_synchronize()
            return to_arr
        end
    else
        # Different node, use DtoH, serialization, HtoD (pinned host staging)
        host_copy = remotecall_fetch(from_proc.owner, from_proc, x) do from_proc, x
            return with_context(from_proc) do
                Dagger.pinned_host_array(unwrap(x))
            end
        end
        return with_context(to_proc) do
            Dagger.pin_buffer!(:Metal, host_copy)
            return MtlArray(host_copy)
        end
    end
end

function Dagger.move(from_proc::MtlArrayDeviceProc, to_proc::MtlArrayDeviceProc, x::MtlArray)
    if from_proc == to_proc
        # Same process and GPU, no change
        with_context(Metal.device_synchronize, from_proc)
        return x
    elseif Dagger.root_worker_id(from_proc) == Dagger.root_worker_id(to_proc)
        with_context(Metal.device_synchronize, from_proc)
        return with_context(to_proc) do
            to_arr = similar(x)
            copyto!(to_arr, x)
            Metal.device_synchronize()
            return to_arr
        end
    else
        # Different node, use DtoH, serialization, HtoD (pinned host staging)
        host_copy = with_context(from_proc) do
            return Dagger.pinned_host_array(x)
        end
        return with_context(to_proc) do
            Dagger.pin_buffer!(:Metal, host_copy)
            return MtlArray(host_copy)
        end
    end
end

# Adapt generic functions
Dagger.move(from_proc::CPUProc, to_proc::MtlArrayDeviceProc, x::Function) = x
Dagger.move(from_proc::CPUProc, to_proc::MtlArrayDeviceProc, x::Chunk{T}) where {T<:Function} =
    Dagger.move(from_proc, to_proc, fetch(x))

#= FIXME: Adapt BLAS/LAPACK functions
import LinearAlgebra: BLAS, LAPACK
for lib in [BLAS, LAPACK]
    for name in names(lib; all=true)
        name == nameof(lib) && continue
        startswith(string(name), '#') && continue
        endswith(string(name), '!') || continue

        for culib in [MTLBLAS, MTLSOLVER]
            if name in names(culib; all=true)
                fn = getproperty(lib, name)
                cufn = getproperty(culib, name)
                @eval Dagger.move(from_proc::CPUProc, to_proc::MtlArrayDeviceProc, ::$(typeof(fn))) = $cufn
            end
        end
    end
end
=#

function Dagger.move_optimized(
    from_proc::CPUProc,
    to_proc::MtlArrayDeviceProc,
    x::Array
)
    # FIXME
    return nothing

    # If we have unified memory, we can try casting the `Array` to `MtlArray`.
    device = _get_metal_device(to_proc)

    if (device !== nothing) && device.hasUnifiedMemory
        marray = _cast_array_to_mtlarray(x, device)
        marray !== nothing && return marray
    end

    return nothing
end
function Dagger.move_optimized(
    from_proc::MtlArrayDeviceProc,
    to_proc::CPUProc,
    x::Array
)
    # FIXME
    return nothing

    # If we have unified memory, we can just cast the `MtlArray` to an `Array`.
    device = _get_metal_device(from_proc)

    if (device !== nothing) && device.hasUnifiedMemory
        return unsafe_wrap(Array{T}, x, size(x))
    end

    return nothing
end

# Task execution
function Dagger.execute!(proc::MtlArrayDeviceProc, f, args...; kwargs...)
    @nospecialize f args kwargs
    tls = Dagger.get_tls()
    task = Threads.@spawn begin
        Dagger.set_tls!(tls)
        with_context!(proc)
        try
            return Base.@invokelatest f(args...; kwargs...)
        finally
            # Metal ≥1.10 batches commands into a task-local queue. Flush and
            # wait before this task ends so later moves/syncs on other tasks
            # observe the committed work (queue-local synchronize is enough
            # here because we are still on the producing task).
            Metal.synchronize()
        end
    end

    try
        fetch(task)
    catch err
        # Interrupted while waiting (a forced cancellation, which does not
        # reach the device work): the device work is left to finish
        istaskfailed(task) || rethrow()
        stk = current_exceptions(task)
        err, frames = stk[1]
        rethrow(CapturedException(err, frames))
    end
end

# Adapt RefValue
Dagger.move(from_proc::CPUProc, to_proc::MtlArrayDeviceProc, x::Base.RefValue) =
    Dagger.GPURef(Dagger.move(from_proc, to_proc, x[]), only(Dagger.memory_spaces(to_proc)))
Dagger.move(from_proc::MtlArrayDeviceProc, to_proc::CPUProc, x::Dagger.GPURef{T,MetalVRAMMemorySpace} where T) =
    Ref(Dagger.move(from_proc, to_proc, x[]))
function Dagger.move!(dep_mod, to_space::CPURAMMemorySpace, from_space::MetalVRAMMemorySpace, to::Base.RefValue, from::Dagger.GPURef)
    if Dagger.type_may_alias(typeof(from[]))
        Dagger.move!(dep_mod, to_space, from_space, to[], from[])
    else
        to[] = dep_mod(from[])
    end
    return
end
function Dagger.move!(dep_mod, to_space::MetalVRAMMemorySpace, from_space::CPURAMMemorySpace, to::Dagger.GPURef, from::Base.RefValue)
    if Dagger.type_may_alias(typeof(from[]))
        Dagger.move!(dep_mod, to_space, from_space, to[], from[])
    else
        to[] = dep_mod(from[])
    end
    return
end
function Dagger.move!(dep_mod, to_space::MetalVRAMMemorySpace, from_space::MetalVRAMMemorySpace, to::Dagger.GPURef, from::Dagger.GPURef)
    if Dagger.type_may_alias(typeof(from[]))
        Dagger.move!(dep_mod, to_space, from_space, to[], from[])
    else
        to[] = dep_mod(from[])
    end
    return
end

# Adapt HaloArray
MtlArray(H::Dagger.HaloArray) = convert(MtlArray, H)
Base.convert(::Type{C}, H::Dagger.HaloArray) where {C<:MtlArray} =
    Dagger.HaloArray(C(H.center),
                     C.(H.halos),
                     H.halo_width;
                     own_center=H.own_center)
Adapt.adapt_structure(to::Metal.Adaptor, H::Dagger.HaloArray) =
    Dagger.HaloArray(adapt(to, H.center),
                     adapt.(Ref(to), H.halos),
                     H.halo_width;
                     own_center=H.own_center)
function Dagger.inner_stencil_proc!(::MtlArrayDeviceProc, f, output, read_vars)
    Dagger.gpu_stencil_sweep!(f, output, read_vars)
    return
end

# `Base.show(::MtlArrayDeviceProc)` lives in `src/gpu.jl` with the type. Do not
# overwrite it here: method overwriting is forbidden during precompilation.

Dagger.gpu_processor(::Val{:Metal}) = MtlArrayDeviceProc
Dagger.gpu_can_compute(::Val{:Metal}) = Metal.functional()
Dagger.gpu_kernel_backend(proc::MtlArrayDeviceProc) = MetalBackend()
function Dagger.gpu_with_device(f, proc::MtlArrayDeviceProc)
    old = Metal.device()
    try
        Metal.device!(DEVICES[proc.device_id])
        return f()
    finally
        Metal.device!(old)
    end
end

function Dagger.gpu_synchronize(proc::MtlArrayDeviceProc)
    with_context(proc) do
        Metal.device_synchronize()
    end
end
function Dagger.gpu_synchronize(::Val{:Metal})
    for dev in Metal.devices()
        _sync_with_context(MtlArrayDeviceProc(myid(), _device_id(dev)))
    end
end

Dagger.to_scope(::Val{:metal_gpu}, sc::NamedTuple) =
    Dagger.to_scope(Val{:metal_gpus}(), merge(sc, (;metal_gpus=[sc.metal_gpu])))
Dagger.scope_key_precedence(::Val{:metal_gpu}) = 3
Dagger.to_scope(::Val{:metal_gpus}, sc::NamedTuple) =
    Dagger.gpu_scope(MtlArrayDeviceProc, proc->proc.device_id, sc.metal_gpus, sc)
Dagger.scope_key_precedence(::Val{:metal_gpus}) = 3

const DEVICES = Dict{Int, MtlDevice}()
#const CONTEXTS = Dict{Int, MtlContext}()
#const STREAMS = Dict{Int, MtlStream}()

function __init__()
    if Metal.functional()
        for (dev_id, dev) in enumerate(Metal.devices())
            @debug "Registering Metal GPU processor with Dagger: $dev"
            # FIXME: We only get a Ptr now
            Dagger.add_processor_callback!("metal_device_$(dev_id)") do
                proc = MtlArrayDeviceProc(myid(), dev_id)
                DEVICES[dev_id] = dev
                #=
                ctx = context(dev)
                CONTEXTS[dev.device_id] = ctx
                context!(ctx) do
                    STREAMS[dev.device_id] = stream()
                end
                =#
                return proc
            end
        end
    end
end


################################################################################
#                              Private functions
################################################################################

# Try casting the array `x` to an `MtlArray`. If the casting is not possible,
# return `nothing`.
function _cast_array_to_mtlarray(x::Array{T,N}, device::MtlDevice) where {T,N}
    # Try creating the buffer without copying.
    dims = size(x)
    nbytes_array = prod(dims) * sizeof(T)
    pagesize = ccall(:getpagesize, Cint, ())
    num_pages = div(nbytes_array, pagesize, RoundUp)
    nbytes = num_pages * pagesize

    pbuf = Metal.MTL.mtDeviceNewBufferWithBytesNoCopy(
        device,
        pointer(x),
        nbytes,
        Metal.Shared | Metal.MTL.DefaultTracking | Metal.MTL.DefaultCPUCache
    )

    if pbuf != C_NULL
        buf = MtlBuffer(pbuf)
        marray = MtlArray{T,N}(buf, dims)
        return marray
    end

    # If we reached here, the conversion was not possible.
    return nothing
end

# Return the Metal device handler given the ID recorded in `proc`.
function _get_metal_device(proc::MtlArrayDeviceProc)
    devices = Metal.devices()

    if devices === nothing
        return nothing
    else
        return devices[proc.device_id]
    end
end

end # module MetalExt
