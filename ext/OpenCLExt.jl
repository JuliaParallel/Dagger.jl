module OpenCLExt

export CLArrayDeviceProc

import Dagger, MemPool
import Dagger: CPURAMMemorySpace, Chunk, unwrap, CLArrayDeviceProc
import MemPool: DRef, poolget
import Dagger: myid, remotecall_fetch
import LinearAlgebra
using KernelAbstractions, Adapt

const CPUProc = Union{Dagger.OSProc,Dagger.ThreadProc}

if isdefined(Base, :get_extension)
    import OpenCL
else
    import ..OpenCL
end
import OpenCL: CLArray, OpenCLBackend, cl
import .cl: Device, Context, CmdQueue

# CLArrayDeviceProc is defined in Dagger so OpenCLSparseArraysExt can dispatch
# on it without reaching into this extension (load order is unspecified).
Dagger.@gpuproc(CLArrayDeviceProc, CLArray)

"Represents the memory space of a single OpenCL device's RAM."
struct CLMemorySpace <: Dagger.MemorySpace
    owner::Int
    device::Int
end
Dagger.root_worker_id(space::CLMemorySpace) = space.owner
# N.B. Keyed on the *device*, not on the command queue that `Managed` currently
# records. That field is OpenCL.jl's ownership tracking, not provenance: any
# access from a task whose `cl.queue()` differs synchronizes and then re-stamps
# the buffer with that task's queue. `cl.queue()` is task-local and created
# lazily, so a task that never ran `with_context!` re-stamps the buffer with a
# queue Dagger never registered -- after which a queue-keyed lookup finds no
# space at all and `CLMemorySpace(myid(), nothing)` fails to even construct.
# The device is what actually owns the memory, and it does not change.
function Dagger.memory_space(x::CLArray)
    dev = x.data[].queue.device
    idx = findfirst(==(dev), DEVICES)
    idx === nothing && throw(ArgumentError("CLArray on an OpenCL device unknown to Dagger: $dev"))
    return CLMemorySpace(myid(), idx)
end
function Dagger.aliasing(x::CLArray{T}) where T
    space = Dagger.memory_space(x)
    S = typeof(space)
    gpu_ptr = pointer(x)
    rptr = Dagger.RemotePtr{Cvoid}(UInt64(gpu_ptr), space)
    return Dagger.ContiguousAliasing(Dagger.MemorySpan{S}(rptr, sizeof(T)*length(x)))
end

# MPI (SPMD) integration: stamp owning rank on CL memory spaces
Dagger.mpi_remap_space(space::CLMemorySpace, owner::Int) =
    CLMemorySpace(owner, space.device)
Dagger.value_memory_space(x::CLArray) = Dagger.memory_space(x)

# Staging-pool key; no portable OpenCL pin of arbitrary host buffers
Dagger.gpu_memory_kind(::CLArray) = :OpenCL
Dagger.gpu_memory_kind(::CLMemorySpace) = :OpenCL
Dagger.pin_buffer!(::Val{:OpenCL}, buf::DenseArray) = nothing

function Dagger.unsafe_free!(x::CLArray)
    OpenCL.unsafe_free!(x)
    return
end

# N.B. The returned `Set`s are cached and shared (mirroring the CPU caches in
# `src/memory-spaces.jl`); callers must not mutate them. No invalidation
# needed: a worker's device topology is fixed for the process lifetime.
const MEMORY_SPACES_CACHE = Dagger.LockedObject(Dict{CLArrayDeviceProc,Set{CLMemorySpace}}())
function Dagger.memory_spaces(proc::CLArrayDeviceProc)
    Dagger.@safe_lock1 MEMORY_SPACES_CACHE cache begin
        value = get(cache, proc, nothing)
        if value === nothing
            value = Set([CLMemorySpace(proc.owner, proc.device)])
            cache[proc] = value
        end
        return value
    end
end
const SPACE_PROCESSORS_CACHE = Dagger.LockedObject(Dict{CLMemorySpace,Set{CLArrayDeviceProc}}())
function Dagger.processors(space::CLMemorySpace)
    Dagger.@safe_lock1 SPACE_PROCESSORS_CACHE cache begin
        value = get(cache, space, nothing)
        if value === nothing
            value = Set([CLArrayDeviceProc(space.owner, space.device)])
            cache[space] = value
        end
        return value
    end
end

# A Chunk already resident on this exact GPU unwraps via a local `poolget`
# with no GPU API calls, so its scheduler move may run inline (like a local
# CPU move). Everything else — host values, CPU or other-device Chunks —
# stays async so uploads/transfers can overlap.
Dagger.argument_move_may_inline(to_proc::CLArrayDeviceProc, @nospecialize(value)) =
    value isa Dagger.Chunk && Dagger.processor(value) == to_proc

function to_device(proc::CLArrayDeviceProc)
    @assert Dagger.root_worker_id(proc) == myid()
    return DEVICES[proc.device]
end
function to_context(proc::CLArrayDeviceProc)
    @assert Dagger.root_worker_id(proc) == myid()
    return CONTEXTS[proc.device]
end
to_context(handle::Integer) = CONTEXTS[handle]
to_context(dev::Device) = to_context(dev.handle)

function with_context!(handle::Integer)
    cl.context!(CONTEXTS[handle])
    cl.queue!(QUEUES[handle])
end
function with_context!(proc::CLArrayDeviceProc)
    @assert Dagger.root_worker_id(proc) == myid()
    with_context!(proc.device)
end
function with_context!(space::CLMemorySpace)
    @assert Dagger.root_worker_id(space) == myid()
    with_context!(space.device)
end
Dagger.with_context!(proc::CLArrayDeviceProc) = with_context!(proc)
Dagger.with_context!(space::CLMemorySpace) = with_context!(space)
Dagger.with_context(f, x::Union{CLArrayDeviceProc,CLMemorySpace}) = with_context(f, x)
function with_context(f, x)
    old_ctx = cl.context()
    old_queue = cl.queue()

    with_context!(x)
    try
        f()
    finally
        cl.context!(old_ctx)
        cl.queue!(old_queue)
    end
end

function _sync_with_context(x::Union{Dagger.Processor,Dagger.MemorySpace})
    with_context(x) do
        cl.finish(cl.queue())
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

# No OpenCL-aware MPI / CUDA-style IPC in Julia; always host-stage
Dagger.mpi_device_direct(::CLArray) = false
function Dagger.mpi_device_sync(x::CLArray)
    space = Dagger.memory_space(x)
    if Dagger.root_worker_id(space) == myid()
        _sync_with_context(space)
    end
    return
end
Dagger.mpi_device_sync(space::CLMemorySpace) = sync_with_context(space)

# Allocations
Dagger.allocate_array_func(::CLArrayDeviceProc, ::typeof(rand)) = OpenCL.rand
Dagger.allocate_array_func(::CLArrayDeviceProc, ::typeof(randn)) = OpenCL.randn
Dagger.allocate_array_func(::CLArrayDeviceProc, ::typeof(ones)) = OpenCL.ones
Dagger.allocate_array_func(::CLArrayDeviceProc, ::typeof(zeros)) = OpenCL.zeros
struct AllocateUndef{S} end
(::AllocateUndef{S})(T, dims::Dims{N}) where {S,N} = CLArray{S,N}(undef, dims)
Dagger.allocate_array_func(::CLArrayDeviceProc, ::Dagger.AllocateUndef{S}) where S = AllocateUndef{S}()

# In-place
# N.B. These methods assume that later operations will implicitly or
# explicitly synchronize with their associated stream
function Dagger.move!(to_space::Dagger.CPURAMMemorySpace, from_space::CLMemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
    if Dagger.root_worker_id(from_space) == myid()
        _sync_with_context(from_space)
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
function Dagger.move!(to_space::CLMemorySpace, from_space::Dagger.CPURAMMemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
    with_context!(to_space)
    if to isa DenseArray
        # A host view (e.g. one tile of a host array being copied into a
        # device-tiled DArray): `copyto!` would write it element by element.
        copyto!(to, from isa DenseArray ? from : collect(from))
    else
        # A strided device view: upload densely, then scatter with a kernel
        dense = CLArray{T,N}(undef, size(from))
        copyto!(dense, from isa DenseArray ? from : collect(from))
        to .= dense
    end
    return
end
function Dagger.move!(to_space::CLMemorySpace, from_space::CLMemorySpace, to::AbstractArray{T,N}, from::AbstractArray{T,N}) where {T,N}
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
function Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x)
    with_context(to_proc) do
        if x isa DenseArray && isbitstype(eltype(x))
            Dagger.pin_buffer!(:OpenCL, x)
        end
        arr = adapt(CLArray, x)
        cl.finish(cl.queue())
        return arr
    end
end
function Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::Chunk)
    from_w = Dagger.root_worker_id(from_proc)
    to_w = Dagger.root_worker_id(to_proc)
    @assert myid() == to_w
    cpu_data = remotecall_fetch(unwrap, from_w, x)
    # A chunk labelled with a host processor can already hold device memory:
    # Datadeps rebuilding a view of a host array on a GPU passes the parent
    # it already moved there. Treating that as host memory throws.
    cpu_data isa CLArray && return Dagger.move(from_proc, to_proc, cpu_data)
    with_context(to_proc) do
        if cpu_data isa DenseArray && isbitstype(eltype(cpu_data))
            Dagger.pin_buffer!(:OpenCL, cpu_data)
        end
        arr = adapt(CLArray, cpu_data)
        cl.finish(cl.queue())
        return arr
    end
end
function Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::CLArray)
    queue = x.data[].queue
    if queue == QUEUES[to_proc.device]
        return x
    end
    with_context(to_proc) do
        _x = similar(x)
        copyto!(_x, x)
        cl.finish(cl.queue())
        return _x
    end
end

# Out-of-place DtoH
function Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CPUProc, x)
    with_context(from_proc) do
        cl.finish(cl.queue())
        _x = x isa DenseArray && isbitstype(eltype(x)) ?
             Dagger.pinned_host_array(x) : adapt(Array, x)
        cl.finish(cl.queue())
        return _x
    end
end
function Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CPUProc, x::Chunk)
    from_w = Dagger.root_worker_id(from_proc)
    to_w = Dagger.root_worker_id(to_proc)
    @assert myid() == to_w
    remotecall_fetch(from_w, x) do x
        arr = unwrap(x)
        return Dagger.move(from_proc, to_proc, arr)
    end
end
function Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CPUProc, x::CLArray{T,N}) where {T,N}
    with_context(from_proc) do
        cl.finish(cl.queue())
        _x = Dagger.pinned_host_array(x)
        cl.finish(cl.queue())
        return _x
    end
end

# Out-of-place DtoD
function Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CLArrayDeviceProc, x::Dagger.Chunk{T}) where T<:CLArray
    if from_proc == to_proc
        # Same process and GPU, no change
        arr = unwrap(x)
        _sync_with_context(from_proc)
        return arr
    elseif Dagger.root_worker_id(from_proc) == Dagger.root_worker_id(to_proc)
        # Same process but different GPUs, use DtoD copy
        from_arr = unwrap(x)
        _sync_with_context(from_proc)
        return with_context(to_proc) do
            to_arr = similar(from_arr)
            copyto!(to_arr, from_arr)
            cl.finish(cl.queue())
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
            Dagger.pin_buffer!(:OpenCL, host_copy)
            return CLArray(host_copy)
        end
    end
end
function Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CLArrayDeviceProc, x::CLArray)
    if from_proc == to_proc
        # Same process and GPU, no change
        _sync_with_context(from_proc)
        return x
    elseif Dagger.root_worker_id(from_proc) == Dagger.root_worker_id(to_proc)
        # Same process but different GPUs, use DtoD copy
        _sync_with_context(from_proc)
        return with_context(to_proc) do
            to_arr = similar(x)
            copyto!(to_arr, x)
            cl.finish(cl.queue())
            return to_arr
        end
    else
        # Different node, use DtoH, serialization, HtoD (pinned host staging)
        host_copy = with_context(from_proc) do
            return Dagger.pinned_host_array(x)
        end
        return with_context(to_proc) do
            Dagger.pin_buffer!(:OpenCL, host_copy)
            return CLArray(host_copy)
        end
    end
end

# Adapt generic functions
Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::Function) = x
Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::Chunk{T}) where {T<:Function} =
    Dagger.move(from_proc, to_proc, fetch(x))

# Task execution
function Dagger.execute!(proc::CLArrayDeviceProc, f, args...; kwargs...)
    @nospecialize f args kwargs
    tls = Dagger.get_tls()
    task = Threads.@spawn begin
        Dagger.set_tls!(tls)
        with_context!(proc)
        # `CL_EXECUTE_LOCK`d, except for `move!`: `move!` (the MPI in-place
        # move task) can begin with a long-blocking cross-rank recv before any
        # GPU work, so holding this lock for the whole call would risk
        # deadlocking against another local task that needs the lock to
        # produce the data being waited on. Its own GPU-side step (scattering
        # the received host buffer into device memory) takes the same lock
        # narrowly, around just that step -- see `multi_span_copy!`'s
        # `gpu_kernel_lock` call.
        result = if f === Dagger.move!
            Base.@invokelatest f(args...; kwargs...)
        else
            Base.@lock CL_EXECUTE_LOCK Base.@invokelatest f(args...; kwargs...)
        end
        # N.B. Synchronization must be done when accessing result or args
        return result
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
Dagger.move(from_proc::CPUProc, to_proc::CLArrayDeviceProc, x::Base.RefValue) =
    Dagger.GPURef(Dagger.move(from_proc, to_proc, x[]), only(Dagger.memory_spaces(to_proc)))
Dagger.move(from_proc::CLArrayDeviceProc, to_proc::CPUProc, x::Dagger.GPURef{T,CLMemorySpace} where T) =
    Ref(Dagger.move(from_proc, to_proc, x[]))
function Dagger.move!(dep_mod, to_space::CPURAMMemorySpace, from_space::CLMemorySpace, to::Base.RefValue, from::Dagger.GPURef)
    if Dagger.type_may_alias(typeof(from[]))
        Dagger.move!(dep_mod, to_space, from_space, to[], from[])
    else
        to[] = dep_mod(from[])
    end
    return
end
function Dagger.move!(dep_mod, to_space::CLMemorySpace, from_space::CPURAMMemorySpace, to::Dagger.GPURef, from::Base.RefValue)
    if Dagger.type_may_alias(typeof(from[]))
        Dagger.move!(dep_mod, to_space, from_space, to[], from[])
    else
        to[] = dep_mod(from[])
    end
    return
end
function Dagger.move!(dep_mod, to_space::CLMemorySpace, from_space::CLMemorySpace, to::Dagger.GPURef, from::Dagger.GPURef)
    if Dagger.type_may_alias(typeof(from[]))
        Dagger.move!(dep_mod, to_space, from_space, to[], from[])
    else
        to[] = dep_mod(from[])
    end
    return
end

# Adapt HaloArray
CLArray(H::Dagger.HaloArray) = convert(CLArray, H)
Base.convert(::Type{C}, H::Dagger.HaloArray) where {C<:CLArray} =
    Dagger.HaloArray(C(H.center),
                     C.(H.halos),
                     H.halo_width;
                     own_center=H.own_center)
Adapt.adapt_structure(to::OpenCL.KernelAdaptor, H::Dagger.HaloArray) =
    Dagger.HaloArray(adapt(to, H.center),
                     adapt.(Ref(to), H.halos),
                     H.halo_width;
                     own_center=H.own_center)
function Dagger.inner_stencil_proc!(::CLArrayDeviceProc, f, output, read_vars)
    Dagger.gpu_stencil_sweep!(f, output, read_vars)
    return
end

Dagger.gpu_processor(::Val{:OpenCL}) = CLArrayDeviceProc
Dagger.gpu_can_compute(::Val{:OpenCL}) = length(cl.platforms()) > 0
Dagger.gpu_kernel_backend(::CLArrayDeviceProc) = OpenCLBackend()
Dagger.gpu_with_device(f, proc::CLArrayDeviceProc) =
    cl.device!(f, proc.device)
function Dagger.gpu_synchronize(proc::CLArrayDeviceProc)
    with_context(proc) do
        cl.finish(QUEUES[proc.device])
    end
end
function Dagger.gpu_synchronize(::Val{:OpenCL})
    for idx in keys(DEVICES)
        _sync_with_context(CLArrayDeviceProc(myid(), idx))
    end
end

Dagger.to_scope(::Val{:cl_device}, sc::NamedTuple) =
    Dagger.to_scope(Val{:cl_devices}(), merge(sc, (;cl_devices=[sc.cl_device])))
Dagger.scope_key_precedence(::Val{:cl_device}) = 3
Dagger.to_scope(::Val{:cl_devices}, sc::NamedTuple) =
    Dagger.gpu_scope(CLArrayDeviceProc, proc->proc.device, sc.cl_devices, sc)
Dagger.scope_key_precedence(::Val{:cl_devices}) = 3

const DEVICES = Dict{Int, Device}()
const CONTEXTS = Dict{Int, Context}()
const QUEUES = Dict{Int, CmdQueue}()

# Dagger dispatches concurrent tasks targeting the same device from separate
# Julia threads (each via its own `Threads.@spawn` in `execute!` below), relying
# on the backend to serialize concurrent native calls as needed. Unlike the
# vendor GPU runtimes (CUDA/ROCm/Metal), at least pocl (the CPU OpenCL driver
# used for CI/local testing) is not safe under concurrent native calls (kernel
# launches, buffer copies, ...) issued from multiple threads at once against
# the same device: without serializing them, concurrent chunk-level work (e.g.
# each chunk of a DArray broadcast, or a stencil sweep, running as a separate
# task) produces wrong results or aborts inside `clSetKernelArg`.
#
# `execute!` below takes this lock around most task bodies. `move!` is the one
# exception (see there); its own GPU-side step takes this same lock narrowly
# via `gpu_kernel_lock` in `multi_span_copy!` instead.
const CL_EXECUTE_LOCK = ReentrantLock()
Dagger.gpu_kernel_lock(f, ::CLArrayDeviceProc) = Base.@lock CL_EXECUTE_LOCK f()

function __init__()
    # FIXME: Support multiple platforms
    if length(cl.platforms()) > 0
        platform = cl.default_platform()
        for (idx, dev) in enumerate(cl.devices(platform))
            @debug "Registering OpenCL device processor with Dagger: $dev"
            Dagger.add_processor_callback!("clarray_device_$(idx)") do
                proc = CLArrayDeviceProc(myid(), idx)
                cl.device!(dev) do
                    DEVICES[idx] = dev
                    CONTEXTS[idx] = cl.context()
                    QUEUES[idx] = cl.queue()
                end
                return proc
            end
        end
    end
end

end # module OpenCLExt
