using Random
using LinearAlgebra
using SparseArrays
using Krylov

@everywhere begin
    using Dagger
    import Dagger: Kernel
    using KernelAbstractions
end

# Sparse test bodies are shared with the CPU and MPI suites; see the file
# header for the acceleration/backend matrix they cover.
include(joinpath(@__DIR__, "array", "sparse_defs.jl"))
include(joinpath(@__DIR__, "array", "linalg", "matvec_defs.jl"))
include(joinpath(@__DIR__, "gpu_distributed.jl"))

# Datadeps schedulers for the cross-GPU tests. `GreedyScheduler` exists only on
# some branches, so cover it when it is defined and skip it otherwise.
cross_gpu_schedulers() = isdefined(Dagger, :GreedyScheduler) ?
    (Dagger.RoundRobinScheduler(), Dagger.GreedyScheduler()) :
    (Dagger.RoundRobinScheduler(),)

@testset "Dense matvec ($name)" for (name, scope) in GPU_SCOPES
    Dagger.with_options(; scope) do
        test_dense_matvec(; gpu=true)
    end
end

@everywhere begin
    wrapper_gpu_add!(x) = (x .+= 1f0; nothing)
    wrapper_gpu_copy!(dst, src) = (dst .= src; nothing)
end
@testset "Datadeps wrapper and parent with a GPU task ($name)" for (name, scope) in GPU_SCOPES
    # `transpose(A)` shares `A`'s aliasing. Each argument must still get a
    # slot of its own type, around one shared copy of `A`'s memory per space.
    # Before, a host read of `transpose(A)` followed by a device write of `A`
    # handed one argument the other's slot, and the copy into the device slot
    # failed with scalar indexing.
    host = Dagger.scope(worker=1, thread=1)
    A0 = reshape(Float32.(1:16), 4, 4)
    Dagger.with_options(; scope=Dagger.UnionScope(host, scope)) do
        # Host reads the transpose, then the device writes the parent
        A = copy(A0)
        local r
        Dagger.spawn_datadeps() do
            r = Dagger.@spawn scope=host collect(In(transpose(A)))
            Dagger.@spawn scope=scope wrapper_gpu_add!(InOut(A))
        end
        @test fetch(r) == transpose(A0)
        @test A == A0 .+ 1f0

        # Device writes the parent, then the host reads the transpose
        A = copy(A0)
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=scope wrapper_gpu_add!(InOut(A))
            r = Dagger.@spawn scope=host collect(In(transpose(A)))
        end
        @test fetch(r) == transpose(A0 .+ 1f0)
        @test A == A0 .+ 1f0

        # Device writes the parent, then the device reads the transpose
        A = copy(A0)
        B = zeros(Float32, 4, 4)
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=scope wrapper_gpu_add!(InOut(A))
            Dagger.@spawn scope=scope wrapper_gpu_copy!(Out(B), In(transpose(A)))
        end
        @test B == transpose(A0 .+ 1f0)
        @test A == A0 .+ 1f0

        # Device writes through the transpose, then the host reads the parent
        A = copy(A0)
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=scope wrapper_gpu_add!(InOut(transpose(A)))
            r = Dagger.@spawn scope=host copy(In(A))
        end
        @test fetch(r) == A0 .+ 1f0
        @test A == A0 .+ 1f0
    end
end

@testset "DArray reductions ($name)" for (name, scope) in GPU_SCOPES
    Dagger.with_options(; scope) do
        DA = rand(Blocks(4, 4), Float32, 16, 16)
        A = collect(DA)
        @test sum(DA) ≈ sum(A)
        @test sum(DA; init=0f0) ≈ sum(A)
        @test prod(DA) ≈ prod(A)
        @test mapreduce(abs2, +, DA) ≈ mapreduce(abs2, +, A)
        @test maximum(DA) == maximum(A)
        @test extrema(DA) == extrema(A)
        @test collect(sum(DA; dims=1)) ≈ sum(A; dims=1)
        @test collect(maximum(DA; dims=2)) == maximum(A; dims=2)
        @test collect(extrema(DA; dims=1)) == extrema(A; dims=1)
        @test mean(DA) ≈ mean(A)
        @test var(DA) ≈ var(A)
        @test collect(mean(DA; dims=1)) ≈ mean(A; dims=1)
        @test collect(std(DA; dims=2)) ≈ std(A; dims=2)
    end
end

# Mismatched blocks make broadcast re-cut an operand into the result's tiles.
# That re-cut used to `collect` each new tile, which moves a device array to
# the host, and the broadcast kernel then failed to compile for the mixed
# device/host arguments. Check values and that every result tile stays on
# the device.
@testset "DArray broadcast with mismatched blocks ($name)" for (name, scope) in GPU_SCOPES
    on_device(D) = all(c -> Dagger.chunktype(fetch(c; raw=true)) <: Dagger.GPUArraysCore.AbstractGPUArray, D.chunks)
    a = reshape(collect(Float32, 1:120), 10, 12)
    v = collect(Float32, 1:10)
    Dagger.with_options(; scope) do
        A = distribute(a, Blocks(4, 5))
        B = distribute(a, Blocks(3, 7))
        V = distribute(v, Blocks(3))
        for (C, ref) in ((A .+ B, a .+ a), (A .+ V, a .+ v), (V .+ A, v .+ a),
                         (A .* V .+ 1f0, a .* v .+ 1f0))
            @test on_device(C)
            @test collect(C) == ref
        end
        dest = distribute(zeros(Float32, 10, 12), Blocks(5, 6))
        dest .= A .+ V
        @test collect(dest) == a .+ v
    end
end

@everywhere begin
    gpu_supports_fp64(properties, mask) = (properties.flags & mask) == mask
    # Call from a task in the selected GPU scope, so the query sees that
    # task's device: one backend can expose both FP64-capable and incapable
    # devices (see AGENTS.md lesson 119).
    function gpu_supports_fp64(name::Symbol)
        if name == :oneAPI
            properties = oneAPI.oneL0.module_properties(oneAPI.device())
            return gpu_supports_fp64(properties, oneAPI.oneL0.ZE_DEVICE_MODULE_FLAG_FP64)
        end
        # Metal has no Float64; OpenCL is not queried by any caller yet.
        return name != :Metal
    end
    gpu_accumulate_init(properties, mask) = gpu_supports_fp64(properties, mask) ? 0.0 : 0f0
    gpu_accumulate_init(name::Symbol) = gpu_supports_fp64(name) ? 0.0 : 0f0
end

@testset "rand! and randn! ($name)" for (name, scope) in GPU_SCOPES
    Dagger.with_options(; scope) do
        DA = zeros(Blocks(4, 4), Float32, 16, 16)
        rand!(DA)
        A = collect(DA)
        @test all(x -> 0 <= x < 1, A)
        @test A[1:4, 1:4] != A[5:8, 1:4]
        randn!(DA)
        @test any(<(0), collect(DA))
    end
end

@testset "GPU accumulate init capability" begin
    # Module support flags and floating-point arithmetic flags are distinct.
    @test gpu_accumulate_init((flags=UInt32(0), fp64flags=UInt32(2)), UInt32(2)) === 0f0
    @test gpu_accumulate_init((flags=UInt32(1), fp64flags=UInt32(0x7f)), UInt32(2)) === 0f0
    @test gpu_accumulate_init((flags=UInt32(2), fp64flags=UInt32(0)), UInt32(2)) === 0.0
    @test gpu_accumulate_init((flags=UInt32(3), fp64flags=UInt32(0)), UInt32(2)) === 0.0
end

@testset "DArray accumulate ($name)" for (name, scope) in GPU_SCOPES
    Dagger.with_options(; scope) do
        DA = rand(Blocks(4, 4), Float32, 16, 16)
        A = collect(DA)
        if name == :OpenCL
            # OpenCL.jl has no `accumulate` for `CLArray`
            @test_broken collect(cumsum(DA; dims=1)) ≈ cumsum(A; dims=1)
            return
        end
        @test collect(cumsum(DA; dims=1)) ≈ cumsum(A; dims=1)
        @test collect(cumprod(DA; dims=1)) ≈ cumprod(A; dims=1)
        @test collect(cumprod(DA; dims=2)) ≈ cumprod(A; dims=2)
        @test collect(accumulate(Base.mul_prod, DA; dims=2, init=2f0)) ≈ accumulate(Base.mul_prod, A; dims=2, init=2f0)
        @test collect(accumulate(max, DA; dims=1)) == accumulate(max, A; dims=1)
        @test collect(accumulate(+, DA; dims=2, init=1f0)) ≈ accumulate(+, A; dims=2, init=1f0)
        # Metal has no Float64
        if name != :Metal
            init = fetch(Dagger.@spawn gpu_accumulate_init(name))
            @test collect(accumulate(+, DA; dims=1, init)) ≈ accumulate(+, A; dims=1, init)
        end
        DV = rand(Blocks(4), Float32, 16)
        @test collect(cumsum(DV)) ≈ cumsum(collect(DV))
    end
end

@everywhere begin
    function isongpu(X)
        return !(X isa Array)
    end

    @kernel function fill_kernel(A, x)
        idx = @index(Global, Linear)
        A[idx] = x
    end
    function fill_thunk(A, x)
        backend = Dagger.gpu_kernel_backend()
        k = fill_kernel(backend, 8)
        k(A, x; ndrange=8)
        KernelAbstractions.synchronize(backend)
        return A, typeof(A)
    end

    @kernel function copy_kernel(B, A)
        idx = @index(Global, Linear)
        B[idx] = A[idx]
    end

    # Create a function to perform an in-place operation.
    function addarray!(x)
        x .= x .+ 1.0f0
    end
end

@testset "Datadeps never frees a device argument ($name)" for (name, scope) in GPU_SCOPES
    # Datadeps frees only slots it allocated itself. `transpose(X)` has `X`'s
    # aliasing but defaults to the host memory space, so a host task reading it
    # registers `X`'s memory there first. The device task's slot for `X` is then
    # `X` itself, which used to be recorded as a copy, and freed at region end.
    proc = only(Dagger.compatible_processors(scope))
    host = Dagger.scope(worker=1, thread=1)
    X = Dagger.move(Dagger.ThreadProc(1, 1), proc, ones(Float32, 4, 4))
    Dagger.with_options(; scope=Dagger.UnionScope(host, scope)) do
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=host size(In(transpose(X)))
            Dagger.@spawn scope=scope addarray!(InOut(X))
        end
    end
    Dagger.gpu_synchronize(proc)
    @test Dagger.with_context(()->Array(X), proc) == fill(2f0, 4, 4)
end

@everywhere begin
    # A kernel that runs for a while (milliseconds on a GPU), so that a read
    # that does not wait for it sees the zeros it started from
    @kernel function slow_fill_kernel!(A, v, spin)
        i = @index(Global, Linear)
        acc = 0f0
        for k in 1:spin
            acc += sin(Float32(k) * 1f-3)
        end
        @inbounds A[i] = v + (acc > 1f30 ? 1f0 : 0f0)
    end
    slow_fill_spin() = $USE_OPENCL ? 200 : 20_000  # PoCL runs on the CPU
    function slow_fill!(A, v)
        slow_fill_kernel!(get_backend(A), 256)(A, v, slow_fill_spin(); ndrange=length(A))
        return A
    end
    slow_filled(n, v) =
        slow_fill!(KernelAbstractions.zeros(Dagger.gpu_kernel_backend(), Float32, n), v)
end
@testset "Reads wait for a GPU task's kernels ($name)" for (name, scope) in GPU_SCOPES
    # GPU tasks return without waiting for their kernels. Every way of reading
    # a task's output must wait for them: oneAPI.jl's copies wait only for the
    # calling task's own queue, so all four of these read zeros on oneAPI
    # until Dagger ordered its queues.
    proc = only(Dagger.compatible_processors(scope))
    n = 1 << 16
    for v in 1f0:3f0
        # `fetch` moves the result to the host
        @test all(==(v), fetch(Dagger.@spawn scope=scope slow_filled(n, v)))

        # A task reading another task's result
        t = Dagger.@spawn scope=scope slow_filled(n, v)
        @test fetch(Dagger.@spawn scope=scope sum(t)) == v * n

        # The caller reading an argument a region wrote, on its own queue
        A = Dagger.move(Dagger.ThreadProc(1, 1), proc, zeros(Float32, n))
        Dagger.with_options(; scope) do
            Dagger.spawn_datadeps() do
                Dagger.@spawn slow_fill!(InOut(A), v)
            end
        end
        @test all(==(v), Array(A))

        # The documented pattern for a device value: synchronize the
        # processor, then copy in its context
        t = Dagger.@spawn scope=scope slow_filled(n, v)
        c = fetch(t; raw=true)
        Dagger.gpu_synchronize(proc)
        @test all(==(v), Dagger.with_context(()->Array(fetch(c)), proc))
    end
end

@testset "copyto! from a host array into device tiles ($name)" for (name, scope) in GPU_SCOPES
    # Each source tile is a view of the host array, and a GPU backend's
    # host-to-device `move!` must upload it in bulk rather than element by
    # element (which scalar indexing forbids). Vectors give contiguous views,
    # uneven 2D tiles strided ones.
    v = Float32.(1:8)
    U = reshape(Float32.(1:35), 7, 5)
    Dagger.with_options(; scope) do
        vd = zeros(Blocks(4), Float32, 8)
        copyto!(vd, v)
        @test collect(vd) == v
        Ud = zeros(Blocks(3, 2), Float32, 7, 5)
        copyto!(Ud, U)
        @test collect(Ud) == U
        @test all(c -> !(Dagger.chunktype(fetch(c; raw=true)) <: Array), Ud.chunks)
    end
end

@everywhere begin
    chunkview_gpu_inc!(x) = (x .+= 1f0; nothing)
    chunkview_gpu_dbl!(x) = (x .*= 2f0; nothing)
    chunkview_gpu_sum(x) = sum(Array(x))
end
@testset "Datadeps views of a device-resident chunk ($name, hierarchical=$hier)" for (name, scope) in GPU_SCOPES, hier in (false, true)
    # A `ChunkView` reports the memory space of the chunk it views, here a
    # device. Overlapping device writes and a host read through views must
    # be ordered, and the writes must land in the original device tile.
    host = Dagger.scope(worker=1, thread=1)
    Dagger.with_options(; scope=Dagger.UnionScope(host, scope)) do
        D = Dagger.with_options(; scope) do
            zeros(Blocks(4, 4), Float32, 4, 4)
        end
        c = fetch(only(D.chunks); raw=true)
        @test !(Dagger.chunktype(c) <: Array)
        local r1, r2
        Dagger.with(Dagger.DATADEPS_HIERARCHICAL => hier) do
            Dagger.spawn_datadeps() do
                Dagger.@spawn scope=scope chunkview_gpu_inc!(InOut(view(c, 1:2, :)))
                r1 = Dagger.@spawn scope=host chunkview_gpu_sum(In(view(c, 2:3, :)))
                Dagger.@spawn scope=scope chunkview_gpu_dbl!(InOut(view(c, 2:4, :)))
                r2 = Dagger.@spawn scope=scope chunkview_gpu_sum(In(c))
            end
        end
        expected = Float32[1 1 1 1; 2 2 2 2; 0 0 0 0; 0 0 0 0]
        @test fetch(r1) == 4f0
        @test fetch(r2) == sum(expected)
        @test collect(D) == expected
        @test !(Dagger.chunktype(fetch(only(D.chunks); raw=true)) <: Array)
    end
end

function generate_thunks()
    as = [Dagger.spawn(x->x+1, 1) for i in 1:10]
    Dagger.spawn((xs...)->[sum(xs)], as...)
end

@test (!USE_CUDA || Dagger.gpu_can_compute(:CUDA)) &&
      (!USE_ROCM || Dagger.gpu_can_compute(:ROC)) &&
      (!USE_ONEAPI || Dagger.gpu_can_compute(:oneAPI)) &&
      (!USE_METAL || Dagger.gpu_can_compute(:Metal))

# A rectangular matrix whose final diagonal tile is not square solves against
# a view of that tile's leading square, which must still reach device BLAS.
# Pivoted only (NoPivot LU scalar-indexes device tiles); Metal and OpenCL do
# not run GPU LU. Some Intel GPUs lack Float64, so the element type follows the
# selected device; the reference factorization uses the same type.
@testset "Rectangular LU with a non-square diagonal tile ($name)" for (name, scope) in GPU_SCOPES
    name in (:CUDA, :ROCm, :oneAPI) || continue
    T = Dagger.with_options(; scope) do
        fetch(Dagger.@spawn gpu_supports_fp64(name)) ? Float64 : Float32
    end
    for (m, n, part) in ((6, 10, Blocks(4, 4)), (10, 6, Blocks(4, 4)),
                         (9, 13, Blocks(4, 5)), (13, 9, Blocks(5, 4)))
        A = rand(T, m, n)
        DA = DArray(A, part)
        Fr = lu(A, RowMaximum())
        Dagger.with_options(; scope) do
            F = lu(DA, RowMaximum())
            @test collect(F.L) ≈ Fr.L
            @test collect(F.U) ≈ Fr.U
            @test F.p == Fr.p
        end
    end
end

@testset "CPU" begin
    @testset "KernelAbstractions" begin
        A = rand(Float32, 8)
        DA, T = fetch(Dagger.@spawn fill_thunk(A, 2.3f0))
        @test all(DA .== 2.3f0)
        @test T <: Array

        A = rand(Float64, 128)
        B = zeros(Float64, 128)
        Dagger.with_options(scope=Dagger.scope(worker=1,thread=1)) do
            fetch(Dagger.@spawn Kernel(copy_kernel)(B, A; ndrange=length(A)))
            Dagger.gpu_synchronize(:CPU)
        end
        @test all(B .== A)
    end
end

@testset "CUDA" begin
    if !Dagger.gpu_can_compute(:CUDA)
        @warn "No CUDA devices available, skipping tests"
    else
        @test Dagger.gpu_processor(:CUDA) === Dagger.CuArrayDeviceProc
        ndevices = length(collect(CUDA.devices()))
        gpu_configs = Any[1]
        if ndevices > 1
            push!(gpu_configs, 2)
        end
        single_gpu_configs = copy(gpu_configs)
        push!(gpu_configs, :all)

        @testset "Arrays (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(cuda_gpus=(gpu == :all ? Colon() : [gpu]))

            b = generate_thunks()
            c = Dagger.with_options(;scope) do
                @test fetch(Dagger.@spawn isongpu(b))
                Dagger.@spawn sum(b)
            end
            @test !fetch(Dagger.@spawn isongpu(b))
            @test fetch(Dagger.@spawn identity(c)) == 20
        end

        @testset "KernelAbstractions (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(cuda_gpus=(gpu == :all ? Colon() : [gpu]))
            local_scope = Dagger.scope(worker=1, cuda_gpus=(gpu == :all ? Colon() : [gpu]))

            A = rand(Float32, 8)
            DA, T = Dagger.with_options(;scope) do
                fetch(Dagger.@spawn fill_thunk(A, 2.3f0))
            end
            @test all(DA .== 2.3f0)
            @test T <: CuArray

            if gpu != :all
                local A, B
                CUDA.device!(gpu-1) do
                    A = CUDA.rand(128)
                    B = CUDA.zeros(128)
                end
                Dagger.with_options(;scope=local_scope) do
                    fetch(Dagger.@spawn Kernel(copy_kernel)(B, A; ndrange=length(A)))
                    Dagger.gpu_synchronize(:CUDA)
                end
                CUDA.device!(gpu-1) do
                    @test all(B .== A)
                end
            end
        end

        @testset "DArray Allocation (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(cuda_gpu=gpu)

            DA_cpu = rand(Blocks(4, 4), 8, 8)
            Dagger.with_options(;scope) do
                DA_gpu = similar(DA_cpu)
                for chunk in DA_gpu.chunks
                    chunk = fetch(chunk; raw=true)
                    @test chunk isa Dagger.Chunk{<:CuArray}
                    @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                        devs = collect(CUDA.devices())
                        arr = Dagger.MemPool.poolget(chunk.handle)
                        return CUDA.device(arr) == devs[gpu]
                    end
                end

                for fn in (rand, randn, ones, zeros)
                    DA = rand(Blocks(4, 4), 8, 8)
                    for chunk in DA.chunks
                        chunk = fetch(chunk; raw=true)
                        @test chunk isa Dagger.Chunk{<:CuArray}
                        @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                            devs = collect(CUDA.devices())
                            arr = Dagger.MemPool.poolget(chunk.handle)
                            return CUDA.device(arr) == devs[gpu]
                        end
                    end
                end
            end
        end

        # Two GPUs of one process: copies between them take the peer-copy
        # path on a separate copy stream, ordered only against the producers
        # and prior users of the allocations involved. Each case below would
        # read stale or overwritten data if one of those orderings were lost.
        ndevices > 1 && @testset "Cross-GPU copies, one process ($(nameof(typeof(sched))))" for sched in
                cross_gpu_schedulers()
            g1 = Dagger.scope(worker=1, cuda_gpu=1)
            g2 = Dagger.scope(worker=1, cuda_gpu=2)
            local_scope = Dagger.scope(worker=1, cuda_gpus=[1, 2])
            # A region plans over its ambient scope's processors
            region(f) = Dagger.with_options(; scope=local_scope) do
                Dagger.spawn_datadeps(f; scheduler=sched)
            end
            n = 1024

            # Writes alternating between the GPUs: each pulls the other's write
            A = zeros(Float32, n, n)
            region() do
                for i in 1:8
                    Dagger.@spawn scope=(isodd(i) ? g1 : g2) addarray!(InOut(A))
                end
            end
            @test all(==(8f0), A)

            # A writer on one GPU racing readers of its previous value on the
            # other: each reader must see exactly the preceding write, and the
            # next write (and the next copy into the reader's replica) must
            # wait for the read
            A = zeros(Float32, n, n)
            Bs = [zeros(Float32, n, n) for _ in 1:6]
            region() do
                for i in 1:6
                    Dagger.@spawn scope=g1 addarray!(InOut(A))
                    Dagger.@spawn scope=g2 copyto!(Out(Bs[i]), In(A))
                end
            end
            @test all(i->all(==(Float32(i)), Bs[i]), 1:6)
            @test all(==(6f0), A)

            # Strided views: many short spans, packed on each side
            A = zeros(Float32, n, n)
            V = view(A, 1:(n ÷ 2), :)
            region() do
                for i in 1:4
                    Dagger.@spawn scope=(isodd(i) ? g1 : g2) addarray!(InOut(V))
                end
            end
            @test all(==(4f0), A[1:(n ÷ 2), :])
            @test all(iszero, A[(n ÷ 2 + 1):end, :])

            # Tiled GEMM across both GPUs, repeated on the same operands
            DA = rand(Blocks(256, 256), Float32, 1024, 1024)
            DB = rand(Blocks(256, 256), Float32, 1024, 1024)
            DC = zeros(Blocks(256, 256), Float32, 1024, 1024)
            ref = collect(DA) * collect(DB)
            Dagger.with(Dagger.DATADEPS_SCHEDULER => sched) do
                Dagger.with_options(; scope=local_scope) do
                    for _ in 1:3
                        mul!(DC, DA, DB)
                        @test collect(DC) ≈ ref
                    end
                end
            end
        end

        @testset "Datadeps (GPU $gpu)" for gpu in gpu_configs
            local_scope = Dagger.scope(worker=1, cuda_gpus=(gpu == :all ? Colon() : [gpu]))

            DA = rand(Blocks(4, 4), 8, 8)
            DB = rand(Blocks(4, 4), 8, 8)

            # In-place Matmul
            DC = zeros(Blocks(4, 4), 8, 8)
            Dagger.with_options(;scope=local_scope) do
                mul!(DC, DA, DB)
            end
            @test collect(DC) ≈ collect(DA) * collect(DB)

            # Out-of-place Matmul
            Dagger.with_options(;scope=local_scope) do
                @test collect(DA * DB) ≈ collect(DA) * collect(DB)
            end

            # Matrix addition / subtraction
            Dagger.with_options(;scope=local_scope) do
                @test collect(DA + DB) == collect(DA) + collect(DB)
                @test collect(DA - DB) == collect(DA) - collect(DB)
            end

            # Vector addition / subtraction
            Da = rand(Blocks(4), 8)
            Db_vec = rand(Blocks(4), 8)
            Dagger.with_options(;scope=local_scope) do
                @test collect(Da + Db_vec) == collect(Da) + collect(Db_vec)
                @test collect(Da - Db_vec) == collect(Da) - collect(Db_vec)
            end

            # Out-of-place Cholesky
            A = rand(8, 8)
            A = A * A'
            A[diagind(A)] .+= size(A, 1)
            DA = DArray(A, Blocks(4, 4))
            Dagger.with_options(;scope=local_scope) do
                @test collect(cholesky(DA).U) ≈ cholesky(collect(DA)).U
            end

            # Out-of-place LU
            A = rand(8, 8)
            DA = DArray(A, Blocks(4, 4))
            Dagger.with_options(;scope=local_scope) do
                lu_DA = lu(DA, RowMaximum())
                L_DA = collect(lu_DA.L)
                U_DA = collect(lu_DA.U)
                P_DA = collect(lu_DA.P)
                @test P_DA * A ≈ L_DA * U_DA rtol=1e-5
            end

            # ldiv! with DVector RHS — LU
            A = rand(8, 8)
            b = rand(8)
            b_ref = copy(b)
            DA = DArray(A, Blocks(4, 4))
            Db = DArray(b, Blocks(4))
            lu_ref = lu(A, RowMaximum())
            LinearAlgebra.ldiv!(lu_ref, b_ref)
            Dagger.with_options(;scope=local_scope) do
                lu_DA = lu(DA, RowMaximum())
                LinearAlgebra.ldiv!(lu_DA, Db)
            end
            @test collect(Db) ≈ b_ref rtol=1e-5

            # ldiv! with DVector RHS — Cholesky
            A = rand(8, 8)
            A = A * A'
            A[diagind(A)] .+= size(A, 1)
            b = rand(8)
            b_ref = copy(b)
            DA = DArray(A, Blocks(4, 4))
            Db = DArray(b, Blocks(4))
            chol_ref = cholesky(A)
            LinearAlgebra.ldiv!(chol_ref, b_ref)
            Dagger.with_options(;scope=local_scope) do
                chol_DA = cholesky(DA)
                LinearAlgebra.ldiv!(chol_DA, Db)
            end
            @test collect(Db) ≈ b_ref rtol=1e-5
        end

        @testset "Sparse DArray (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(worker=1, cuda_gpu=gpu)
            CUDAExt = Base.get_extension(Dagger, :CUDAExt)
            check_tile = chunk -> begin
                v = Dagger.MemPool.poolget(chunk.handle)
                return v isa Dagger.DSparseArray &&
                       v.mat isa CUDA.CUSPARSE.CuSparseMatrixCSC &&
                       chunk.space isa CUDAExt.CUDAVRAMMemorySpace
            end
            test_sparse_darray(; scope, check_tile)
            test_sparse_solvers(; scope, check_tile)
            test_sparse_bare_args(; scope, T=Float32)
        end
    end
end

@testset "ROCm" begin
    if !Dagger.gpu_can_compute(:ROC)
        @warn "No ROCm devices available, skipping tests"
    else
        @test Dagger.gpu_processor(:ROC) === Dagger.ROCArrayDeviceProc
        ndevices = length(AMDGPU.devices())
        gpu_configs = Any[1]
        if ndevices > 1
            push!(gpu_configs, 2)
        end
        single_gpu_configs = copy(gpu_configs)
        push!(gpu_configs, :all)

        @testset "Arrays (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(rocm_gpus=(gpu == :all ? Colon() : [gpu]))

            b = generate_thunks()
            c = Dagger.with_options(;scope) do
                @test fetch(Dagger.@spawn isongpu(b))
                Dagger.@spawn sum(b)
            end
            @test !fetch(Dagger.@spawn isongpu(b))
            @test fetch(Dagger.@spawn identity(c)) == 20
        end

        @testset "KernelAbstractions (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(rocm_gpus=(gpu == :all ? Colon() : [gpu]))
            local_scope = Dagger.scope(worker=1, rocm_gpus=(gpu == :all ? Colon() : [gpu]))

            A = rand(Float32, 8)
            DA, T = Dagger.with_options(;scope) do
                fetch(Dagger.@spawn fill_thunk(A, 2.3f0))
            end
            @test all(DA .== 2.3f0)
            @test T <: ROCArray

            if gpu != :all
                local A, B
                # ROCArray(rand(...)) not AMDGPU.rand: rocRAND RNG finalizers can error at
                # process exit ("handle not managed by cache") when context/cache order differs.
                AMDGPU.device!(AMDGPU.devices()[gpu]) do
                    A = ROCArray(rand(Float32, 128))
                    B = AMDGPU.zeros(128)
                end
                Dagger.with_options(;scope=local_scope) do
                    fetch(Dagger.@spawn Kernel(copy_kernel)(B, A; ndrange=length(A)))
                    Dagger.gpu_synchronize(:ROC)
                end
                AMDGPU.device!(AMDGPU.devices()[gpu]) do
                    @test all(B .== A)
                end
            end
        end

        @testset "DArray Allocation (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(rocm_gpu=gpu)

            DA_cpu = rand(Blocks(4, 4), 8, 8)
            Dagger.with_options(;scope) do
                DA_gpu = similar(DA_cpu)
                for chunk in DA_gpu.chunks
                    chunk = fetch(chunk; raw=true)
                    @test chunk isa Dagger.Chunk{<:ROCArray}
                    @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                        devs = collect(AMDGPU.devices())
                        arr = Dagger.MemPool.poolget(chunk.handle)
                        return AMDGPU.device(arr) == devs[gpu]
                    end
                end

                for fn in (rand, randn, ones, zeros)
                    DA = rand(Blocks(4, 4), 8, 8)
                    for chunk in DA.chunks
                        chunk = fetch(chunk; raw=true)
                        @test chunk isa Dagger.Chunk{<:ROCArray}
                        @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                            devs = collect(AMDGPU.devices())
                            arr = Dagger.MemPool.poolget(chunk.handle)
                            return AMDGPU.device(arr) == devs[gpu]
                        end
                    end
                end
            end
        end

        # Two GPUs of one process: see the CUDA testset of the same name
        ndevices > 1 && @testset "Cross-GPU copies, one process ($(nameof(typeof(sched))))" for sched in
                cross_gpu_schedulers()
            g1 = Dagger.scope(worker=1, rocm_gpu=1)
            g2 = Dagger.scope(worker=1, rocm_gpu=2)
            local_scope = Dagger.scope(worker=1, rocm_gpus=[1, 2])
            region(f) = Dagger.with_options(; scope=local_scope) do
                Dagger.spawn_datadeps(f; scheduler=sched)
            end
            n = 1024

            # Writes alternating between the GPUs: each pulls the other's write
            A = zeros(Float32, n, n)
            region() do
                for i in 1:8
                    Dagger.@spawn scope=(isodd(i) ? g1 : g2) addarray!(InOut(A))
                end
            end
            @test all(==(8f0), A)

            # A writer on one GPU racing readers of its previous value on the
            # other
            A = zeros(Float32, n, n)
            Bs = [zeros(Float32, n, n) for _ in 1:6]
            region() do
                for i in 1:6
                    Dagger.@spawn scope=g1 addarray!(InOut(A))
                    Dagger.@spawn scope=g2 copyto!(Out(Bs[i]), In(A))
                end
            end
            @test all(i->all(==(Float32(i)), Bs[i]), 1:6)
            @test all(==(6f0), A)

            # Strided views: many short spans, packed on each side
            A = zeros(Float32, n, n)
            V = view(A, 1:(n ÷ 2), :)
            region() do
                for i in 1:4
                    Dagger.@spawn scope=(isodd(i) ? g1 : g2) addarray!(InOut(V))
                end
            end
            @test all(==(4f0), A[1:(n ÷ 2), :])
            @test all(iszero, A[(n ÷ 2 + 1):end, :])

            # Tiled GEMM across both GPUs, repeated on the same operands
            DA = rand(Blocks(256, 256), Float32, 1024, 1024)
            DB = rand(Blocks(256, 256), Float32, 1024, 1024)
            DC = zeros(Blocks(256, 256), Float32, 1024, 1024)
            ref = collect(DA) * collect(DB)
            Dagger.with(Dagger.DATADEPS_SCHEDULER => sched) do
                Dagger.with_options(; scope=local_scope) do
                    for _ in 1:3
                        mul!(DC, DA, DB)
                        @test collect(DC) ≈ ref
                    end
                end
            end
        end

        @testset "Datadeps (GPU $gpu)" for gpu in gpu_configs
            local_scope = Dagger.scope(worker=1, rocm_gpus=(gpu == :all ? Colon() : [gpu]))

            DA = rand(Blocks(4, 4), 8, 8)
            DB = rand(Blocks(4, 4), 8, 8)

            # In-place Matmul
            DC = zeros(Blocks(4, 4), 8, 8)
            Dagger.with_options(;scope=local_scope) do
                mul!(DC, DA, DB)
            end
            @test collect(DC) ≈ collect(DA) * collect(DB)

            # Out-of-place Matmul
            Dagger.with_options(;scope=local_scope) do
                @test collect(DA * DB) ≈ collect(DA) * collect(DB)
            end

            # Matrix addition / subtraction
            Dagger.with_options(;scope=local_scope) do
                @test collect(DA + DB) == collect(DA) + collect(DB)
                @test collect(DA - DB) == collect(DA) - collect(DB)
            end

            # Vector addition / subtraction
            Da = rand(Blocks(4), 8)
            Db_vec = rand(Blocks(4), 8)
            Dagger.with_options(;scope=local_scope) do
                @test collect(Da + Db_vec) == collect(Da) + collect(Db_vec)
                @test collect(Da - Db_vec) == collect(Da) - collect(Db_vec)
            end

            # Out-of-place Cholesky
            A = rand(8, 8)
            A = A * A'
            A[diagind(A)] .+= size(A, 1)
            DA = DArray(A, Blocks(4, 4))
            Dagger.with_options(;scope=local_scope) do
                @test collect(cholesky(DA).U) ≈ cholesky(collect(DA)).U
            end

            # Out-of-place LU
            A = rand(8, 8)
            DA = DArray(A, Blocks(4, 4))
            Dagger.with_options(;scope=local_scope) do
                lu_DA = lu(DA, RowMaximum())
                L_DA = collect(lu_DA.L)
                U_DA = collect(lu_DA.U)
                P_DA = collect(lu_DA.P)
                @test P_DA * A ≈ L_DA * U_DA rtol=1e-5
            end

            # ldiv! with DVector RHS — LU
            A = rand(8, 8)
            b = rand(8)
            b_ref = copy(b)
            DA = DArray(A, Blocks(4, 4))
            Db = DArray(b, Blocks(4))
            lu_ref = lu(A, RowMaximum())
            LinearAlgebra.ldiv!(lu_ref, b_ref)
            Dagger.with_options(;scope=local_scope) do
                lu_DA = lu(DA, RowMaximum())
                LinearAlgebra.ldiv!(lu_DA, Db)
            end
            @test collect(Db) ≈ b_ref rtol=1e-5

            # ldiv! with DVector RHS — Cholesky
            A = rand(8, 8)
            A = A * A'
            A[diagind(A)] .+= size(A, 1)
            b = rand(8)
            b_ref = copy(b)
            DA = DArray(A, Blocks(4, 4))
            Db = DArray(b, Blocks(4))
            chol_ref = cholesky(A)
            LinearAlgebra.ldiv!(chol_ref, b_ref)
            Dagger.with_options(;scope=local_scope) do
                chol_DA = cholesky(DA)
                LinearAlgebra.ldiv!(chol_DA, Db)
            end
            @test collect(Db) ≈ b_ref rtol=1e-5
        end

        @testset "Sparse DArray (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(worker=1, rocm_gpu=gpu)
            ROCExt = Base.get_extension(Dagger, :ROCExt)
            check_tile = chunk -> begin
                v = Dagger.MemPool.poolget(chunk.handle)
                return v isa Dagger.DSparseArray &&
                       v.mat isa AMDGPU.rocSPARSE.ROCSparseMatrixCSC &&
                       chunk.space isa ROCExt.ROCVRAMMemorySpace
            end
            test_sparse_darray(; scope, check_tile)
            test_sparse_solvers(; scope, check_tile)
            test_sparse_bare_args(; scope, T=Float32)
        end
    end
end

if Dagger.gpu_can_compute(:oneAPI)
    # `@eval` defers expanding `@oneapi` until oneAPI.jl is known to be loaded
    @eval begin
        function onemkl_slow_add_kernel!(C, v, spin)
            i = oneAPI.get_global_id()
            acc = 0f0
            for k in 1:spin
                acc += sin(Float32(k) * 1f-3)
            end
            if i <= length(C)
                @inbounds C[i] += v + (acc > 1f30 ? 1f0 : 0f0)
            end
            return
        end
        # Ends with work still running on the task queue's oneMKL companion
        # queue, and oneAPI.jl's `mkl_dirty` flag set
        function onemkl_then_pending(A, B, v)
            C = A * B  # oneMKL GEMM: sets `mkl_dirty`
            q = oneAPI.global_queue(oneAPI.context(), oneAPI.device())
            @oneapi items=256 groups=cld(length(C), 256) queue=q onemkl_slow_add_kernel!(C, v, 20_000)
            return C
        end
    end
end
@testset "oneAPI" begin
    if !Dagger.gpu_can_compute(:oneAPI)
        @warn "No oneAPI devices available, skipping tests"
    else
        @test Dagger.gpu_processor(:oneAPI) === Dagger.oneArrayDeviceProc
        ndevices = length(oneAPI.devices())
        gpu_configs = Any[1]
        if ndevices > 1
            push!(gpu_configs, 2)
        end
        single_gpu_configs = copy(gpu_configs)
        push!(gpu_configs, :all)

        @testset "Arrays (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(intel_gpus=(gpu == :all ? Colon() : [gpu]))

            b = generate_thunks()
            c = Dagger.with_options(;scope) do
                @test fetch(Dagger.@spawn isongpu(b))
                Dagger.@spawn sum(b)
            end
            @test !fetch(Dagger.@spawn isongpu(b))
            @test fetch(Dagger.@spawn identity(c)) == 20
        end

        @testset "KernelAbstractions (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(intel_gpus=(gpu == :all ? Colon() : [gpu]))
            local_scope = Dagger.scope(worker=1, intel_gpus=(gpu == :all ? Colon() : [gpu]))

            A = rand(Float32, 8)
            DA, T = Dagger.with_options(;scope) do
                fetch(Dagger.@spawn fill_thunk(A, 2.3f0))
            end
            @test all(DA .== 2.3f0)
            @test T <: oneArray

            if gpu != :all
                local A, B
                old_dev = oneAPI.device()
                oneAPI.device!(oneAPI.devices()[gpu])
                A = oneAPI.rand(Float32, 128)
                B = oneAPI.zeros(Float32, 128)
                oneAPI.device!(old_dev)
                Dagger.with_options(;scope=local_scope) do
                    fetch(Dagger.@spawn Kernel(copy_kernel)(B, A; ndrange=length(A)))
                    Dagger.gpu_synchronize(:oneAPI)
                end
                old_dev = oneAPI.device()
                oneAPI.device!(oneAPI.devices()[gpu])
                @test all(B .== A)
                oneAPI.device!(old_dev)
            end
        end

        @testset "DArray Allocation (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(intel_gpu=gpu)

            DA_cpu = rand(Blocks(4, 4), Float32, 8, 8)
            Dagger.with_options(;scope) do
                DA_gpu = similar(DA_cpu)
                for chunk in DA_gpu.chunks
                    chunk = fetch(chunk; raw=true)
                    @test chunk isa Dagger.Chunk{<:oneArray}
                    @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                        devs = collect(oneAPI.devices())
                        arr = Dagger.MemPool.poolget(chunk.handle)
                        return oneAPI.device(arr) == devs[gpu]
                    end
                end

                for fn in (rand, randn, ones, zeros)
                    DA = rand(Blocks(4, 4), Float32, 8, 8)
                    for chunk in DA.chunks
                        chunk = fetch(chunk; raw=true)
                        @test chunk isa Dagger.Chunk{<:oneArray}
                        @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                            devs = collect(oneAPI.devices())
                            arr = Dagger.MemPool.poolget(chunk.handle)
                            return oneAPI.device(arr) == devs[gpu]
                        end
                    end
                end
            end
        end

        @testset "Datadeps (GPU $gpu)" for gpu in gpu_configs
            local_scope = Dagger.scope(worker=1, intel_gpus=(gpu == :all ? Colon() : [gpu]))

            DA = rand(Blocks(4, 4), Float32, 8, 8)
            DB = rand(Blocks(4, 4), Float32, 8, 8)

            # In-place Matmul
            DC = zeros(Blocks(4, 4), Float32, 8, 8)
            Dagger.with_options(;scope=local_scope) do
                mul!(DC, DA, DB)
            end
            @test collect(DC) ≈ collect(DA) * collect(DB)

            # Out-of-place Matmul
            Dagger.with_options(;scope=local_scope) do
                @test collect(DA * DB) ≈ collect(DA) * collect(DB)
            end

            # Matrix addition / subtraction
            Dagger.with_options(;scope=local_scope) do
                @test collect(DA + DB) == collect(DA) + collect(DB)
                @test collect(DA - DB) == collect(DA) - collect(DB)
            end

            # Vector addition / subtraction
            Da = rand(Blocks(4), Float32, 8)
            Db_vec = rand(Blocks(4), Float32, 8)
            Dagger.with_options(;scope=local_scope) do
                @test collect(Da + Db_vec) == collect(Da) + collect(Db_vec)
                @test collect(Da - Db_vec) == collect(Da) - collect(Db_vec)
            end

            # Out-of-place Cholesky
            A = rand(Float32, 8, 8)
            A = A * A'
            A[diagind(A)] .+= size(A, 1)
            DA = DArray(A, Blocks(4, 4))
            Dagger.with_options(;scope=local_scope) do
                @test collect(cholesky(DA).U) ≈ cholesky(collect(DA)).U
            end

            # Out-of-place LU
            A = rand(Float32, 8, 8)
            DA = DArray(A, Blocks(4, 4))
            Dagger.with_options(;scope=local_scope) do
                lu_DA = lu(DA, RowMaximum())
                L_DA = collect(lu_DA.L)
                U_DA = collect(lu_DA.U)
                P_DA = collect(lu_DA.P)
                @test P_DA * A ≈ L_DA * U_DA rtol=1e-5
            end

            # ldiv! with DVector RHS — LU
            A = rand(Float32, 8, 8)
            b = rand(Float32, 8)
            b_ref = copy(b)
            DA = DArray(A, Blocks(4, 4))
            Db = DArray(b, Blocks(4))
            lu_ref = lu(A, RowMaximum())
            LinearAlgebra.ldiv!(lu_ref, b_ref)
            Dagger.with_options(;scope=local_scope) do
                lu_DA = lu(DA, RowMaximum())
                LinearAlgebra.ldiv!(lu_DA, Db)
            end
            @test collect(Db) ≈ b_ref rtol=1e-5

            # ldiv! with DVector RHS — Cholesky
            A = rand(Float32, 8, 8)
            A = A * A'
            A[diagind(A)] .+= size(A, 1)
            b = rand(Float32, 8)
            b_ref = copy(b)
            DA = DArray(A, Blocks(4, 4))
            Db = DArray(b, Blocks(4))
            chol_ref = cholesky(A)
            LinearAlgebra.ldiv!(chol_ref, b_ref)
            Dagger.with_options(;scope=local_scope) do
                chol_DA = cholesky(DA)
                LinearAlgebra.ldiv!(chol_DA, Db)
            end
            @test collect(Db) ≈ b_ref rtol=1e-5
        end

        @testset "Sparse DArray (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(worker=1, intel_gpu=gpu)
            IntelExt = Base.get_extension(Dagger, :IntelExt)
            check_tile = chunk -> begin
                v = Dagger.MemPool.poolget(chunk.handle)
                return v isa Dagger.DSparseArray &&
                       v.mat isa Dagger.DeviceSparseMatrixCSC &&
                       chunk.space isa IntelExt.IntelVRAMMemorySpace
            end
            test_sparse_darray(; scope, check_tile)
            test_sparse_solvers(; scope, check_tile)
            test_sparse_bare_args(; scope, T=Float32)
        end

        @testset "oneMKL work pending when a task ends (GPU $gpu)" for gpu in single_gpu_configs
            # oneMKL runs on a companion command queue of the task's queue,
            # which the task's queue does not wait for, so a task's end must
            # also cover work still running there (`record_end!`). No oneMKL
            # call leaves such work in oneAPI.jl 2.9: its oneMKL wrappers wait
            # on the host for their own work. A slow kernel submitted to that
            # queue after a GEMM stands in for it: it is still running when
            # the task returns, with `mkl_dirty` set.
            # N.B. On an Arc Pro B60 these reads also pass without
            # `record_end!`'s wait: that device does not complete the task
            # queue's end event until the companion queue's kernel has
            # finished. Only a device that runs the two concurrently can
            # catch a missing wait here.
            scope = Dagger.scope(worker=1, intel_gpu=gpu)
            proc = only(Dagger.compatible_processors(scope))
            Ah = rand(Float32, 256, 256)
            Bh = rand(Float32, 256, 256)
            A = Dagger.move(Dagger.ThreadProc(1, 1), proc, Ah)
            B = Dagger.move(Dagger.ThreadProc(1, 1), proc, Bh)
            for v in 1f0:3f0
                ref = Ah * Bh .+ v
                # oneAPI.jl does not keep the command list `@oneapi queue=...`
                # submits alive until it has run
                GC.enable(false)
                try
                    # `fetch` moves the result to the host
                    @test isapprox(fetch(Dagger.@spawn scope=scope onemkl_then_pending(A, B, v)), ref; rtol=1e-4)

                    # A task reading another task's result
                    t = Dagger.@spawn scope=scope onemkl_then_pending(A, B, v)
                    @test isapprox(fetch(Dagger.@spawn scope=scope sum(t)), sum(ref); rtol=1e-3)
                finally
                    GC.enable(true)
                end
            end
        end
    end
end

@testset "Metal" begin
    if !Dagger.gpu_can_compute(:Metal)
        @warn "No Metal devices available, skipping tests"
    else
        @test Dagger.gpu_processor(:Metal) === Dagger.MtlArrayDeviceProc
        b = generate_thunks()
        c = Dagger.with_options(;scope=Dagger.scope(metal_gpu=1)) do
            @test fetch(Dagger.@spawn isongpu(b))
            Dagger.@spawn sum(b)
        end
        @test !fetch(Dagger.@spawn isongpu(b))
        @test fetch(Dagger.@spawn identity(c)) == 20

        @testset "KernelAbstractions" begin
            scope = Dagger.scope(metal_gpu=1)
            local_scope = Dagger.scope(worker=1, metal_gpu=1)

            A = rand(Float32, 8)
            DA, T = Dagger.with_options(;scope) do
                fetch(Dagger.@spawn fill_thunk(A, 2.3f0))
            end
            @test all(DA .== 2.3f0)
            @test T <: MtlArray

            A = Metal.rand(128)
            B = Metal.zeros(128)
            Dagger.with_options(;scope=local_scope) do
                fetch(Dagger.@spawn Kernel(copy_kernel)(B, A; ndrange=length(A)))
                Dagger.gpu_synchronize(:Metal)
            end
            @test all(B .== A)
        end

        @testset "DArray Allocation" begin
            gpu = 1
            # FIXME: Multi-worker serialization is broken
            scope = Dagger.scope(worker=1, metal_gpu=gpu)

            DA_cpu = rand(Blocks(4, 4), Float32, 8, 8)
            Dagger.with_options(;scope) do
                DA_gpu = similar(DA_cpu)
                for chunk in DA_gpu.chunks
                    chunk = fetch(chunk; raw=true)
                    @test chunk isa Dagger.Chunk{<:MtlArray}
                    @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                        devs = collect(Metal.devices())
                        arr = Dagger.MemPool.poolget(chunk.handle)
                        return Metal.device(arr) == devs[gpu]
                    end
                end

                for fn in (rand, randn, ones, zeros)
                    DA = rand(Blocks(4, 4), Float32, 8, 8)
                    for chunk in DA.chunks
                        chunk = fetch(chunk; raw=true)
                        @test chunk isa Dagger.Chunk{<:MtlArray}
                        @test remotecall_fetch(chunk.handle.owner, chunk) do chunk
                            devs = collect(Metal.devices())
                            arr = Dagger.MemPool.poolget(chunk.handle)
                            return Metal.device(arr) == devs[gpu]
                        end
                    end
                end
            end
        end

        #= FIXME: Requires more generic matmul, missing Cholesky methods
        @testset "Datadeps" begin
            local_scope = Dagger.scope(worker=1, metal_gpu=1)

            DA = rand(Blocks(4, 4), Float32, 8, 8)
            DB = rand(Blocks(4, 4), Float32, 8, 8)

            # In-place Matmul
            DC = zeros(Blocks(4, 4), Float32, 8, 8)
            Dagger.with_options(;scope=local_scope) do
                mul!(DC, DA, DB)
            end
            @test collect(DC) ≈ collect(DA) * collect(DB)

            # Out-of-place Matmul
            Dagger.with_options(;scope=local_scope) do
                @test collect(DA * DB) ≈ collect(DA) * collect(DB)
            end

            # Out-of-place Cholesky
            A = rand(Float32, 8, 8)
            A = A * A'
            A[diagind(A)] .+= size(A, 1)
            DA = DArray(A, Blocks(4, 4))
            Dagger.with_options(;scope=local_scope) do
                @test collect(cholesky(DA).U) ≈ cholesky(collect(DA)).U
            end
        end
        =#

        @testset "In-place operations" begin
            # Create a page-aligned array.
            dims = (2, 2)
            T = Float32
            pagesize = ccall(:getpagesize, Cint, ())
            addr = Ref(C_NULL)

            ccall(
                :posix_memalign,
                Cint,
                (Ptr{Ptr{Cvoid}}, Csize_t, Csize_t), addr,
                pagesize,
                prod(dims) * sizeof(T)
            )

            array = unsafe_wrap(
                Array{T, length(dims)},
                reinterpret(Ptr{T}, addr[]),
                dims,
                own = false
            )

            # Initialize the array.
            array[1, 1] = 1
            array[1, 2] = 2
            array[2, 1] = 3
            array[2, 2] = 4

            # Perform the computation only on a local `MtlArrayDeviceProc`
            t = Dagger.@spawn scope=Dagger.scope(worker=1, metal_gpu=1) addarray!(array)

            # Fetch and check the results.
            ret = fetch(t)

            @test ret[1, 1] == 2.0f0
            @test ret[1, 2] == 3.0f0
            @test ret[2, 1] == 4.0f0
            @test ret[2, 2] == 5.0f0

            # Check if the operation happened in-place.
            @test_broken array[1, 1] == 2.0f0
            @test_broken array[1, 2] == 3.0f0
            @test_broken array[2, 1] == 4.0f0
            @test_broken array[2, 2] == 5.0f0
        end

        @testset "Sparse DArray" begin
            scope = Dagger.scope(worker=1, metal_gpu=1)
            MetalExt = Base.get_extension(Dagger, :MetalExt)
            check_tile = chunk -> begin
                v = Dagger.MemPool.poolget(chunk.handle)
                return v isa Dagger.DSparseArray &&
                       v.mat isa Dagger.DeviceSparseMatrixCSC &&
                       chunk.space isa MetalExt.MetalVRAMMemorySpace
            end
            test_sparse_darray(; scope, check_tile)
            test_sparse_solvers(; scope, check_tile)
            test_sparse_bare_args(; scope, T=Float32)
        end
    end
end

@testset "OpenCL" begin
    if !Dagger.gpu_can_compute(:OpenCL)
        @warn "No OpenCL devices available, skipping tests"
    else
        @test Dagger.gpu_processor(:OpenCL) === Dagger.CLArrayDeviceProc
        ndevices = length(cl.devices(cl.default_platform()))
        gpu_configs = Any[1]
        if ndevices > 1
            push!(gpu_configs, 2)
        end
        single_gpu_configs = copy(gpu_configs)
        push!(gpu_configs, :all)

        @testset "Arrays (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(cl_devices=(gpu == :all ? Colon() : [gpu]))

            b = generate_thunks()
            c = Dagger.with_options(;scope) do
                @test fetch(Dagger.@spawn isongpu(b))
                Dagger.@spawn sum(b)
            end
            @test !fetch(Dagger.@spawn isongpu(b))
            @test fetch(Dagger.@spawn identity(c)) == 20
        end

        @testset "KernelAbstractions (GPU $gpu)" for gpu in gpu_configs
            scope = Dagger.scope(cl_devices=(gpu == :all ? Colon() : [gpu]))
            local_scope = Dagger.scope(worker=1, cl_devices=(gpu == :all ? Colon() : [gpu]))

            A = rand(Float32, 8)
            DA, T = Dagger.with_options(;scope) do
                fetch(Dagger.@spawn fill_thunk(A, 2.3f0))
            end
            @test all(DA .== 2.3f0)
            @test T <: CLArray

            if gpu != :all
                local A, B
                cl.device!(cl.devices(cl.default_platform())[gpu]) do
                    A = OpenCL.rand(128)
                    B = OpenCL.zeros(128)
                end
                Dagger.with_options(;scope=local_scope) do
                    fetch(Dagger.@spawn Kernel(copy_kernel)(B, A; ndrange=length(A)))
                    Dagger.gpu_synchronize(:OpenCL)
                end
                cl.device!(cl.devices(cl.default_platform())[gpu]) do
                    @test all(B .== A)
                end
            end
        end

        @testset "DArray Allocation (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(cl_device=gpu)

            DA_cpu = rand(Blocks(4, 4), 8, 8)
            Dagger.with_options(;scope) do
                DA_gpu = similar(DA_cpu)
                for chunk in DA_gpu.chunks
                    chunk = fetch(chunk; raw=true)
                    @test chunk isa Dagger.Chunk{<:CLArray}
                    # FIXME
                    @test_skip remotecall_fetch(chunk.handle.owner, chunk) do chunk
                        devs = collect(cl.devices(cl.default_platform()))
                        arr = Dagger.MemPool.poolget(chunk.handle)
                        arr_queue = arr.data[].queue
                        OpenCLExt = Base.get_extension(Dagger, :OpenCLExt)
                        arr_dev = OpenCLExt.DEVICES[findfirst(==(arr_queue), OpenCLExt.QUEUES)]
                        return arr_dev == devs[gpu]
                    end
                end

                for fn in (rand, randn, ones, zeros)
                    DA = rand(Blocks(4, 4), 8, 8)
                    for chunk in DA.chunks
                        chunk = fetch(chunk; raw=true)
                        @test chunk isa Dagger.Chunk{<:CLArray}
                        # FIXME
                        @test_skip remotecall_fetch(chunk.handle.owner, chunk) do chunk
                            devs = collect(cl.devices(cl.default_platform()))
                            arr = Dagger.MemPool.poolget(chunk.handle)
                            arr_queue = arr.data[].queue
                            OpenCLExt = Base.get_extension(Dagger, :OpenCLExt)
                            arr_dev = OpenCLExt.DEVICES[findfirst(==(arr_queue), OpenCLExt.QUEUES)]
                            return arr_dev == devs[gpu]
                        end
                    end
                end
            end
        end

        @testset "Datadeps" begin
            local_scope = Dagger.scope(worker=1, cl_device=1)
            A = rand(Float32, 8, 8)
            ref = copy(A)
            Dagger.with_options(;scope=local_scope) do
                Dagger.spawn_datadeps() do
                    Dagger.@spawn addarray!(Dagger.InOut(A))
                end
            end
            @test A ≈ ref .+ 1
        end

        @testset "Sparse DArray (GPU $gpu)" for gpu in single_gpu_configs
            scope = Dagger.scope(worker=1, cl_device=gpu)
            OpenCLExt = Base.get_extension(Dagger, :OpenCLExt)
            check_tile = chunk -> begin
                v = Dagger.MemPool.poolget(chunk.handle)
                return v isa Dagger.DSparseArray &&
                       v.mat isa Dagger.DeviceSparseMatrixCSC &&
                       chunk.space isa OpenCLExt.CLMemorySpace
            end
            test_sparse_darray(; scope, check_tile)
            test_sparse_solvers(; scope, check_tile)
            test_sparse_bare_args(; scope, T=Float32)
        end
    end
end
