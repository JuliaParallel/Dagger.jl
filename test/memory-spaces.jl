struct AliasingShiftedMatrix{T} <: AbstractMatrix{T}
    data::Matrix{T}
    origin::Tuple{Int,Int}
end
Base.size(A::AliasingShiftedMatrix) = size(A.data)
Base.axes(A::AliasingShiftedMatrix) = ntuple(i -> Base.IdentityUnitRange(A.origin[i]:A.origin[i]+size(A,i)-1), 2)
Base.getindex(A::AliasingShiftedMatrix, i::Int, j::Int) = A.data[i-A.origin[1]+1, j-A.origin[2]+1]
Base.strides(A::AliasingShiftedMatrix) = strides(A.data)
Base.elsize(::Type{AliasingShiftedMatrix{T}}) where T = sizeof(T)
Base.pointer(A::AliasingShiftedMatrix) = pointer(A.data)
Base.unsafe_convert(::Type{Ptr{T}}, A::AliasingShiftedMatrix{T}) where T = pointer(A.data)

@testset "Subview aliasing uses parent axes" begin
    @testset "$origin $T" for origin in ((0,-1), (2,3), (1,1)), T in (Int64, Float64)
        a = AliasingShiftedMatrix(reshape(T.(1:16), 4, 4), origin)
        for offset in (0,1)
            rows = origin[1]+offset:origin[1]+offset+1
            cols = origin[2]+offset:origin[2]+offset+1
            v = view(a, rows, cols)
            info = Dagger.aliasing(v)
            @test info.ptr.addr == UInt64(pointer(v))
            @test info.base_ptr.addr == UInt64(pointer(a))
        end
        empty_v = view(a, origin[1]:origin[1]-1, origin[2]:origin[2]+1)
        info = Dagger.aliasing(empty_v)
        @test info.ptr.addr == UInt64(pointer(a))
        @test prod(info.lengths) == 0
    end
end

@testset "Memory Spaces" begin
    @testset "Object Queries" begin
        # OSProc
        x = 123
        @test Dagger.memory_space(x) == Dagger.CPURAMMemorySpace(1)
        if nprocs() > 1
            @test remotecall_fetch(Dagger.memory_space, 2, x) == Dagger.CPURAMMemorySpace(2)
        end

        # ThreadProc
        x = Dagger.tochunk(123)
        @test Dagger.memory_space(x) == Dagger.CPURAMMemorySpace(1)
        if nprocs() > 1
            @test remotecall_fetch(Dagger.memory_space, 2, x) == Dagger.CPURAMMemorySpace(1)
        end

        if nprocs() > 1
            x = remotecall_fetch(Dagger.tochunk, 2, 123)
            @test Dagger.memory_space(x) == Dagger.CPURAMMemorySpace(2)
            @test remotecall_fetch(Dagger.memory_space, 2, x) == Dagger.CPURAMMemorySpace(2)
        end

        x = Dagger.@spawn scope=Dagger.scope(worker=1) identity(123)
        @test Dagger.memory_space(x) == Dagger.CPURAMMemorySpace(1)
        if nprocs() > 1
            @test remotecall_fetch(Dagger.memory_space, 2, x) == Dagger.CPURAMMemorySpace(1)
        end

        if nprocs() > 1
            x = Dagger.@spawn scope=Dagger.scope(worker=2) identity(123)
            @test Dagger.memory_space(x) == Dagger.CPURAMMemorySpace(2)
            @test remotecall_fetch(Dagger.memory_space, 2, x) == Dagger.CPURAMMemorySpace(2)
        end
    end
    @testset "Processor Queries" begin
        w1_t1_proc = Dagger.ThreadProc(1,1)
        w1_t2_proc = Dagger.ThreadProc(1,2)
        if nprocs() > 1
            w2_t1_proc = Dagger.ThreadProc(2,1)
            w2_t2_proc = Dagger.ThreadProc(2,2)
        end
        @test Dagger.memory_spaces(w1_t1_proc) == Set([Dagger.CPURAMMemorySpace(1)])
        @test Dagger.memory_spaces(w1_t2_proc) == Set([Dagger.CPURAMMemorySpace(1)])
        if nprocs() > 1
            @test Dagger.memory_spaces(w2_t1_proc) == Set([Dagger.CPURAMMemorySpace(2)])
            @test Dagger.memory_spaces(w2_t2_proc) == Set([Dagger.CPURAMMemorySpace(2)])
        end
        @test only(Dagger.memory_spaces(w1_t1_proc)) == only(Dagger.memory_spaces(w1_t2_proc))
        if nprocs() > 1
            @test only(Dagger.memory_spaces(w2_t1_proc)) != only(Dagger.memory_spaces(w1_t1_proc))
        end
        @test_throws ArgumentError Dagger.memory_spaces(FakeProc())

        w1_mem = Dagger.CPURAMMemorySpace(1)
        @test Set(Dagger.processors(w1_mem)) == filter(proc->proc isa Dagger.ThreadProc, Dagger.get_processors(OSProc(1)))
        if nprocs() > 1
            w2_mem = Dagger.CPURAMMemorySpace(2)
            @test Set(Dagger.processors(w2_mem)) == filter(proc->proc isa Dagger.ThreadProc, Dagger.get_processors(OSProc(2)))
        end
    end

    @testset "Kernel Lock Processor" begin
        # `multi_span_copy!` needs a processor to pick the backend's
        # kernel-launch lock, but it also runs outside any DTask: the
        # source-side gather in `move!(::RemainderAliasing, ...)` is handed to
        # the owning worker via `remotecall_fetch`, whose closure executes in a
        # Distributed message-handler task with no Dagger TLS. Deriving the
        # processor from the value's memory space must work there.
        x = zeros(4)
        outside = fetch(Threads.@spawn begin
            @assert !Dagger.in_task()
            Dagger.kernel_lock_processor(x)
        end)
        @test outside in Dagger.processors(Dagger.memory_space(x))
        # `gpu_kernel_lock` must accept it and still run the body
        @test Dagger.gpu_kernel_lock(()->:ran, outside) === :ran
        # Inside a DTask the current processor still wins. Both reads have to
        # come from the *same* task: two `@spawn`s can be scheduled onto two
        # different `ThreadProc`s, and would then disagree for reasons that
        # have nothing to do with what is being checked here.
        @everywhere kernel_lock_proc_is_task_proc(x) =
            Dagger.kernel_lock_processor(x) === Dagger.task_processor()
        @test fetch(Dagger.@spawn kernel_lock_proc_is_task_proc(1.0))
    end
end
