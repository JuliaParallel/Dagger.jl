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

    @testset "AliasingLookup bounding spans" begin
        v = zeros(UInt8, 4)
        for (x, expected_len) in (
            (Ref{UInt8}(0x01), UInt(1)),
            (Ref{Int8}(1), UInt(1)),
            (Ref{Bool}(true), UInt(1)),
            (UInt8[1], UInt(1)),
            (view(v, 4:4), UInt(1)),
            (v, UInt(4)),
        )
            lookup = Dagger.AliasingLookup()
            aw = Dagger.AliasingWrapper(Dagger.aliasing(x))
            idx = push!(lookup, aw)
            bspan = only(values(lookup.bounding_spans[idx]))
            @test bspan.len == expected_len
            @test length(lookup.bounding_spans_tree[1]) == 1
            @test length(collect(intersect(lookup, aw; ainfo_idx=idx))) == 1
        end

        # Both directions must see overlap on the last byte of a byte vector.
        let lookup = Dagger.AliasingLookup()
            aw_vec = Dagger.AliasingWrapper(Dagger.aliasing(v))
            aw_last = Dagger.AliasingWrapper(Dagger.aliasing(view(v, 4:4)))
            idx_vec = push!(lookup, aw_vec)
            idx_last = push!(lookup, aw_last)
            @test aw_last in collect(intersect(lookup, aw_vec; ainfo_idx=idx_vec))
            @test aw_vec in collect(intersect(lookup, aw_last; ainfo_idx=idx_last))
        end

        # Empty spans must be skipped rather than promoted to 1-byte entries
        # or allowed to widen a combined bounding span.
        let lookup = Dagger.AliasingLookup()
            empty_view = view(v, 1:0)
            aw_empty = Dagger.AliasingWrapper(Dagger.aliasing(empty_view))
            idx_empty = push!(lookup, aw_empty)
            @test isempty(lookup.bounding_spans[idx_empty])
            @test isempty(lookup.bounding_spans_tree)
            @test isempty(collect(intersect(lookup, aw_empty; ainfo_idx=idx_empty)))

            mixed = Dagger.CombinedAliasing([Dagger.aliasing(empty_view),
                                             Dagger.aliasing(view(v, 3:4))])
            aw_mixed = Dagger.AliasingWrapper(mixed)
            idx_mixed = push!(lookup, aw_mixed)
            bspan = only(values(lookup.bounding_spans[idx_mixed]))
            @test bspan.ptr == UInt(pointer(v, 3))
            @test bspan.len == UInt(2)
        end

        # UnknownAliasing covers [0, typemax(UInt)-1] inclusive -> length typemax(UInt).
        let lookup = Dagger.AliasingLookup()
            aw_unk = Dagger.AliasingWrapper(Dagger.UnknownAliasing())
            idx_unk = push!(lookup, aw_unk)
            bspan = only(values(lookup.bounding_spans[idx_unk]))
            @test bspan.ptr == UInt(0)
            @test bspan.len == typemax(UInt)
        end

        # End-to-end RAW ordering between a UInt8 vector and its final-byte view.
        if Threads.nthreads() >= 2
            local_scope = Dagger.scope(worker=1)
            for hierarchical in (false, true)
                violations = 0
                for _ in 1:20
                    buf = zeros(UInt8, 4)
                    last_elem = view(buf, 4:4)
                    obs = Ref{UInt8}(0xff)
                    Dagger.spawn_datadeps(; hierarchical) do
                        Dagger.@spawn scope=local_scope (x -> (sleep(0.005); x[4] = UInt8(99)))(InOut(buf))
                        Dagger.@spawn scope=local_scope ((x, o) -> (o[] = x[1]))(In(last_elem), Out(obs))
                    end
                    obs[] != UInt8(99) && (violations += 1)
                end
                @test violations == 0
            end
        end
    end
end

include("span-copy-address.jl")
