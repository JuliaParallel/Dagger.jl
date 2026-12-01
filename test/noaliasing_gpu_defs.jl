# Shared NoAliasing host-to-device copy/lifetime checks, called by test/gpu.jl
# and test/mpi/gpu_suite.jl. Int32/Float32 keeps the payload portable to Metal
# and devices without Float64 support.
@everywhere begin
    struct NoAliasGPUTile
        value::Int32
        other::Float32
    end
    Dagger.aliasing(::Vector{NoAliasGPUTile}) = Dagger.NoAliasing()
    noalias_gpu_tiles(n) = [NoAliasGPUTile(Int32(i), Float32(i)) for i in 1:n]
    const NOALIAS_GPU_TYPES = Set{Type}()
    const NOALIAS_GPU_FREES = Threads.Atomic{Int}(0)
    const NOALIAS_GPU_FREED = Set{UInt64}()
    const NOALIAS_GPU_LOCK = ReentrantLock()

    function noalias_gpu_substitute(ex, T, wrapper)
        ex === :NOALIAS_GPU_ARRAY && return T
        ex === :NOALIAS_GPU_WRAPPER && return wrapper
        if ex isa Expr
            for i in eachindex(ex.args)
                ex.args[i] = noalias_gpu_substitute(ex.args[i], T, wrapper)
            end
        end
        return ex
    end
    function install_noalias_gpu_type!(T)
        T in NOALIAS_GPU_TYPES && return
        push!(NOALIAS_GPU_TYPES, T)
        wrapper = Base.typename(T).wrapper
        methods = quote
            # The host type alone declares the by-value contract. Conversion
            # to a device array must not introduce a delayed copy-in.
            function Dagger.move!(::typeof(identity), ::Dagger.MemorySpace,
                                  ::Dagger.MemorySpace, ::NOALIAS_GPU_ARRAY,
                                  ::AbstractVector{NoAliasGPUTile})
                error("NoAliasing device slot received a delayed copy-in")
            end
            function Dagger.unsafe_free!(x::NOALIAS_GPU_ARRAY)
                key = UInt64(Dagger.data_address(x))
                lock(NOALIAS_GPU_LOCK) do
                    push!(NOALIAS_GPU_FREED, key)
                end
                Threads.atomic_add!(NOALIAS_GPU_FREES, 1)
                # Invoke the backend's ordinary array method, not this more
                # specific test-element method.
                invoke(Dagger.unsafe_free!, Tuple{NOALIAS_GPU_WRAPPER}, x)
            end
        end
        Core.eval(@__MODULE__, noalias_gpu_substitute(methods, T, wrapper))
        return
    end
    function noalias_gpu_reset_freed!()
        lock(NOALIAS_GPU_LOCK) do
            empty!(NOALIAS_GPU_FREED)
        end
        return NOALIAS_GPU_FREES[]
    end
    noalias_gpu_frees() = NOALIAS_GPU_FREES[]
    function noalias_gpu_all_freed(keys)
        lock(NOALIAS_GPU_LOCK) do
            return all(key -> key in NOALIAS_GPU_FREED, keys)
        end
    end
    function noalias_gpu_read(x)
        key = UInt64(Dagger.data_address(x))
        sleep(0.01)
        live = lock(NOALIAS_GPU_LOCK) do
            !(key in NOALIAS_GPU_FREED)
        end
        total = live ? mapreduce(t -> t.value, +, x; init=Int32(0)) : Int32(-1)
        return total, length(x), key, live
    end
end

function test_noaliasing_gpu(; src_scope, dst_scope)
    # Query the value's actual device type, including under MPI where the
    # Chunk's logical type can deliberately remain its host source type.
    T = fetch(Dagger.@spawn scope=dst_scope typeof(noalias_gpu_tiles(1)))
    @test T <: Dagger.GPUArraysCore.AbstractGPUArray
    @everywhere install_noalias_gpu_type!($T)
    # The planner and old processor runners must see the newly installed hook.
    Dagger.with_options(; scope=Dagger.UnionScope(src_scope, dst_scope)) do
        Base.invokelatest(test_noaliasing_gpu_body; src_scope, dst_scope)
    end
end
function test_noaliasing_gpu_body(; src_scope, dst_scope)
    for hierarchical in (false, true)
        @testset "by-value device copies hierarchical=$hierarchical" begin
            before = fetch(Dagger.@spawn scope=dst_scope noalias_gpu_reset_freed!())
            input = Dagger.@spawn scope=src_scope noalias_gpu_tiles(32)
            readers = Dagger.DTask[]
            Dagger.spawn_datadeps(; hierarchical) do
                for _ in 1:2
                    push!(readers, Dagger.@spawn scope=dst_scope noalias_gpu_read(In(input)))
                end
            end
            results = fetch.(readers)
            @test all(r -> r[1] == 528 && r[2] == 32 && r[4], results)
            keys = Tuple(r[3] for r in results)
            @test fetch(Dagger.@spawn scope=dst_scope noalias_gpu_all_freed(keys))
            after = fetch(Dagger.@spawn scope=dst_scope noalias_gpu_frees())
            @test after - before == length(unique(keys))
            for dep in (Out, InOut)
                @test_throws ArgumentError Dagger.spawn_datadeps(; hierarchical) do
                    Dagger.@spawn scope=dst_scope noalias_gpu_read(dep(input))
                end
            end
        end
    end
end
