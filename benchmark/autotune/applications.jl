# Run with: julia --project -t4 benchmark/autotune/applications.jl
# Optional: AUTOTUNE_GPU=cuda (load CUDA in this environment first).
using Dagger, LinearAlgebra, Random, Statistics
BLAS.set_num_threads(1)
Dagger.MemPool.MEM_RESERVED[] = 0

function product(n)
    A = ones(AutoBlocks(), Float32, n, n)
    C = A * A
    wait(C)
    return C
end

function product_chain(n)
    A = ones(AutoBlocks(), Float32, n, n)
    C = A * A
    D = sin.(C ./ n)
    E = D * D
    wait(E)
    return E
end

function measured(f, n, enabled; samples=7)
    Dagger.autotune!(enabled)
    for _ in 1:10
        f(n)
    end
    GC.gc()
    times = Float64[]
    for _ in 1:samples
        GC.gc()
        start = time_ns()
        f(n)
        push!(times, Float64(time_ns() - start) / 1e9)
    end
    return median(times)
end

function compare(f, n)
    before = measured(f, n, false)
    result = Dagger.autotune(f, n; strategy=:random, trials=24,
        samples=3, warmup=1, rng=MersenneTwister(123), teardown=n -> GC.gc(),
        block_sizes=[(64,64), (128,128), (256,256), (512,512)])
    after = measured(f, n, true)
    # Confirm correctness outside timing. Different layouts must preserve values.
    Dagger.autotune!(false)
    reference = collect(f(n))
    Dagger.autotune!(true)
    @assert collect(f(n)) ≈ reference
    println(nameof(f), ": default=", round(before; digits=6),
        "s tuned=", round(after; digits=6), "s speedup=",
        round(before / after; digits=2), " trials=", length(result.costs),
        " sites=", result.sites, " adopted=", result.adopted)
end

if abspath(PROGRAM_FILE) == (@__FILE__)
    n = parse(Int, get(ENV, "AUTOTUNE_SIZE", "512"))
    if get(ENV, "AUTOTUNE_GPU", "") == "cuda"
        using CUDA
        gpu_scope = Dagger.scope(cuda_gpu=1)
        Dagger.with_options(; scope=gpu_scope) do
            compare(product, n)
            compare(product_chain, n)
        end
    else
        compare(product, n)
        compare(product_chain, n)
    end
    Dagger.autotune!(false)
    Dagger.autotune_save!()
end
