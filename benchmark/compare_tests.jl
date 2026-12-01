using Test
include(joinpath(@__DIR__, "compare.jl"))

@testset "Benchmark comparison" begin
    stats(median; width=0, allocs=100, memory=1000, samples=5) =
        Dict("median" => median, "25" => median-width/2, "75" => median+width/2,
             "allocs" => allocs, "memory" => memory, "samples" => samples)
    base = Dict("suite/dagger/op" => stats(100))
    compare(current; kwargs...) = compare_benchmarks(base, Dict("suite/dagger/op" => current); kwargs...)
    @test only(compare(stats(150)).regressions) == ("suite/dagger/op", "time", 1.5)
    @test only(compare(stats(50)).improvements) == ("suite/dagger/op", "time", 0.5)
    @test isempty(compare(stats(110)).regressions)
    @test length(compare(stats(150; width=60)).within_noise) == 1
    @test isempty(compare(stats(150; width=60)).regressions)

    # Airspeed omits quartiles for a trial with one sample. In particular, a
    # missing band must not bypass the *other* revision's measured spread.
    one_sample = Dict("median" => 400, "samples" => 1, "allocs" => 150, "memory" => 1000)
    result = compare(one_sample)
    @test result.insufficient == [("suite/dagger/op", "time", 4.0)]
    @test result.regressions == [("suite/dagger/op", "allocs", 1.5)]
    reverse = compare_benchmarks(Dict("suite/dagger/op" => one_sample), base)
    @test only(reverse.insufficient)[3] == 0.25
    @test only(reverse.improvements)[2] == "allocs" # allocation improvement still counts
    @test length(compare(one_sample; noise_tolerance=0).regressions) == 1
    @test isempty(compare(stats(100; allocs=125)).regressions)
    @test only(compare(stats(100; memory=1500)).regressions)[2] == "memory"
    @test isempty(compare_benchmarks(base, Dict("new" => stats(100))).regressions)
    @test isempty(compare_benchmarks(Dict("time_to_load" => stats(100)),
                                   Dict("time_to_load" => stats(1000))).regressions)
    @test isempty(compare_benchmarks(Dict("op" => stats(0; allocs=0, memory=0)),
                                   Dict("op" => stats(100))).regressions)
end

@testset "Distributed allocation pairs" begin
    stats(; time=100, allocs=100, memory=1000, samples=5) =
        Dict{String,Any}("median"=>time, "25"=>time, "75"=>time,
                         "allocs"=>allocs, "memory"=>memory, "samples"=>samples)
    lu = "linalg/dagger/N=1024 (block 128)/lu"
    fixed_lu = "linalg/dagger/N=1024 (block 128)/lu! (fixed workspace)"
    add = "array/dagger/N=1024 (block 128)/add (X + X)"
    fixed_add = "array/dagger/N=1024 (block 128)/add! (fixed destination)"
    other = "linalg/dagger/N=1024 (block 128)/qr"
    gpu = replace(add, "dagger/"=>"dagger+cuda/")
    fixed_gpu = replace(fixed_add, "dagger/"=>"dagger+cuda/")

    base = Dict(name=>stats() for name in (lu, fixed_lu, add, fixed_add, other, gpu, fixed_gpu))
    cur = merge(base, Dict(lu=>stats(; time=150, allocs=150, memory=1600),
                           fixed_lu=>stats(; memory=1550),
                           add=>stats(; allocs=150, memory=700), other=>stats(; memory=1450),
                           gpu=>stats(; memory=1400)))
    compare(base, cur; env=Dict("BENCHMARK_PROCS"=>"3:1")) =
        compare_benchmarks(base, cur; pair_distributed_allocations=is_distributed_benchmark(env))

    result = compare(base, cur)
    @test Set(result.advisory_allocations) ==
          Set([(lu, "allocs", 1.5), (lu, "memory", 1.6), (add, "memory", 0.7)])
    @test Set(result.regressions) ==
          Set([(lu, "time", 1.5), (fixed_lu, "memory", 1.55),
               (add, "allocs", 1.5), (other, "memory", 1.45), (gpu, "memory", 1.4)])
    @test isempty(result.improvements)
    @test confirm_timing_regressions(result, result).advisory_allocations == result.advisory_allocations
    @test !isempty(compare(base, cur; env=Dict("BENCHMARK_PROCS"=>"1:2")).advisory_allocations)
    @test !isempty(compare(base, cur; env=Dict("BENCHMARK_REMOTES"=>"worker")).advisory_allocations)
    for env in (Dict{String,String}(), Dict("BENCHMARK_PROCS"=>"0:4"),
                Dict("BENCHMARK_MPI_RANKS"=>"4", "BENCHMARK_PROCS"=>"3:1"))
        fallback = compare(base, cur; env)
        @test isempty(fallback.advisory_allocations)
        @test (lu, "memory", 1.6) in fallback.regressions
        @test (add, "memory", 0.7) in fallback.improvements
    end

    # A peer must match the shape, metric, and actual sample count in both
    # revisions. Missing or incomplete results preserve the original gate.
    for remove_from_base in (true, false)
        prior, current = copy(base), copy(cur)
        side = remove_from_base ? prior : current
        misplaced = replace(fixed_lu, "block 128"=>"block 512")
        side[misplaced] = pop!(side, fixed_lu)
        fallback = compare(prior, current)
        @test (lu, "allocs", 1.5) in fallback.regressions
        @test (lu, "memory", 1.6) in fallback.regressions
    end
    for missing_sample in (nothing, 0, 4)
        partial = stats(; samples=missing_sample)
        fallback = compare(base, merge(cur, Dict(fixed_lu=>partial)))
        @test (lu, "memory", 1.6) in fallback.regressions
        @test (lu, "allocs", 1.5) in fallback.regressions
    end
    for invalid_memory in (nothing, NaN, Inf, -1, "unknown", true)
        partial = stats(; memory=invalid_memory)
        fallback = compare(base, merge(cur, Dict(fixed_lu=>partial)))
        @test (lu, "memory", 1.6) in fallback.regressions
        @test (lu, "allocs", 1.5) in fallback.advisory_allocations
    end
    zero_base = compare(merge(base, Dict(fixed_lu=>stats(; memory=0))), cur)
    @test (lu, "memory", 1.6) in zero_base.regressions
    zero_cur = compare(base, merge(cur, Dict(fixed_lu=>stats(; memory=0))))
    @test (lu, "memory", 1.6) in zero_cur.advisory_allocations
    @test (fixed_lu, "memory", 0.0) in zero_cur.improvements
end

@testset "Sample count and independent confirmation" begin
    stats(t, n) = Dict("median"=>t, "25"=>t, "75"=>t, "samples"=>n)
    baseline = Dict("op"=>stats(100, 5))
    candidate(n) = Dict("op"=>stats(150, n))
    compare(n; kwargs...) = compare_benchmarks(baseline, candidate(n); kwargs...)
    @test isempty(compare(4).regressions)
    @test length(compare(4).insufficient) == 1
    @test isempty(compare(4; noise_tolerance=0).regressions)
    @test length(compare(5).regressions) == 1
    @test length(compare_benchmarks(candidate(4), baseline).insufficient) == 1
    @test length(compare_benchmarks(Dict("op"=>Dict("median"=>100)), candidate(5)).insufficient) == 1
    first = compare(5)
    @test confirm_timing_regressions(first, compare(5)).regressions == first.regressions
    for second in (compare(4), compare_benchmarks(baseline, baseline), compare_benchmarks(baseline, Dict()))
        result = confirm_timing_regressions(first, second)
        @test isempty(result.regressions)
        @test result.insufficient == first.regressions
    end
    allocation = (; first..., regressions=[("op", "allocs", 1.5)])
    @test confirm_timing_regressions(allocation, compare(4)).regressions == allocation.regressions
    flat = Dict("suite/op"=>Dict{String,Any}("median"=>100))
    raw = Dict("data"=>Dict("suite"=>Dict("data"=>Dict("op"=>Dict("times"=>[1,2,3,4], "params"=>Dict("samples"=>100))))))
    attach_sample_counts!(flat, raw)
    @test flat["suite/op"]["samples"] == 4
end

@testset "Existing confirmation reconciles explicit allocation conflicts" begin
    stats(; allocs=100, memory=1000, samples=2) =
        Dict("allocs"=>allocs, "memory"=>memory, "samples"=>samples)
    baseline = Dict("op"=>stats())
    first = compare_benchmarks(baseline, Dict("op"=>stats(; allocs=150, memory=500)))
    opposite = compare_benchmarks(baseline, Dict("op"=>stats(; allocs=50, memory=1500)))
    result = confirm_timing_regressions(first, opposite)
    @test isempty(result.regressions)
    @test isempty(result.improvements)
    @test Set(result.insufficient) == Set([("op", "allocs", 1.5), ("op", "memory", 0.5)])
    @test first.regressions == [("op", "allocs", 1.5)]
    @test first.improvements == [("op", "memory", 0.5)]
    @test isempty(first.insufficient)
    @test opposite.regressions == [("op", "memory", 1.5)]
    @test opposite.improvements == [("op", "allocs", 0.5)]

    # Preserve standalone allocation policy for neutral/missing repeat data,
    # agreement, and changes on another benchmark or another metric.
    for repeat in (compare_benchmarks(baseline, baseline),
                   compare_benchmarks(baseline, Dict()), first,
                   compare_benchmarks(Dict("other"=>stats()), Dict("other"=>stats(; allocs=50))))
        unchanged = confirm_timing_regressions(first, repeat)
        @test unchanged.regressions == first.regressions
        @test unchanged.improvements == first.improvements
        @test isempty(unchanged.insufficient)
    end
    only_memory = compare_benchmarks(baseline, Dict("op"=>stats(; memory=1500)))
    unchanged_count = confirm_timing_regressions((; first..., improvements=Tuple{String,String,Float64}[]), only_memory)
    @test unchanged_count.regressions == first.regressions
    @test isempty(unchanged_count.insufficient)
    @test isempty(result.advisory_allocations)
end
