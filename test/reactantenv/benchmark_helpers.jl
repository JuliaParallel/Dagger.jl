# Validate the actual benchmark helper order without loading XLA.
module BenchmarkHelperTests
using Test, Printf
module Dagger
reactant_cache_clear!() = nothing
end
source = read(joinpath(@__DIR__, "bench.jl"), String)
first_helper = first(findfirst("function measure(", source))
last_helper = first(findfirst("#############################################################################\n# Cholesky", source))
include_string(@__MODULE__, source[first_helper:prevind(source,last_helper)], "benchmark helpers")
@testset "Benchmark cold-call and correctness order" begin
    calls = Int[]
    prepare() = (push!(calls, 0); nothing)
    execute(_) = (push!(calls, 1); 42)
    check(_) = (push!(calls, 2); true)
    run_variant!("probe", "cold", prepare, execute, check; reps=2)
    @test calls == [0,1,0,1,0,1,0,1,2]
    @test RESULTS[1][5]
end
end
