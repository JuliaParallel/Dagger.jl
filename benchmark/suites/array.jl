# Distributed array (DArray) benchmark suite.
#
# Exercises Dagger's eager elementwise/reduction DArray operations (linear
# algebra lives in the `linalg`/`sparse` suites). Operands are allocated inside
# each benchmark's `setup` (and freed in `teardown`) so only the running size is
# resident; sizes whose estimated peak allocation exceeds the memory budget are
# skipped.

function array_suite(ctx; method, accels)
    @assert method == "dagger" "Array suite only supports `dagger` execution"
    accel = isempty(accels) ? "cpu" : only(accels)
    @assert accel == "cpu" || haskey(GPU_BACKENDS, accel) "Unknown backend"

    T = benchmark_eltype()
    suite = BenchmarkGroup()
    # The named cyclic grids are currently backed by Distributed processors;
    # an MPI worker has no Distributed workers and must use the MPI-aware
    # arbitrary allocator instead.
    fixture_assignment = benchmark_assignment()

    sum_init = accel == "cpu" ? Base._InitialValue() : zero(T)
    # Some device libraries cannot combine scalar reduction intermediates.
    # Probe the complete multi-tile reduction, not just a single device tile.
    sum_ok = accel == "cpu" || supported("array/sum") do
        X = rand(Blocks(4, 4), T, 8, 8)
        wait(X)
        sum(X; init=sum_init)
    end

    for N in scales
        # Elementwise ops hold at most the input plus a same-size result.
        fits_budget(dense_bytes(N; nmats=2, T=T)) || continue
        for b in blocks_for(N)
            sub = BenchmarkGroup()

            # Multi-process BenchmarkTools only observes allocations made on
            # the driver process. Arbitrary placement therefore turns each
            # driver-owned tile payload into benchmark noise (a 1024² result
            # can vary by several MiB between otherwise-identical revisions).
            # A cyclic grid keeps the Distributed workload balanced and gives
            # both revisions the same share of driver-local tiles.
            sub["alloc (rand)"] = @benchmarkable(wait(rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment)),
                teardown = (@everywhere GC.gc()))

            sub["broadcast (X .+ 1)"] = @benchmarkable(wait(X .+ 1),
                setup = (X = rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment); wait(X)),
                teardown = (X = nothing; @everywhere GC.gc()))

            sub["add (X + X)"] = @benchmarkable(wait(X + X),
                setup = (X = rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment); wait(X)),
                teardown = (X = nothing; @everywhere GC.gc()))

            if fixture_assignment === :cyclicrow
                sub["add! (fixed destination)"] = @benchmarkable(wait(Y .= X .+ X),
                    setup = (X = rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment);
                             Y = DArray{$T}(undef, Blocks($b, $b), $N, $N; assignment=$fixture_assignment);
                             wait(X); wait(Y)),
                    teardown = (X = nothing; Y = nothing; @everywhere GC.gc()))
            end

            sub["map (sin.(X))"] = @benchmarkable(wait(sin.(X)),
                setup = (X = rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment); wait(X)),
                teardown = (X = nothing; @everywhere GC.gc()))

            sub["transpose (permutedims)"] = @benchmarkable(wait(permutedims(X)),
                setup = (X = rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment); wait(X)),
                teardown = (X = nothing; @everywhere GC.gc()))

            if sum_ok
                sub["reduce (sum)"] = @benchmarkable(sum(X; init=$sum_init),
                    setup = (X = rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment); wait(X)),
                    teardown = (X = nothing; @everywhere GC.gc()))
            end

            sub["norm"] = @benchmarkable(norm(X),
                setup = (X = rand(Blocks($b, $b), $T, $N, $N; assignment=$fixture_assignment); wait(X)),
                teardown = (X = nothing; @everywhere GC.gc()))

            suite["N=$N (block $b)"] = sub
        end
    end

    suite
end

array_suite
