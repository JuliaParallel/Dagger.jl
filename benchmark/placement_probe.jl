# Run as julia --project=<benchmark environment> -p 3 -t 1 benchmark/placement_probe.jl
# Optional positional arguments are matrix size, block size, samples and warmups.
# JSON lines report ownership and both driver and all-process allocation deltas.
using Distributed, Dagger, LinearAlgebra, Random
import JSON3

length(procs()) > 1 || error("Start Julia with -p to add Distributed workers")
@everywhere using Dagger, LinearAlgebra
@everywhere BLAS.set_num_threads(1)

function tile_owners(A)
    return map(Dagger.chunks(A)) do tile
        Dagger.root_worker_id(Dagger._resolved_chunk(tile))
    end
end

function expected_tile_owners(A)
    dims = size(A)
    blocks = A.partitioning.blocksize
    grid = Dagger.build_procgrid(:cyclicrow, dims, blocks, Dagger.current_acceleration())
    return map(CartesianIndices(Dagger.chunks(A))) do tile
        Dagger.root_worker_id(Dagger.procgrid_processor(grid, tile))
    end
end

function measure(f)
    # Take the driver snapshots inside the remote snapshots to exclude all
    # counter RPCs from the driver delta. Worker deltas include their ends of
    # those control messages and any other process activity in the interval.
    foreach(pid -> remotecall_fetch(GC.gc, pid), workers())
    GC.gc()
    worker_start = [remotecall_fetch(Base.gc_num, pid) for pid in workers()]
    driver_start = Base.gc_num()
    start = time_ns()
    result = f()
    elapsed_ns = time_ns() - start
    driver_stop = Base.gc_num()
    worker_stop = [remotecall_fetch(Base.gc_num, pid) for pid in workers()]
    deltas = [Base.GC_Diff(driver_stop, driver_start); Base.GC_Diff.(worker_stop, worker_start)]
    allocations = map(Base.gc_alloc_count, deltas)
    bytes = map(d -> d.allocd, deltas)
    return result, (; elapsed_ns, allocations, bytes,
                    total_allocations=sum(allocations), total_bytes=sum(bytes))
end

function run_lu(factor, A)
    F = factor(A, RowMaximum())
    wait(F.factors)
    wait(F.ipiv)
    return F
end

function run_placement_probe(N, b, samples, warmups)
    host = rand(MersenneTwister(31), Float64, N, N)
    expected_lu = lu(host, RowMaximum())
    blocks = Blocks(b, b)
    pids = [myid(); workers()]
    cases = ("lu", "lu_fixed", "add", "add_fixed")
    for sample in (1-warmups):samples, name in cases
        X = DArray(host, blocks, :cyclicrow)
        wait(X)
        expected = expected_tile_owners(X)
        input = tile_owners(X)
        @assert input == expected

        if name == "lu"
            result, stats = measure(() -> run_lu(lu, X))
        elseif name == "lu_fixed"
            result, stats = measure(() -> run_lu(lu!, X))
        elseif name == "add"
            result, stats = measure(() -> (Y = X + X; wait(Y); Y))
        else
            Y = DArray{Float64}(undef, blocks, N, N; assignment=:cyclicrow)
            wait(Y)
            @assert tile_owners(Y) == expected
            result, stats = measure(() -> (Y .= X .+ X; wait(Y); Y))
        end

        matrix = result isa LU ? result.factors : result
        owners = tile_owners(matrix)
        pivots = result isa LU ? vec(tile_owners(result.ipiv)) : nothing
        if name == "lu_fixed" || name == "add_fixed"
            @assert owners == expected
        end
        if sample == samples
            if result isa LU
                @assert collect(result.factors) ≈ expected_lu.factors
                @assert collect(result.ipiv) == expected_lu.ipiv
            else
                @assert collect(result) == host + host
            end
        end
        if sample > 0
            JSON3.write(stdout, (; name, sample, pids, tile_grid=size(expected),
                                 input=vec(input), output=vec(owners), pivots, stats...))
            println()
            flush(stdout)
        end
    end
end

defaults = (1024, 128, 12, 10)
length(ARGS) <= length(defaults) || error("Expected N, block size, samples, warmups")
N, b, samples, warmups = ntuple(i -> i <= length(ARGS) ? parse(Int, ARGS[i]) : defaults[i], 4)
N > 0 && b > 0 && samples > 0 && warmups >= 0 || error("Expected positive dimensions and samples")
run_placement_probe(N, b, samples, warmups)
