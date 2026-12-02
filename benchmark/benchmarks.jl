# Dagger.jl benchmark suite for AirspeedVelocity.jl
#
# This script defines a top-level `const SUITE::BenchmarkGroup`, which is the
# entry point that AirspeedVelocity (`benchpkg`/`benchpkgplot`/`benchpkgtable`)
# discovers and runs. It can be used both locally and from CI to track
# regressions/improvements over time, across a range of scales, execution
# backends (CPU/GPU), and process/thread topologies.
#
# Because AirspeedVelocity re-runs this exact script unchanged across many git
# revisions, all configuration is done through environment variables (which stay
# constant across the compared revisions).
#
# Out-of-process execution & OOM robustness
# -----------------------------------------
# This file acts as an *orchestrator*: it never loads Dagger or runs any
# computation itself. Instead it spawns a child `julia` worker process (see
# `worker.jl`) -- a plain OS subprocess, NOT a Distributed worker, so Dagger
# does not co-opt the orchestrator as a compute process -- and drives it one
# benchmark at a time. All benchmarks run in a single worker (to amortize
# compilation) until one is killed by the OS OOM-killer or raises
# `OutOfMemoryError`. When that happens the orchestrator: records the failure,
# *skips that scale and all larger scales of the same suite/method*, starts a
# fresh worker, and resumes with the remaining benchmarks. Each benchmark's
# `BenchmarkTools.Trial` (timings, GC time, memory, allocations) is serialized
# back and injected into `SUITE`, so AirspeedVelocity sees normal results even
# though they were measured out-of-process. Benchmarks that never ran (skipped)
# are simply absent from the results.
#
# Compare a tagged release against the current working tree, pointing
# AirspeedVelocity at this working-tree script (used for both revisions). The
# sparse suite's Krylov solvers need `Krylov`, so add it with `-a`:
#
#     BENCHMARK_SCALE="[100,1000]" \
#         benchpkg Dagger --rev v0.18.0,dirty --path . \
#             --script benchmark/benchmarks.jl -a Krylov
#
# When you pass `--script`, AirspeedVelocity does not read `benchmark/Project.toml`,
# so suites that need extra packages must list them via `-a` (e.g. `Krylov` for
# `sparse`, or `DTables,CSV,Arrow,OnlineStats,MemPool` for the legacy `dtable`).
#
# In CI against published versions you can instead let AirspeedVelocity fetch
# the script and `benchmark/Project.toml` automatically (omit `--script`):
#
#     benchpkg Dagger --rev v0.18.0,v0.19.0
#
# Environment variables
# ---------------------
# - BENCHMARK: Which suites to run, and with which execution/acceleration
#   methods. Format: "suite1:method1+accel1,method2;suite2:method1".
#   Available suites:
#     - "array"  : distributed elementwise/reduction DArray ops
#     - "linalg" : dense distributed linear algebra (gemm, gemv, syrk,
#                  cholesky, lu, qr, svd, solve)
#     - "sparse" : sparse distributed linear algebra (spmv, spgemm, and
#                  iterative Krylov solve)
#     - "stencil" : `@stencil`-based nearest-neighbor sweeps over DArrays
#     - "fft"    : 3D pencil-decomposed FFT/IFFT over DArrays (needs FFTW,
#                  see benchmark/Project.toml)
#     - "tasks"  : runtime task-graph overhead (CPU only): pinned/unscoped
#                  spawns, cross-owner dependent hops, fan-in trees and a
#                  multi-phase exchange step with microsecond task bodies.
#                  Opt-in (not in the default set); see BENCHMARK_NTASKS.
#     - "metg"   : Task Bench task graphs (CPU only): a compute-bound kernel
#                  swept from large tasks to small ones, whose timings give
#                  METG, the minimum effective task granularity. Opt-in (not in
#                  the default set); `benchmark/metg.jl` runs it and derives the
#                  efficiency curve and METG. See BENCHMARK_METG_*.
#     - "dtable" : DTables data operations (legacy; opt-in, see below)
#   Available methods: "raw" (non-Dagger), "dagger" (Dagger).
#   Available accelerations: "cuda", "amdgpu", "oneapi", "metal", "opencl" (require the relevant packages,
#   see below). Defaults to "array:dagger;linalg:dagger;sparse:dagger".
#
#   "dtable" is intentionally NOT part of the default set (DTables is not
#   actively developed). It remains available when explicitly requested.
# - BENCHMARK_SCALE: Problem sizes, interpreted as the matrix dimension N. Given
#   as a Julia expression evaluating to an integer or an iterable of integers
#   (e.g. "1000", "[100, 1000, 10000]", or "100:100:1000"). When unset, a
#   log-spaced default ladder from N=100 to N=100_000 is used; each suite then
#   skips sizes whose estimated peak memory would exceed BENCHMARK_MEM_FRACTION
#   of total RAM, so the effective sizes adapt to the machine and avoid OOM.
# - BENCHMARK_MEM_FRACTION: Fraction of *total* system RAM a single benchmark's
#   estimated peak allocation may use before a size is skipped. Defaults to
#   "0.2" (conservative). Raise it to allow larger sizes, lower it for more
#   headroom.
# - BENCHMARK_BLOCKSIZE: Target square tile size(s) (elements per side) for dense
#   suites, given like BENCHMARK_SCALE: an integer or an iterable of integers
#   (e.g. "512", "[128, 512]"). Each requested tile produces its own benchmark
#   group per N, keyed by the resulting block; tiles that collapse to the same
#   block at a given N (both 512 and 256 give 256 at N=256) are emitted once.
#   Defaults to "512".
#
#   Sweeping this matters more than it looks: tile size sets the ratio between
#   per-tile task overhead and bytes moved per transfer, so a change to data
#   movement can be a large win at one tile size and a regression at another.
#   A single tile can only ever see one of those regimes.
# - BENCHMARK_SPARSE_BLOCKS: Number of blocks per dimension for sparse/banded
#   operators (keeps tile counts bounded at large N). Defaults to "16".
# - BENCHMARK_PROCS: Worker/thread topology, as "numprocs:numthreads". This
#   starts `numprocs` Distributed workers *inside the benchmark worker process*,
#   each with `numthreads` default-pool threads and no interactive pool.
#   Defaults to no extra workers (everything runs on the worker process,
#   which uses the orchestrator's default-pool thread count).
#   On Distributed CPU, the array and linalg suites also run addition into a
#   cyclic destination and LU! on a fresh cyclic workspace. Their matching
#   allocating leaves retain the scheduler's placement choices. Run the
#   optional `benchmark/placement_probe.jl` with the benchmark environment
#   and `julia -p 3 -t 1` to inspect per-tile owners and allocations across
#   processes separately from BenchmarkTools' driver-only allocation metrics.
# - BENCHMARK_REMOTES: Remote hosts on which to start workers, in the format
#   accepted by `Distributed.addprocs` (colon-separated). Optional.
# - BENCHMARK_MPI_RANKS: When set to a positive integer, runs the benchmark
#   worker under `mpiexec -n <ranks>` (via MPI.jl's bundled mpiexec, so no
#   system MPI install is required) instead of as a plain subprocess, and the
#   worker calls `Dagger.accelerate!(:mpi)`. Because MPI ranks are SPMD, this
#   also switches the default worker script from `worker.jl` to
#   `worker_mpi.jl` (a single flat pass over every benchmark, run identically
#   on every rank, instead of `worker.jl`'s incremental per-benchmark
#   request/response protocol -- see `run_all_mpi` vs `run_all_external`).
#   Defaults to "0" (disabled; plain subprocess, worker.jl).
# - BENCHMARK_NTASKS: Task count of the flat benchmarks in the "tasks" suite.
#   Defaults to "256".
# - BENCHMARK_METG_TYPE: Dependence pattern(s) of the "metg" suite's task
#   graphs, comma-separated: trivial, no_comm, stencil_1d, stencil_1d_periodic,
#   fft, nearest, spread, all_to_all. Defaults to "stencil_1d".
# - BENCHMARK_METG_STEPS: Timesteps of a "metg" task graph. Defaults to "1000"
#   (Task Bench's); fewer make a cheaper, noisier first look.
# - BENCHMARK_METG_WIDTH: Tasks per timestep. Defaults to the number of
#   processors.
# - BENCHMARK_METG_NGRAPHS: Number of identical "metg" task graphs run at once,
#   which gives every processor that many tasks per timestep; comma-separated
#   for a sweep of each (Task Bench charts 1 and 4). Defaults to "1".
# - BENCHMARK_METG_ITER: Kernel iterations per task of the "metg" sweep, as
#   exponents of two: a Julia expression evaluating to an integer or an iterable
#   of integers. Defaults to "8:26": 2^26 down to 2^8, the sweep of most of Task
#   Bench's METG experiments. The sweep has to reach from tasks large enough to
#   run efficiently down to tasks too small to; one benchmark is created per
#   exponent.
# - BENCHMARK_METG_RADIX: Dependencies per task of the nearest and spread
#   patterns. Defaults to "5".
# - BENCHMARK_METG_PLACEMENT: "pinned" (every column of the graph on one
#   processor, in contiguous blocks) or "unscoped" (the scheduler places every
#   task). Defaults to "pinned".
# - BENCHMARK_METG_LAUNCH: "task" (one `Dagger.@spawn` per task) or "bulk"
#   (each timestep inside `Dagger.spawn_bulk`, which hands it to the scheduler
#   as one batch). Defaults to "task".
# - BENCHMARK_METG_NODES, _CORES, _PEAK_FLOPS, _THRESHOLD, _LOGDIR: Settings of
#   the analysis in `benchmark/metg.jl`; see its header.
# - BENCHMARK_SECONDS: Time budget (seconds) per benchmark. Defaults to "30".
# - BENCHMARK_SAMPLES: Max samples per benchmark. Defaults to "7".
# - BENCHMARK_WARMUPS: Untimed calls before sampling, with setup/teardown on
#   each call. Defaults to "1"; use "10" for steady-state allocation checks.
# - BENCHMARK_PROC_TIMEOUT: Wall-clock seconds to wait for a single benchmark
#   before assuming the worker is wedged, killing it, and treating it like an
#   OOM (skip this and larger scales, restart). Defaults to "3600".
# - BENCHMARK_WORKDIR: Directory for the orchestrator<->worker control files and
#   per-benchmark raw result JSONs. Defaults to a fresh temp dir; set it to keep
#   the intermediates around for debugging.
# - BENCHMARK_DTABLE_ROWS: Row count for the legacy "dtable" suite only.
#   Defaults to "1000000".
#
# GPU acceleration
# ----------------
# GPU accelerations use Dagger extensions from `CUDA`, `AMDGPU`, `oneAPI`,
# `Metal`, or `OpenCL`.
# These are intentionally not hard dependencies of the benchmark environment.
# Make them available to AirspeedVelocity with the `--add` flag, e.g.:
#
#     BENCHMARK=linalg:dagger+cuda \
#         benchpkg Dagger --rev dirty --path . \
#             --script benchmark/benchmarks.jl -a CUDA
#
# Combine with BENCHMARK_PROCS=1:2 for GPU+Distributed, or
# BENCHMARK_MPI_RANKS=2 for GPU+MPI. Every process/rank uses device 1 in its
# visible device set; ranks can share one GPU. Fixtures and timed operations
# use an explicit GPU scope and Float32. For local software-device validation,
# use opencl with BENCHMARK_OPENCL_SOFTWARE=true and add pocl_jll.

using BenchmarkTools
import JSON3
include(joinpath(@__DIR__, "threadpools.jl"))

# --- AirspeedVelocity integration ------------------------------------------
# AirspeedVelocity calls `run(SUITE)` and serializes whatever it returns. We run
# everything out-of-process at include time and wrap each measured `Trial` in a
# `PrecomputedTrial` leaf whose `run` just returns it, so AirspeedVelocity's
# `run(SUITE)`/`tune!(SUITE)` become no-ops that hand back the precomputed data.

struct PrecomputedTrial
    trial::BenchmarkTools.Trial
end
Base.run(b::PrecomputedTrial, args...; kwargs...) = b.trial
BenchmarkTools.tune!(b::PrecomputedTrial, args...; kwargs...) = b

# --- Orchestration ---------------------------------------------------------

const WORKDIR = let d = get(ENV, "BENCHMARK_WORKDIR", "")
    isempty(d) ? mktempdir() : (mkpath(d); abspath(d))
end
const MPI_RANKS = parse(Int, get(ENV, "BENCHMARK_MPI_RANKS", "0"))
if MPI_RANKS > 0
    using MPI
end
# Defaults to worker_mpi.jl (the SPMD worker) when BENCHMARK_MPI_RANKS is set,
# otherwise worker.jl (the incremental request/response worker); overridable
# either way via BENCHMARK_WORKER_SCRIPT.
const WORKER_SCRIPT = get(ENV, "BENCHMARK_WORKER_SCRIPT",
    joinpath(@__DIR__, MPI_RANKS > 0 ? "worker_mpi.jl" : "worker.jl"))
const JULIA_BIN = first(Base.julia_cmd().exec)
const NTHREADS = Threads.nthreads()
const PROC_TIMEOUT = parse(Float64, get(ENV, "BENCHMARK_PROC_TIMEOUT", "3600"))
const POLL = 0.05

worker_cmd() =
    `$JULIA_BIN --project=$(Base.active_project()) --startup-file=no --threads=$(benchmark_thread_spec(NTHREADS)) $WORKER_SCRIPT $WORKDIR`

function _atomic_write(path, data)
    tmp = path * ".tmp"
    open(io -> write(io, data), tmp, "w")
    mv(tmp, path; force=true)
    return nothing
end

# Spawn a fresh worker, clearing the stale control files first. Inherits the
# orchestrator's stdout/stderr (so worker logs are visible) and environment.
# `run(...; wait=false)` defaults to devnull, so connect both streams explicitly.
function spawn_worker()
    rm(joinpath(WORKDIR, "ready"); force=true)
    rm(joinpath(WORKDIR, "request.json"); force=true)
    rm(joinpath(WORKDIR, "request.json.tmp"); force=true)
    rm(joinpath(WORKDIR, "done"); force=true)
    rm(joinpath(WORKDIR, "results_mpi_manifest.json"); force=true)
    for name in readdir(WORKDIR)
        # A persisted workdir may contain response IDs from a preceding run.
        # Never accept those as responses from this newly started worker.
        (startswith(name, "error_mpi_rank_") || startswith(name, "response_") ||
         startswith(name, "result_")) || continue
        rm(joinpath(WORKDIR, name); force=true)
    end
    if MPI_RANKS > 0
        # `MPI.mpiexec` only sets up the environment mpiexec needs (library
        # paths for the bundled MPICH_jll, etc.) for the dynamic extent of the
        # callback (mirrors test/mpi/run.jl) -- so the actual `run` call must
        # happen *inside* the `do` block. Extracting the bare executable via
        # e.g. `MPI.mpiexec(identity)` and running it afterwards drops that
        # environment and the spawned process dies immediately.
        local proc
        MPI.mpiexec() do mpiexec
            proc = run(pipeline(`$mpiexec -n $MPI_RANKS $(worker_cmd())`;
                                stdout=stdout, stderr=stderr); wait=false)
        end
        return proc
    else
        return run(pipeline(worker_cmd(); stdout=stdout, stderr=stderr); wait=false)
    end
end

function wait_ready(proc; timeout=600)
    readypath = joinpath(WORKDIR, "ready")
    t0 = time()
    while !isfile(readypath)
        process_running(proc) || return false
        time() - t0 > timeout && return false
        sleep(POLL)
    end
    return true
end

send_request(id, action, keypath) =
    _atomic_write(joinpath(WORKDIR, "request.json"),
                  JSON3.write((; id=id, action=action, keypath=keypath)))

# Wait for a response to request `id`, or for the worker to die / time out.
# Returns an object with `status` and `message` fields. Preserve the worker's
# error text here: this orchestrator is the only output Airspeed reliably shows.
function await_response(proc, id)
    resppath = joinpath(WORKDIR, "response_$(id).json")
    t0 = time()
    while true
        if isfile(resppath)
            resp = try
                JSON3.read(read(resppath, String))
            catch
                nothing  # caught mid-write; retry
            end
            resp === nothing || return (;
                status=String(resp.status),
                message=hasproperty(resp, :message) ? String(resp.message) : "",
            )
        end
        process_running(proc) || return (; status="died", message="")
        time() - t0 > PROC_TIMEOUT && return (; status="timeout", message="")
        sleep(POLL)
    end
end

function run_all_external()
    results = Dict{Vector{String},BenchmarkTools.Trial}()

    proc = spawn_worker()
    if !wait_ready(proc)
        process_running(proc) && kill(proc)
        error("Benchmark worker failed to start")
    end

    plan = JSON3.read(read(joinpath(WORKDIR, "plan.json"), String))
    if isempty(plan)
        kill(proc)
        error("Benchmark worker produced an empty benchmark plan")
    end
    # Process in ascending-N order within each (suite, method) so that, after an
    # OOM at some N, every remaining same-group item is at N >= the failing N and
    # can be skipped.
    items = [(; keypath=String[string(k) for k in p.keypath],
               suite=String(p.suite), method=String(p.method), N=Int(p.N))
             for p in plan]
    sort!(items; by=it -> (it.suite, it.method, it.N))

    # (suite, method) => smallest N known to OOM; that N and anything larger is skipped.
    skip_at = Dict{Tuple{String,String},Int}()
    req_id = 0

    for it in items
        thr = get(skip_at, (it.suite, it.method), typemax(Int))
        if it.N >= 0 && it.N >= thr
            @info "Skipping (>= OOM scale): $(join(it.keypath, " / "))"
            continue
        end

        req_id += 1
        send_request(req_id, "run", it.keypath)
        response = await_response(proc, req_id)
        status = response.status

        if status == "ok"
            results[it.keypath] =
                BenchmarkTools.load(joinpath(WORKDIR, "result_$(req_id).json"))[1]
        elseif status == "missing"
            @warn "Worker has no such benchmark (capability probe differs?): $(join(it.keypath, " / "))"
        elseif status == "error"
            if occursin("+", it.method)
                kill(proc)
                try; wait(proc); catch; end
                error("GPU benchmark failed: $(join(it.keypath, " / ")): $(response.message)")
            end
            @warn "Benchmark errored (skipped): $(join(it.keypath, " / "))" message=response.message
        else  # "oom" / "died" / "timeout"
            @warn "Benchmark $(status); skipping this and larger scales of $(it.suite)/$(it.method)" benchmark = join(it.keypath, " / ")
            if it.N >= 0
                skip_at[(it.suite, it.method)] = min(get(skip_at, (it.suite, it.method), typemax(Int)), it.N)
            end
            if process_running(proc)
                kill(proc)
                try; wait(proc); catch; end
            end
            proc = spawn_worker()
            if !wait_ready(proc)
                @error "Worker failed to restart; returning partial results."
                return results
            end
        end
    end

    req_id += 1
    send_request(req_id, "exit", String[])
    if process_running(proc)
        try; wait(proc); catch; end
    end
    return results
end

# MPI counterpart to `run_all_external`: worker_mpi.jl is SPMD (every rank
# must run the identical benchmark at the same time), so there is no
# per-benchmark request/response round trip here -- the worker runs its
# entire flat pass unattended and signals completion via a `done` sentinel,
# which this just waits for (bounded by `PROC_TIMEOUT`, same as a single
# `await_response` would be) before loading whatever it produced.
function run_all_mpi()
    results = Dict{Vector{String},BenchmarkTools.Trial}()

    proc = spawn_worker()
    donepath = joinpath(WORKDIR, "done")
    completed = false
    t0 = time()
    while !isfile(donepath)
        if !process_running(proc)
            break
        end
        if time() - t0 > PROC_TIMEOUT
            @warn "MPI benchmark run exceeded $(PROC_TIMEOUT)s; killing and returning partial results."
            kill(proc)
            break
        end
        sleep(POLL)
    end
    completed = isfile(donepath)
    if process_running(proc)
        try; wait(proc); catch; end
    end

    if !completed
        errorpaths = sort!(filter(name -> startswith(name, "error_mpi_rank_") &&
                                          endswith(name, ".json"),
                                  readdir(WORKDIR)))
        if !isempty(errorpaths)
            errorpath = joinpath(WORKDIR, first(errorpaths))
            failure = JSON3.read(read(errorpath, String))
            error("MPI benchmark rank $(failure.rank) failed while running $(failure.benchmark):\n$(failure.exception)")
        end
        error("MPI benchmark worker exited before signaling completion")
    end

    manifestpath = joinpath(WORKDIR, "results_mpi_manifest.json")
    isfile(manifestpath) || error("MPI benchmark worker produced no result manifest")
    manifest = JSON3.read(read(manifestpath, String))
    isempty(manifest) && error("MPI benchmark worker produced an empty result manifest")
    for entry in manifest
        kp = String[string(k) for k in entry.keypath]
        resultpath = joinpath(WORKDIR, String(entry.file))
        isfile(resultpath) || continue
        results[kp] = BenchmarkTools.load(resultpath)[1]
    end
    return results
end

# --- Assemble SUITE from the externally-measured trials ---------------------

const SUITE = BenchmarkGroup()
for (keypath, trial) in (MPI_RANKS > 0 ? run_all_mpi() : run_all_external())
    SUITE[keypath] = PrecomputedTrial(trial)
end

# --- Standalone execution (skipped when run under AirspeedVelocity) ---------
# AirspeedVelocity includes this file inside a module and runs SUITE itself, so
# the block below only triggers when the script is executed directly.
if abspath(PROGRAM_FILE) == @__FILE__
    println()
    foreach(BenchmarkTools.leaves(run(SUITE))) do (keys, trial)
        println(join(keys, " / "), " => ", minimum(trial))
    end
end
