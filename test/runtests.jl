IN_CI = parse(Bool, get(ENV, "CI", "0"))

USE_CUDA = parse(Bool, get(ENV, "CI_USE_CUDA", "0"))
USE_ROCM = parse(Bool, get(ENV, "CI_USE_ROCM", "0"))
USE_ONEAPI = parse(Bool, get(ENV, "CI_USE_ONEAPI", "0"))
USE_METAL = parse(Bool, get(ENV, "CI_USE_METAL", "0"))
USE_OPENCL = parse(Bool, get(ENV, "CI_USE_OPENCL", "0"))
USE_GPU = USE_CUDA || USE_ROCM || USE_ONEAPI || USE_METAL || USE_OPENCL

# Finch is a heavy optional dependency (precompilation takes minutes), so it is
# not a default test dependency. The dedicated Finch CI job signals via this
# variable to `Pkg.add` Finch and run only the Finch-backed tests.
USE_FINCH = parse(Bool, get(ENV, "CI_TEST_FINCH", "0"))
# Enzyme-based autodiff tests run in a dedicated job: Enzyme is heavy to load,
# is only a weak dependency, and is `Pkg.add`ed on demand by that job.
USE_ENZYME = parse(Bool, get(ENV, "CI_ENZYME", "0"))

# Exploratory autodiff tests for non-Enzyme DifferentiationInterface backends
# (ForwardDiff/ReverseDiff/FiniteDiff/FiniteDifferences). These run in a
# dedicated, non-blocking job and are not expected to all pass yet.
USE_DI_BACKENDS = parse(Bool, get(ENV, "CI_DI_BACKENDS", "0"))

tests = [
    # Runs first deliberately: its steady-state allocation measurements need a
    # pristine process — suites leave per-process residue (grown scheduler
    # state, logging side effects) that inflates per-call counts, and the
    # bounds are calibrated against a fresh process.
    ("Allocations", "allocations.jl"),
    ("Thunk", "thunk.jl"),
    ("Scheduler", "scheduler.jl"),
    ("Processors", "processors.jl"),
    ("Uniform Placement", "uniform-placement.jl"),
    ("Processor Grids", "procgrid.jl"),
    ("Memory Spaces", "memory-spaces.jl"),
    ("Logging", "logging.jl"),
    ("Checkpointing", "checkpoint.jl"),
    ("Scopes", "scopes.jl"),
    ("Options", "options.jl"),
    ("Mutation", "mutation.jl"),
    ("Task Queues", "task-queues.jl"),
    ("Task Affinity", "task-affinity.jl"),
    ("Thread Pinning", "threadpinning.jl"),
    ("Datadeps", "datadeps.jl"),
    ("Streaming", "streaming.jl"),
    ("Domain Utilities", "domain.jl"),
    ("Array - Allocation", "array/allocation.jl"),
    ("Array - Indexing", "array/indexing.jl"),
    ("Array - Core", "array/core.jl"),
    ("Array - Copyto", "array/copyto.jl"),
    ("Array - MapReduce", "array/mapreduce.jl"),
    ("Array - Broadcast", "array/broadcast.jl"),
    ("Array - LinearAlgebra - Core", "array/linalg/core.jl"),
    ("Array - LinearAlgebra - Arithmetic", "array/linalg/arithmetic.jl"),
    ("Array - LinearAlgebra - Matmul", "array/linalg/matmul.jl"),
    ("Array - LinearAlgebra - Matmul (Sparse, quick)", "array/linalg/matmul_sparse.jl"),
    ("Array - LinearAlgebra - Matmul (Finch, quick)", "array/linalg/matmul_finch.jl"),
    ("Array - LinearAlgebra - Cholesky", "array/linalg/cholesky.jl"),
    ("Array - LinearAlgebra - LU", "array/linalg/lu.jl"),
    ("Array - LinearAlgebra - Solve", "array/linalg/solve.jl"),
    ("Array - LinearAlgebra - QR", "array/linalg/qr.jl"),
    ("Array - LinearAlgebra - SVD", "array/linalg/svd.jl"),
    ("Array - LinearAlgebra - Iterative Solvers", "array/linalg/iterativesolvers.jl"),
    ("Array - LinearAlgebra - Sparse Direct", "array/linalg/sparsedirect.jl"),
    ("Array - Permute", "array/permute.jl"),
    ("Array - Random", "array/random.jl"),
    ("Array - Stencils", "array/stencil.jl"),
    ("Array - FFT", "array/fft.jl"),
    ("GPU", "gpu.jl"),
    #("Caching", "cache.jl"),
    ("Disk Caching", "diskcaching.jl"),
    ("File IO", "file-io.jl"),
    ("Reusable Data Structures", "reuse.jl"),
    ("External Languages - Python", "extlang/python.jl"),
    ("Precompilation", "precompile.jl"),
    ("Preferences", "preferences.jl"),
    ("Autodiff - Enzyme", "enzyme.jl"),
    ("Autodiff - Enzyme (GPU)", "enzyme_gpu.jl"),
    ("Autodiff - DI Backends", "di_backends.jl"),
    #("Fault Tolerance", "fault-tolerance.jl"),
]
if USE_GPU
    # Only run GPU tests
    tests = [
        ("GPU", "gpu.jl"),
        ("Array - Stencils", "array/stencil.jl"),
    ]
end
if USE_FINCH
    # Only run the Finch-backed tests in the dedicated Finch CI job.
    tests = [
        ("Array - LinearAlgebra - Matmul (Finch)", "array/linalg/matmul_finch.jl"),
    ]
end
if USE_ENZYME && USE_GPU
    # A GPU job with autodiff enabled: only the GPU autodiff tests.
    tests = [
        ("Autodiff - Enzyme (GPU)", "enzyme_gpu.jl"),
    ]
elseif USE_ENZYME
    # Only run the autodiff tests in the Enzyme job.
    tests = [
        ("Autodiff - Enzyme", "enzyme.jl"),
    ]
elseif USE_DI_BACKENDS
    # Only run the exploratory DI-backend autodiff tests in their own job.
    tests = [
        ("Autodiff - DI Backends", "di_backends.jl"),
    ]
end
all_test_names = map(test -> replace(last(test), ".jl"=>""), tests)

# Tests excluded from default runs; they only run when explicitly requested via
# `--test` or enabled by an environment signal. Finch's precompilation is very
# heavy, so its tests are opt-in (except in the dedicated Finch job, where we
# explicitly want them to run).
optin_test_names = USE_FINCH ? String[] : String[
    "array/linalg/matmul_finch",
]
# Enzyme and the DI backends are likewise heavy, weak dependencies that are
# only installed on demand (see `optional_packages` below).
USE_ENZYME || append!(optin_test_names, ["enzyme", "enzyme_gpu"])
USE_DI_BACKENDS || push!(optin_test_names, "di_backends")

additional_workers::Int = 3
# AMDGPU's persistent host-call tasks can monopolize a worker's only thread.
worker_threads::Int = USE_ROCM ? 2 : 1

direct_test_run = PROGRAM_FILE != "" && realpath(PROGRAM_FILE) == @__FILE__
if direct_test_run
    using Pkg
    Pkg.activate(@__DIR__)
    # Resolve direct invocations in one project, as Pkg.test does.
    # A repository project ahead of it in LOAD_PATH can shadow backend versions.
    Pkg.develop([PackageSpec(path=joinpath(@__DIR__, "..")),
                 PackageSpec(path=joinpath(@__DIR__, "..", "lib", "TimespanLogging"))])
    try
        Pkg.instantiate()
    catch
    end
end

# Pkg.test supplies test_args through ARGS without setting PROGRAM_FILE.
if direct_test_run || !isempty(ARGS)
    using Pkg
    using ArgParse
    s = ArgParseSettings(description = "Dagger Testsuite")
    @eval begin
        @add_arg_table! s begin
            "--test"
                nargs = 1
                action = :append_arg
                arg_type = String
                help = "Enables the specified test to run in the testsuite"
            "--no-test"
                nargs = 1
                action = :append_arg
                arg_type = String
                help = "Disables the specified test from running in the testsuite"
            "-s", "--simulate"
                action = :store_true
                help = "Don't actually run the tests"
            "-p", "--procs"
                arg_type = Int
                default = additional_workers
                help = "How many additional workers to launch"
            "-t", "--threads"
                arg_type = Int
                default = worker_threads
                help = "How many threads to give each additional worker"
            "-v", "--verbose"
                action = :store_true
                help = "Run the tests with debug logs from Dagger"
            "-O", "--offline"
                action = :store_true
                help = "Set Pkg into offline mode"
        end
    end

    parsed_args = parse_args(s)
    to_test = String[]
    if isempty(parsed_args["test"])
        to_test = filter(!in(optin_test_names), copy(all_test_names))
    else
        for _test in parsed_args["test"]
            test = only(_test)
            if isdir(joinpath(@__DIR__, test))
                for (_, other_test_path) in tests
                    if startswith(other_test_path, test)
                        push!(to_test, replace(other_test_path, ".jl"=>""))
                    end
                end
            elseif test in all_test_names
                push!(to_test, test)
            else
                println(stderr, "Unknown test: $test")
                println(stderr, "Available tests:")
                for ((test_title, _), test_name) in zip(tests, all_test_names)
                    println(stderr, "  $test_name: $test_title")
                end
                exit(1)
            end
        end
    end
    for _test in parsed_args["no-test"]
        test = only(_test)
        if isdir(joinpath(@__DIR__, test))
            for (_, other_test_path) in tests
                if startswith(other_test_path, test)
                    filter!(x -> x != replace(other_test_path, ".jl"=>""), to_test)
                end
            end
        elseif test in all_test_names
            filter!(x -> x != test, to_test)
        else
            println(stderr, "Unknown test: $test")
            println(stderr, "Available tests:")
            for ((test_title, _), test_name) in zip(tests, all_test_names)
                println(stderr, "  $test_name: $test_title")
            end
            exit(1)
        end
    end

    @info "Running tests: $(join(to_test, ", "))"
    parsed_args["simulate"] && exit(0)

    additional_workers = parsed_args["procs"]
    worker_threads = parsed_args["threads"]

    if parsed_args["verbose"]
        ENV["JULIA_DEBUG"] = "Dagger"
    end

    if parsed_args["offline"]
        Pkg.UPDATED_REGISTRY_THIS_SESSION[] = true
        Pkg.offline(true)
    end
else
    to_test = filter(!in(optin_test_names), all_test_names)
    @info "Running all tests"
end
flush(stdout)
flush(stderr)

# Resolve optional dependencies before loading Dagger (and its dependencies) or
# starting workers. Adding a GPU backend can downgrade LLVM/Atomix; a process
# that already loaded them cannot switch to the newly resolved versions.
run_enzyme = "enzyme" in to_test || "enzyme_gpu" in to_test
run_di_backends = "di_backends" in to_test
if USE_GPU || USE_FINCH || run_enzyme || run_di_backends || "extlang/python" in to_test
    using Pkg
    optional_packages = String[]
    USE_CUDA && push!(optional_packages, "CUDA")
    USE_ROCM && append!(optional_packages, ["AMDGPU", "AMDGPU_LLVM_Backend_jll"])
    USE_ONEAPI && push!(optional_packages, "oneAPI")
    USE_METAL && push!(optional_packages, "Metal")
    USE_OPENCL && append!(optional_packages, ["OpenCL", "pocl_jll"])
    USE_FINCH && push!(optional_packages, "Finch")
    run_enzyme && append!(optional_packages, ["Enzyme", "DifferentiationInterface"])
    if run_di_backends
        append!(optional_packages, ["DifferentiationInterface", "ForwardDiff", "ReverseDiff",
                                    "FiniteDiff", "FiniteDifferences"])
    end
    unique!(optional_packages)
    if "extlang/python" in to_test
        append!(optional_packages, ["CondaPkg", "PythonCall"])
    end
    Pkg.add(optional_packages)
end

# Select the transport before loading Dagger, MemPool, or TimespanLogging:
# all three packages must resolve the same preference on every worker.
if haskey(ENV, "CI_DISTRIBUTED_PACKAGE")
    using Preferences
    distributed_package = ENV["CI_DISTRIBUTED_PACKAGE"]
    distributed_package in ("Distributed", "DistributedNext") ||
        error("Invalid CI_DISTRIBUTED_PACKAGE: $distributed_package")
    for package in ("Dagger", "MemPool", "TimespanLogging")
        Preferences.set_preferences!(package, "distributed-package" => distributed_package; force=true)
    end
end
using Dagger
const Distributed = parentmodule(Dagger.myid)
using .Distributed
include("worker_setup.jl")
if additional_workers > 0
    # We put this inside a branch because addprocs() takes a minimum of 1s to
    # complete even if doing nothing, which is annoying.
    # Pkg.test runs in a temporary project containing the test-only backends.
    # Workers must use that same resolution, rather than the repository project.
    add_test_workers(Distributed, additional_workers; threads=worker_threads)
end

include("imports.jl")
include("util.jl")
include("fakeproc.jl")

using Test
using UUIDs
@everywhere import MemPool

@everywhere MemPool.MEM_RESERVED[] = 0

GPU_SCOPES = Pair{Symbol, Dagger.AbstractScope}[]
if USE_GPU
    include("setup_gpu.jl")
end

try
    for test in to_test
        test_title = tests[findfirst(x->x[2]==test * ".jl", tests)][1]
        test_name = all_test_names[findfirst(x->x==test, all_test_names)]
        println()
        @info "Testing $test_title ($test_name)"
        flush(stdout)
        flush(stderr)
        @testset "$test_title" include(test * ".jl")
        flush(stdout)
        flush(stderr)
    end
catch
    printstyled(stderr, "Tests Failed!\n"; color=:red)
    rethrow()
finally
    state = Dagger.Sch.EAGER_STATE[]
    if state !== nothing
        notify(state.halt)
        # Scheduler teardown performs RPCs to workers. Wait for those calls to
        # finish before removing their sockets; a fixed sleep races cold
        # compilation and can produce transport errors after passing tests.
        lock(Dagger.Sch.EAGER_STATE_LOCK) do
            while Dagger.Sch.EAGER_INIT[]
                wait(Dagger.Sch.EAGER_STATE_LOCK)
            end
        end
    end
    if nprocs() > 1
        rmprocs(workers())
    end
end

printstyled(stderr, "Tests Completed!\n"; color=:green)
