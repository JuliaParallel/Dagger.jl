# Run the MPI autotuning tests (test/mpi/autotune.jl), one MPI job per mode:
# a failure case must not share a job with later tests, since it may leave
# Dagger's SPMD state desynchronized.
#
# Usage:
#   julia --project=test/mpi/env test/mpi/run_autotune.jl <nranks> [modes...]
#
# Modes are those of autotune.jl, plus `persist`, which trains and then
# replays in two jobs launched MPMD: every rank runs its own copy of
# autotune.jl from its own directory, with its own project (and so its own
# LocalPreferences.toml). That checks that only rank 0 writes, that every rank
# restores from rank 0's preferences alone, and that decision keys do not
# depend on where each rank's copy of the application lives.

using MPI

const ALL_MODES = ["main", "wait", "error", "error-early", "diverge", "strategies", "replicable-diverge", "persist"]
nranks = parse(Int, ARGS[1])
modes = length(ARGS) > 1 ? ARGS[2:end] : ALL_MODES
threads = "2"
script = joinpath(@__DIR__, "autotune.jl")
project = Base.active_project()
juliabin = Base.julia_cmd().exec[1]
# As in run.jl: forward enabled coverage to the ranks.
options = Base.JLOptions()
coverage_args = if options.code_coverage == 1
    ["--code-coverage=user"]
elseif options.code_coverage == 2
    ["--code-coverage=all"]
elseif options.code_coverage == 3
    ["--code-coverage=@$(unsafe_string(options.tracked_path))"]
else
    String[]
end
rank_args(proj, file, mode) =
    ["-n", "1", juliabin, coverage_args..., "--project=$proj", "--threads=$threads", file, mode]

function launch(args::Vector{String}, env::Pair{String,String}...)
    return MPI.mpiexec() do mpiexec
        cmd = addenv(`$mpiexec $args`, env...)
        run(ignorestatus(cmd)).exitcode
    end
end

const DAGGER_UUID = "d58978e5-989f-55fb-8d15-ea34adc7bf54"
function run_persist()
    mktempdir() do root
        # One directory per rank, each a project that names Dagger only under
        # [extras]: enough for preferences to be read and written there, while
        # Dagger and MPI still load from this environment, next in the load path.
        dirs = map(0:nranks-1) do r
            dir = mkpath(joinpath(root, "rank$r", "app"))
            write(joinpath(dir, "Project.toml"), "[extras]\nDagger = \"$DAGGER_UUID\"\n")
            cp(script, joinpath(dir, "autotune.jl"))
            dir
        end
        load_path = join(["@", dirname(project), "@stdlib"], Sys.iswindows() ? ';' : ':')
        for mode in ("persist-train", "persist-replay")
            args = String[]
            for (r, dir) in enumerate(dirs)
                r > 1 && push!(args, ":")
                append!(args, rank_args(dir, joinpath(dir, "autotune.jl"), mode))
            end
            @info "Launching MPMD MPI job" nranks mode
            code = launch(args, "JULIA_LOAD_PATH" => load_path)
            code == 0 || return code
        end
        return 0
    end
end

failed = String[]
for mode in modes
    code = if mode == "persist"
        run_persist()
    else
        @info "Launching MPI job" nranks mode
        args = ["-n", string(nranks), juliabin, coverage_args..., "--project=$project",
                "--threads=$threads", script, mode]
        # A rank that fails early leaves its peers waiting inside the benchmark
        # until their deadlock timers fire; keep that short.
        mode == "error-early" ? launch(args, "JULIA_DAGGER_MPI_TIMEOUT_PERIOD" => "15") : launch(args)
    end
    code == 0 || push!(failed, mode)
end
isempty(failed) || (@error "MPI autotuning modes failed" failed; exit(1))
@info "All MPI autotuning modes passed" nranks modes
