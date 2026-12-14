# Launch an MPI test script through the MPI.jl-provided `mpiexec`, so no
# system MPI installation is required (MPI.jl uses its configured binary,
# MPICH_jll by default). The child processes inherit the active project.
#
# Usage:
#   julia --project=<env> test/mpi/run.jl <nranks> <threads> <script> [args...]
#
# Example:
#   julia --project=test/mpi/env test/mpi/run.jl 4 2 test/mpi/cpu.jl

using MPI

nranks = parse(Int, ARGS[1])
threads = ARGS[2]
script = ARGS[3]
extra = ARGS[4:end]
project = Base.active_project()
juliabin = Base.julia_cmd().exec[1]
# Base.julia_cmd().exec[1] selects only the executable. Preserve enabled
# instrumentation explicitly so ranks emit coverage too. Each rank uses
# Julia's default PID-qualified .cov files, which the coverage action merges.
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


MPI.mpiexec() do mpiexec
    cmd = `$mpiexec -n $nranks $juliabin $coverage_args --project=$project --threads=$threads $script $extra`
    @info "Launching MPI job" nranks threads script
    proc = run(ignorestatus(cmd))
    exit(proc.exitcode)
end
