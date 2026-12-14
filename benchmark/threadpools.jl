# Shared by the CI driver, benchmark orchestrator and Distributed worker setup.
# They launch the current Julia executable. Remote deployments must provide
# that same Julia version at the executable path used by Distributed.
function benchmark_thread_spec(threads)
    spec = string(threads)
    # Preserve an explicitly requested pool topology (and let Julia validate it).
    occursin(',', spec) && return spec
    # Julia 1.10/1.11 reject an explicit zero interactive count; their bare
    # default-pool count already leaves the interactive pool disabled.
    return VERSION >= v"1.12.0-DEV" ? "$spec,0" : spec
end

# AirspeedVelocity launches bare `julia`, including its load-time samples.
# Keep that binary aligned with the VERSION used to select the thread syntax.
function with_benchmark_julia(f)
    path = get(ENV, "PATH", "")
    selected = isempty(path) ? Sys.BINDIR :
        string(Sys.BINDIR, Sys.iswindows() ? ';' : ':', path)
    return withenv(f, "PATH" => selected)
end
