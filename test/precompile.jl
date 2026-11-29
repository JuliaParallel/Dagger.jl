import UUIDs: uuid4

# Precompiling a package whose top level runs a Dagger task, in a subprocess.
# Julia writes a package image only once its event loop is idle; an active
# libuv handle that never closes (such as a periodic `sleep` in a background
# task Dagger starts on demand) makes that wait last forever, printing a notice
# every 15 seconds. The notice appears as soon as the wait exceeds 10 ms, so the
# subprocess is stopped as soon as it is seen.
#
# The notice's wording depends on the Julia version (`wait_empty_func` in
# `src/jl_uv.c`): 1.10-1.12 print "waiting for IO to finish:", and 1.13 and
# later print "Waiting for background task / IO / timer to finish:".
const PRECOMPILE_WAIT_NOTICE =
    r"waiting for (?:IO|background task / IO / timer) to finish"i
function precompile_downstream_package(pkg_code::String; timeout::Real)
    mktempdir() do dir
        name = "DaggerDownstreamWorkload"
        pkgdir = joinpath(dir, name)
        mkpath(joinpath(pkgdir, "src"))
        write(joinpath(pkgdir, "Project.toml"), """
            name = "$name"
            uuid = "$(uuid4())"
            version = "0.1.0"

            [deps]
            Dagger = "$(Base.PkgId(Dagger).uuid)"
            """)
        write(joinpath(pkgdir, "src", "$name.jl"), """
            module $name
            using Dagger
            $pkg_code
            end
            """)

        # The package's own directory is its environment. It goes last: Julia
        # locates a package's dependencies only in the environment that
        # provides the package or in those before it, which is where this
        # process finds Dagger. Dagger's existing image is reused, so only the
        # small package is compiled. The new image goes into a temporary
        # depot, which is removed afterwards.
        sep = Sys.iswindows() ? ';' : ':'
        load_path = join([Base.load_path(); pkgdir], sep)
        depot_path = join([joinpath(dir, "depot"); DEPOT_PATH], sep)
        code = "Base.compilecache(Base.identify_package(\"$name\"))"
        cmd = `$(Base.julia_cmd()) --startup-file=no -e $code`
        cmd = addenv(cmd, "JULIA_LOAD_PATH" => load_path,
                          "JULIA_DEPOT_PATH" => depot_path)
        # `compilecache` writes the image from a child process of its own.
        # Run the pair in a new process group so that both can be stopped.
        cmd = Cmd(cmd; detach=true)

        out = Pipe()
        proc = run(pipeline(cmd; stdout=out, stderr=out); wait=false)
        close(out.in)
        stop!() = if Sys.iswindows()
            kill(proc)
        else
            ccall(:kill, Cint, (Cint, Cint), -getpid(proc), Base.SIGKILL)
        end
        lines = String[]
        reader = Threads.@spawn for line in eachline(out)
            push!(lines, line)
            occursin(PRECOMPILE_WAIT_NOTICE, line) && stop!()
        end
        start = time()
        hung = timedwait(() -> process_exited(proc), timeout; pollint=0.5) != :ok
        hung && stop!()
        wait(proc)
        wait(reader)
        return (; hung, success=success(proc), lines, elapsed=time() - start)
    end
end

@testset "Precompilation" begin
    @testset "Downstream workload finishes" begin
        # An ordinary precompile workload: run one task, leave Dagger running.
        result = precompile_downstream_package("const RESULT = fetch(Dagger.@spawn 1 + 1)";
                                               timeout=600)
        if result.hung || !result.success
            @info "Downstream precompilation output" elapsed=result.elapsed
            foreach(println, result.lines)
        end
        @test !result.hung
        @test result.success
        @test !any(line -> occursin(PRECOMPILE_WAIT_NOTICE, line), result.lines)
    end

    @testset "Tracked tasks stay bounded" begin
        tracked = Dagger.Sch.ERRORMONITOR_TRACKED
        # Earlier suites leave many long-lived tasks tracked (hundreds with
        # several threaded workers), so bound the list relative to them: a
        # sweep leaves at most the live entries and allows the list to double.
        before = lock(length, tracked)
        # A tracked task that never finishes must survive every sweep.
        cond = Threads.Event()
        live = Threads.@spawn wait(cond)
        Dagger.Sch.errormonitor_tracked("precompile test: live", live)
        for i in 1:10_000
            t = Threads.@spawn nothing
            wait(t)
            Dagger.Sch.errormonitor_tracked("precompile test: done", t)
        end
        lock(tracked) do list
            @test length(list) <= 2 * (before + 1) + Dagger.Sch.ERRORMONITOR_SWEEP_MIN
            @test any(o -> last(o) === live, list)
        end
        notify(cond)
        wait(live)
    end

    @testset "Tracked task failures are still reported" begin
        # The list's sweep only prunes entries; reporting a failure is the job
        # of the `errormonitor` attached to the task itself.
        output = mktemp() do path, io
            redirect_stderr(io) do
                t = Threads.@spawn error("tracked task failure for the precompile test")
                Dagger.Sch.errormonitor_tracked("precompile test: failed", t)
                try; wait(t); catch; end
                # The monitor prints from its own task once `t` has finished.
                timedwait(() -> (flush(io); filesize(path) > 0), 10)
            end
            close(io)
            read(path, String)
        end
        @test occursin("tracked task failure for the precompile test", output)
    end
end
