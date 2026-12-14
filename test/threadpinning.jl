# Checks that ThreadPinning.jl pins the threads Dagger runs tasks on, inside the
# CPU mask a process was started with (see docs/src/threadpinning.md).
# Linux only: skipped without Linux, `taskset`, four allowed CPUs, or ThreadPinning.

# CPU ids listed in the process's affinity mask (Linux: /proc/self/status).
function allowed_cpu_ids()
    cpus = Int[]
    for line in eachline("/proc/self/status")
        m = match(r"^Cpus_allowed_list:\s*(\S+)", line)
        m === nothing && continue
        for part in split(m.captures[1], ',')
            r = split(part, '-')
            append!(cpus, length(r) == 1 ? [parse(Int, r[1])] :
                          collect(parse(Int, r[1]):parse(Int, r[2])))
        end
    end
    return sort!(cpus)
end

const PINNING_CHILD_SCRIPT = raw"""
using Dagger, ThreadPinning
nt = Threads.nthreads(:default)
# Run some tasks first, so pinning happens on a warmed-up scheduler.
fetch.([Dagger.@spawn(sum(1:100)) for _ in 1:8])
pinthreads(:affinitymask)
first_ids = collect(getcpuids())
pinthreads(:affinitymask)
second_ids = collect(getcpuids())
println("FIRST ", join(first_ids, ","))
println("SECOND ", join(second_ids, ","))
# Ask each thread's processor where its tasks run.
where_am_i() = (Threads.threadid(), ThreadPinning.getcpuid())
for t in 1:nt
    t_ = Dagger.@spawn scope=Dagger.scope(worker=1, thread=t) where_am_i()
    tid, cpu = fetch(t_)
    println("TASK ", t, " ", tid, " ", cpu)
end
"""

function run_pinned_child(cpu_list::String, nthreads::Int)
    mktempdir() do dir
        script = joinpath(dir, "child.jl")
        write(script, PINNING_CHILD_SCRIPT)
        load_path = join(Base.load_path(), ':')
        # Julia 1.10/1.11 reject an explicit zero interactive count. Their
        # single-count form already starts without interactive threads.
        thread_spec = VERSION < v"1.12" ? string(nthreads) : "$nthreads,0"
        cmd = `taskset -c $cpu_list $(Base.julia_cmd()) --startup-file=no -t $thread_spec $script`
        cmd = addenv(cmd, "JULIA_LOAD_PATH" => load_path)
        out = IOBuffer()
        proc = run(pipeline(ignorestatus(cmd); stdout=out, stderr=stderr))
        return proc.exitcode, String(take!(out))
    end
end

@testset "ThreadPinning" begin
    skip_reason = if !Sys.islinux()
        "pinning is only exercised on Linux"
    elseif Sys.which("taskset") === nothing
        "`taskset` not found"
    elseif Base.find_package("ThreadPinning") === nothing
        "ThreadPinning is not available"
    elseif length(allowed_cpu_ids()) < 4
        "fewer than four CPUs allowed"
    else
        nothing
    end

    if skip_reason !== nothing
        @info "Skipping ThreadPinning test: $skip_reason"
        @test_skip false
    else
        allowed = allowed_cpu_ids()
        for nthreads in (2, 4)
            # The last `nthreads` allowed CPUs: a mask that does not start at
            # CPU 0 whenever more CPUs than threads are allowed.
            mask = allowed[end-nthreads+1:end]
            code, out = run_pinned_child(join(mask, ','), nthreads)
            @test code == 0
            first_ids = second_ids = Int[]
            task_cpus = Int[]
            task_tids = Int[]
            for line in split(out, '\n')
                f = split(strip(line))
                isempty(f) && continue
                if f[1] == "FIRST"
                    first_ids = parse.(Int, split(f[2], ','))
                elseif f[1] == "SECOND"
                    second_ids = parse.(Int, split(f[2], ','))
                elseif f[1] == "TASK"
                    push!(task_tids, parse(Int, f[3])); push!(task_cpus, parse(Int, f[4]))
                end
            end
            @test length(first_ids) == nthreads
            # getcpuids is 0-based, like the mask above
            @test all(in(mask), first_ids)
            @test allunique(first_ids)
            @test second_ids == first_ids
            @test task_tids == collect(1:nthreads)
            @test all(in(mask), task_cpus)
            @test allunique(task_cpus)
        end
    end
end
