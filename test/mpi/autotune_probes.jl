# Phase-1 feasibility probes for MPI support in the application autotuner.
# Not a test suite: each mode prints measurements on rank 0. See
# AUTOTUNE_MPI_DESIGN.md for what each probe is meant to settle.
#
#   julia --project=test/mpi/env test/mpi/run.jl <nranks> <threads> \
#       test/mpi/autotune_probes.jl <mode>
#
# Modes:
#   keys           are decision-site keys identical across ranks?
#   latency        cost of candidate decision-time collectives vs. allocation
#   interleave     decision collectives interleaved with Datadeps traffic
#   counterexample decisions that are NOT at a sequential root-task point
#   failure        do AutotuneFailure / errors in tasks arrive on every rank?
#   layouts        do the tuner's named layouts work over MPI processors?
#
# Environment: PROBE_CHECKS=1 enables check_uniformity!; PROBE_ITERS sets the
# interleave iteration count.

using Dagger, MPI, LinearAlgebra, Statistics, Random
using Dagger: In, InOut
const MPIExt = Base.get_extension(Dagger, :MPIExt)

Dagger.accelerate!(:mpi)
const comm = MPI.COMM_WORLD
const rank = MPI.Comm_rank(comm)
const nranks = MPI.Comm_size(comm)
const accel = Dagger.current_acceleration()
const MODE = isempty(ARGS) ? "keys" : ARGS[1]
const CHECKS = get(ENV, "PROBE_CHECKS", "0") == "1"
Dagger.check_uniformity!(CHECKS)

# Reserved tags. Ordinary Dagger tags are thunk/ref ids (small here);
# `compare_all` uses tag_ub on COMM_WORLD. The relay comm's ordinary tags are
# also thunk ids, so tag_ub is free there.
const TAG_GATHER = UInt32(MPI.tag_ub() - 1)
const TAG_DECIDE = UInt32(MPI.tag_ub() - 2)
const TAG_RELAY = UInt32(MPI.tag_ub())

say(args...) = rank == 0 && (println(args...); flush(stdout))

# Gather one value per rank to rank 0 with Dagger's yield-based P2P.
function gather0(x)
    rank == 0 || (MPIExt.send_yield(x, comm, 0, TAG_GATHER); return nothing)
    vals = Any[x]
    for r in 1:nranks-1
        push!(vals, MPIExt.recv_yield(comm, r, TAG_GATHER))
    end
    return vals
end

# Candidate decision primitives.
# (a) tree broadcast on COMM_WORLD, as poolget/fetch use at sequential points
decide_tree(seq, idx) = MPIExt.bcast_yield(comm, 0, TAG_DECIDE, rank == 0 ? (seq, idx) : nothing)
# (b) relay broadcast on the duplicated comm, as execute! metadata uses: the
#     root fires and returns, the relay forwards on arrival
decide_relay(seq, idx) = MPIExt.bcast_meta_yield(comm, 0, TAG_RELAY, rank == 0 ? (seq, idx) : nothing)
# (c) all-to-all compare, check_uniform's primitive
agree(x) = MPIExt.compare_all(x, comm)
# (d) trial-cost reduction: gather to 0, max, tree broadcast back
function allmax(x::Float64)
    vals = gather0(x)
    return MPIExt.bcast_yield(comm, 0, TAG_DECIDE, rank == 0 ? maximum(vals) : nothing)
end

function timeit(f, n)
    ts = Float64[]
    for i in 1:n
        t0 = time_ns()
        f(i)
        push!(ts, (time_ns() - t0) / 1e3)
    end
    return ts
end
summ(ts) = (med=round(median(ts); digits=1), p90=round(quantile(ts, 0.9); digits=1),
            max=round(maximum(ts); digits=1))
function report(label, ts)
    sums = gather0(summ(ts))
    rank == 0 || return
    println(rpad(label, 46), " µs per rank (median/p90/max): ",
            join(("r$(i-1)=$(s.med)/$(s.p90)/$(s.max)" for (i, s) in enumerate(sums)), "  "))
    flush(stdout)
end

# ---------------------------------------------------------------------------
# Hooks: replace the autotuner's MPI guards with recorders, so the real
# allocation call paths reach a decision point under MPI.

const SESSION = Ref{Any}(nothing)
const RECORDS = Any[]
const FORCED = Ref(:arbitrary)

# A rank-portable rendering of a trace: module, function, line and file
# basename, never an absolute path or a file hash.
function portable_trace(bt, root)
    io = IOBuffer()
    for frame in stacktrace(bt)
        frame.from_c && continue
        file = String(frame.file)
        linfo = frame.linfo
        linfo isa Core.CodeInstance && (linfo = linfo.def)
        m = linfo isa Core.MethodInstance ? linfo.def : nothing
        if m isa Method
            first(Base.fullname(m.module)) in (:Base, :Core) && continue
        elseif Dagger._autotune_base_file(file)
            continue
        end
        print(io, m isa Method ? string(m.module) : "-", ':', frame.func, ':', frame.line, ':',
              basename(file), ';')
        (m === root || frame.func === root.name) && break
    end
    return String(take!(io))
end

function record!(kind, dims)
    session = SESSION[]
    ntraces = length(Dagger.AUTOTUNE_TRACES)
    t0 = time_ns()
    sitekeys, files, found_root = Dagger._autotune_path_keys(kind, dims, nothing, session)
    t_keys = (time_ns() - t0) / 1e3
    miss = length(Dagger.AUTOTUNE_TRACES) > ntraces
    port = portable_trace(backtrace(), session.root)
    content = Dagger._autotune_digest(join(sort!(collect(values(files))), ','))
    push!(RECORDS, (; kind, dims, found_root, raw=isempty(sitekeys) ? "" : last(sitekeys),
                    portable=Dagger._autotune_digest(port), content, nfiles=length(files),
                    paths=sort!(collect(keys(files))), port, t_keys, miss))
end

function forced_procgrid(dims::Dims{N}, bs::Dims{N}, accel) where N
    a = FORCED[]
    a === :arbitrary && return Dagger._build_procgrid(:arbitrary, dims, bs, accel)
    ps = sort!(collect(Dagger.Processor, Dagger.compatible_processors(accel)); by=string)
    np = length(ps)
    axis = a in (:cyclicrow, :blockrow) ? 1 : N
    if a in (:cyclicrow, :cycliccol)
        return Dagger.CyclicProcGrid(ps, ntuple(i -> i == axis ? np : 1, N))
    end
    shape = ntuple(i -> i == axis ? cld(dims[i], bs[i]) : 1, N)
    count, extra = divrem(shape[axis], np)
    return Dagger.BlockedProcGrid(ps, [count + (i <= extra) for i in 1:np], shape, axis)
end

@eval Dagger function autotune_blocks(dims::Dims{N}) where N
    Main.SESSION[] === nothing || Main.record!(:blocks, dims)
    return default_auto_blocks(dims)
end
@eval Dagger function autotune_procgrid(dims::Dims{N}, bs::Dims{N}, accel) where N
    Main.SESSION[] === nothing || Main.record!(:assignment, dims)
    return Main.forced_procgrid(dims, bs, accel)
end

function fake_session(root::Method)
    return Dagger.AutotuneSession(root, abspath(String(root.file)), Dagger.AUTOTUNE_CONFIG[],
        Random.Xoshiro(1), false, String[], Dict{String,Int}(), Dict{String,Int}(),
        Dict{String,Int}(), Dict{String,Union{Nothing,Symbol,Tuple{Vararg{Int}}}}(),
        Dict{String,String}(), ReentrantLock())
end

# A typical SPMD application: explicit and implicit AutoBlocks, an operation
# whose output is allocated by `similar`, a loop revisiting one site.
function app(n)
    A = rand(AutoBlocks(), Float64, (n, n))
    B = A * A
    C = zeros(AutoBlocks(), Float64, (n, n))
    for _ in 1:3
        D = ones(AutoBlocks(), Float64, (n,))
    end
    E = distribute(ones(n, n))
    return sum(collect(B))
end

inc!(X) = (X .+= 1; nothing)
addto!(X, Y) = (X .+= Y; nothing)

# ---------------------------------------------------------------------------

function probe_keys()
    Threads.atomic_add!(Dagger.AUTOTUNE_SESSIONS, 1)
    SESSION[] = fake_session(which(app, Tuple{Int}))
    for _ in 1:3                   # compile, then steady state (same call site)
        empty!(RECORDS)
        app(256)
    end
    SESSION[] = nothing
    entry = Dagger.Sch.compat_entry(accel, Dagger.get_compute_scope(),
                                    Dagger.procs(Dagger.Sch.eager_context()))
    env = Dagger._autotune_environment(accel, entry)
    ps = sort!([string(p) for p in Dagger.compatible_processors(accel)])
    info = (; records=RECORDS, env, cpu=Sys.CPU_NAME, nproc=Dagger.num_processors(),
            ps_digest=Dagger._autotune_digest(join(ps, ',')), nps=length(ps),
            script=abspath(PROGRAM_FILE))
    infos = gather0(info)
    rank == 0 || return
    r0 = infos[1]
    println("decisions per rank: ", [length(i.records) for i in infos])
    println("unique raw sites on rank 0: ", length(unique(r.raw for r in r0.records)),
            "  unique portable sites: ", length(unique(r.portable for r in r0.records)))
    println("found_root on all decisions: ", all(r -> r.found_root, r0.records))
    for (i, inf) in enumerate(infos)
        n = min(length(inf.records), length(r0.records))
        raw = count(j -> inf.records[j].raw == r0.records[j].raw, 1:n)
        port = count(j -> inf.records[j].portable == r0.records[j].portable, 1:n)
        content = count(j -> inf.records[j].content == r0.records[j].content, 1:n)
        println("rank $(i-1): script=$(inf.script) raw-key match $raw/$n, portable match $port/$n, ",
                "file-content match $content/$n, env==r0: $(inf.env == r0.env), ",
                "procs digest==r0: $(inf.ps_digest == r0.ps_digest) (n=$(inf.nps)), ",
                "num_processors()=$(inf.nproc), cpu=$(inf.cpu)")
    end
    println("per-decision key cost on rank 0 (µs, first call includes trace resolution): ",
            [round(r.t_keys; digits=1) for r in r0.records])
    println("trace-cache misses in that run: ", count(r -> r.miss, r0.records), "/", length(r0.records))
    println("decision sites (kind, dims, #files): ",
            [(r.kind, r.dims, r.nfiles) for r in r0.records])
    println("example portable trace: ", r0.records[1].port)
    println("example traced files: ", r0.records[1].paths)
    if length(infos) > 1 && infos[2].records[1].raw != r0.records[1].raw
        println("rank 1 traced files: ", infos[2].records[1].paths)
    end
end

# Steady-state cost of computing a decision's keys from one fixed call site.
function keycost(N)
    session = fake_session(which(keycost, Tuple{Int}))
    ts = Float64[]
    for i in 1:N
        t0 = time_ns()
        Dagger._autotune_path_keys(:blocks, (4096, 4096), nothing, session)
        push!(ts, (time_ns() - t0) / 1e3)
    end
    return ts
end

function probe_latency()
    A = rand(Blocks(128, 128), Float64, 512, 512)
    fetch(A * A)
    N = 300
    report("compare_all(UInt64) [check_uniform]", timeit(i -> agree(UInt64(i)), N))
    report("tree bcast_yield from rank 0", timeit(i -> decide_tree(i, 1), N))
    report("relay bcast_meta_yield, back-to-back", timeit(i -> decide_relay(i, 1), N))
    # One-way latency after a synchronizing compare_all (relay may be idle).
    ts = Float64[]
    for i in 1:100
        agree(UInt64(i))
        i % 2 == 0 && sleep(0.02)   # let the relay back off to its idle sleep
        t0 = time_ns(); decide_relay(i, 1); push!(ts, (time_ns() - t0) / 1e3)
    end
    report("relay bcast after sync (half idle 20ms)", ts)
    ts = Float64[]
    for i in 1:100
        agree(UInt64(i))
        t0 = time_ns(); decide_tree(i, 1); push!(ts, (time_ns() - t0) / 1e3)
    end
    report("tree bcast after sync", ts)
    report("trial-cost max (gather + tree bcast)", timeit(i -> allmax(rand()), N))
    report("backtrace() alone", timeit(i -> backtrace(), N))
    report("_autotune_path_keys, same site (steady)", keycost(N))
    entry_scope = Dagger.get_compute_scope()
    report("Sch.compat_entry lookup", timeit(N) do i
        Dagger.Sch.compat_entry(accel, Dagger.get_compute_scope(), Dagger.procs(Dagger.Sch.eager_context()))
    end)
    report("default_auto_blocks((4096,4096))", timeit(i -> Dagger.default_auto_blocks((4096, 4096)), N))
    report("rand(Blocks(128,128),256x256) + wait", timeit(10) do i
        X = rand(Blocks(128, 128), Float64, 256, 256); foreach(wait, X.chunks)
    end)
    report("rand(Blocks(128,128),256x256) + wait", timeit(50) do i
        X = rand(Blocks(128, 128), Float64, 256, 256); foreach(wait, X.chunks)
    end)
    report("rand(Blocks(64,64),1024x1024) + wait", timeit(20) do i
        X = rand(Blocks(64, 64), Float64, 1024, 1024); foreach(wait, X.chunks)
    end)
    report("A*A 512x512 Blocks(128) + wait", timeit(20) do i
        C = A * A; foreach(wait, C.chunks)
    end)
    # Decisions inside a Datadeps region, with planned tasks possibly in flight.
    ts = Float64[]
    for it in 1:20
        Dagger.spawn_datadeps() do
            for c in A.chunks
                Dagger.@spawn inc!(InOut(c))
            end
            for j in 1:5
                t0 = time_ns(); decide_tree(j, 1); push!(ts, (time_ns() - t0) / 1e3)
            end
        end
    end
    report("tree bcast inside a Datadeps region", ts)
end

function interleave(iters, decide, label)
    seq = 0
    n = 256
    sums = Float64[]
    t0 = time_ns()
    for it in 1:iters
        seq += 1; d = decide(seq, 1 + it % 2)
        @assert d == (seq, 1 + it % 2) "rank $rank got $d at $seq"
        bs = (64 * d[2], 64 * d[2])   # 64 or 128: at least 4 equal tiles
        A = rand(Blocks(bs...), Float64, n, n)
        seq += 1; @assert decide(seq, 1) == (seq, 1)
        B = A * A
        s = Ref(seq)
        Dagger.spawn_datadeps() do
            for c in A.chunks
                Dagger.@spawn inc!(InOut(c))
            end
            s[] += 1; @assert decide(s[], 2) == (s[], 2)
            nc = length(A.chunks)
            # Cross-rank movement: each tile reads its neighbour (other owner).
            for (i, c) in enumerate(A.chunks)
                Dagger.@spawn addto!(InOut(c), In(A.chunks[mod1(i + 1, nc)]))
            end
        end
        seq = s[] + 1; @assert decide(seq, 3) == (seq, 3)
        push!(sums, sum(collect(B)) + sum(collect(A)))
    end
    ok = agree(hash(sums))
    say(rpad(label, 34), " iters=$iters ok(sums uniform)=$ok  ",
        round((time_ns() - t0) / 1e9; digits=1), " s")
end

function probe_interleave()
    iters = parse(Int, get(ENV, "PROBE_ITERS", "20"))
    interleave(2, decide_tree, "warmup")
    interleave(iters, decide_tree, "tree bcast, checks=$CHECKS")
    interleave(iters, decide_relay, "relay bcast, checks=$CHECKS")
end

function probe_counterexample()
    # (a) A decision reached on rank 0 only (rank-conditional code). Eager
    # sends complete without a receiver, so nothing hangs: the next common
    # decision silently receives the stale payload.
    rank == 0 && decide_tree(100, 7)
    d = decide_tree(101, 3)
    got = gather0(d)
    say("(a) rank-conditional extra decision on rank 0, then common decision (101, 3): ",
        "received per rank = ", got)
    rank == 0 || decide_tree(0, 0)  # drain the stale (101, 3)
    agree(UInt64(1))
    # (b) A decision inside a Dagger task body: the body runs only on its
    # owner, so a non-root owner waits for a broadcast nobody sends.
    t0 = time_ns()
    t = Dagger.@spawn scope=Dagger.scope(mpi_rank=nranks - 1) decide_tree(200, 1)
    res = try
        fetch(t)
    catch err
        sprint(showerror, err; context=:limit => true)[1:min(end, 160)]
    end
    say("(b) decision inside a task on rank $(nranks-1): after ",
        round((time_ns() - t0) / 1e9; digits=1), " s -> ", res)
end

throw_failure() = throw(Dagger.AutotuneFailure())
throw_error() = error("boom")
function probe_failure()
    target = nranks - 1
    for (label, f) in (("AutotuneFailure", throw_failure), ("error", throw_error))
        t = Dagger.@spawn scope=Dagger.scope(mpi_rank=target) f()
        r = try
            fetch(t); (:returned, false)
        catch err
            (nameof(typeof(err)), Dagger._autotune_is_failure(err))
        end
        say("$label thrown in a task on rank $target, fetched on every rank: ", gather0(r))
    end
    # Inside a Datadeps region (the usual SPMD shape).
    r = try
        Dagger.spawn_datadeps() do
            Dagger.@spawn scope=Dagger.scope(mpi_rank=target) throw_failure()
        end
        (:returned, false)
    catch err
        (nameof(typeof(err)), Dagger._autotune_is_failure(err))
    end
    say("AutotuneFailure in a Datadeps region task: ", gather0(r))
end

function probe_layouts()
    Threads.atomic_add!(Dagger.AUTOTUNE_SESSIONS, 1)
    n, b = 512, 128
    for a in (:arbitrary, :cyclicrow, :cycliccol, :blockrow, :blockcol)
        FORCED[] = a
        A = rand(Blocks(b, b), Float64, n, n)
        B = A * A
        owners = [fetch(c; raw=true).processor for c in A.chunks]
        bowners = [fetch(c; raw=true).processor for c in B.chunks]
        Ac, Bc = collect(A), collect(B)
        ok = agree(hash(Bc)) && Bc ≈ Ac * Ac
        grid = forced_procgrid((n, n), (b, b), accel)
        expected = grid === nothing ? nothing :
            [Dagger.procgrid_processor(grid, I) for I in CartesianIndices(size(A.chunks))]
        layout_ok = expected === nothing || owners == expected
        say(rpad(string(a), 10), " A owner ranks: ", [p.rank for p in owners],
            "\n           A owner tids:  ", [p.innerProc.tid for p in owners],
            "\n           B owner ranks: ", [p.rank for p in bowners],
            "\n           layout as built: $layout_ok, A*A correct and uniform: $ok")
    end
    ps = sort!(collect(Dagger.Processor, Dagger.compatible_processors(accel)); by=string)
    say("tuner processor list (string order): ", [(p.rank, p.innerProc.tid) for p in ps],
        " uniform: ", agree(hash(string.(ps))))
    say("uniform_mpi_processors order:       ",
        [(p.rank, p.innerProc.tid) for p in MPIExt.uniform_mpi_processors(accel)])
end

say("mode=$MODE ranks=$nranks threads=$(Threads.nthreads()) checks=$CHECKS julia=$VERSION tag_ub=$(MPI.tag_ub())")
if MODE == "keys"
    probe_keys()
elseif MODE == "latency"
    probe_latency()
elseif MODE == "interleave"
    probe_interleave()
elseif MODE == "counterexample"
    probe_counterexample()
elseif MODE == "failure"
    probe_failure()
elseif MODE == "layouts"
    probe_layouts()
else
    error("unknown mode $MODE")
end
agree(UInt64(0))
say("done")
