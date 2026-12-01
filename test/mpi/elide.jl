# Owner elision (`Dagger.elide_foreign_tasks!`): a rank that neither runs a task nor
# owns its data builds no thunk for it. The program must still be indistinguishable:
# same task ids on every rank, same results, same behaviour of later SPMD work.
elide_inc(x::Int) = x + 1                 # concrete, cannot throw: elidable
elide_add(a::Int, b::Int) = a + b
elide_throws(x::Int) = x > 0 ? error("elide_throws") : x   # may throw, concrete Int
elide_len(x::Vector{Int}) = length(x)    # concrete, cannot throw
elide_untyped(x::Int) = x > 0 ? 1 : "a"   # the return type is not concrete
elide_blocksum(x::Matrix{Float64}) = sum(x)
elide_slow_throws(x::Int) = (sleep(0.5); x > 0 ? error("elide_slow_throws") : x)
elide_rank() = MPI.Comm_rank(MPI.COMM_WORLD)
const ELIDE_CHECKPOINT_HITS = Threads.Atomic{Int}(0)
elide_checkpoint_hit(node, result) = (Threads.atomic_add!(ELIDE_CHECKPOINT_HITS, 1); nothing)
elide_where() = (MPI.Comm_rank(MPI.COMM_WORLD), Threads.threadid())   # concrete, cannot be proven not to throw
elide_filtered_where() = (MPI.Comm_rank(MPI.COMM_WORLD), Threads.threadid())
Dagger.iscompatible_func(p::MPIExt.MPIProcessor{Dagger.ThreadProc}, ::Dagger.Options, ::Type{typeof(elide_filtered_where)}) =
    p.innerProc.tid == last(Dagger.default_pool_tids())
elide_default_target() = 42
elide_option_scope_where() = (MPI.Comm_rank(MPI.COMM_WORLD), Threads.threadid())
Dagger.iscompatible_func(p::MPIExt.MPIProcessor{Dagger.ThreadProc}, opts::Dagger.Options,
                         ::Type{typeof(elide_option_scope_where)}) =
    opts.compute_scope isa Dagger.UnionScope && p.innerProc.tid == last(Dagger.default_pool_tids())
elide_allow_last(p) = p.innerProc isa Dagger.ThreadProc && p.innerProc.tid == last(Dagger.default_pool_tids())
Dagger.default_option(::Val{:proclist}, ::Type{typeof(elide_default_target)}) = elide_allow_last

function elide_orphan_state()
    state = MPIExt.OwnerElisionState(UInt32(0), 0, nothing)
    @lock MPIExt.OWNER_ELISION_LOCK MPIExt.owner_elision_register!(state)
    MPIExt.owner_elision_deliver!(0, UInt32(0), ErrorException("orphan elision failure"))
    return WeakRef(state)
end
struct ElideMoveFailure end
Dagger.move(::MPIExt.MPIProcessor, ::MPIExt.MPIProcessor, ::ElideMoveFailure) =
    (sleep(0.1); error("expected owner-elision source transfer failure"))
elide_consume(::ElideMoveFailure) = 1
elide_consume(::ElideMoveFailure, b::Vector{UInt8}) = length(b)
elide_sum_bytes(a::Vector{UInt8}, b::Vector{UInt8}, c::Vector{UInt8}) = Int(sum(a) + sum(b) + sum(c))

# Notify the real MPI peer at cancellation, without timing/JIT assumptions.
# Completion and buffer ownership are still those of an actual rendezvous send.
mutable struct ElideCleanupRequest <: MPI.AbstractRequest
    request::MPI.Request
    comm::MPI.Comm
    signal_tag::UInt32
    signalled::Bool
end
MPI.isnull(req::ElideCleanupRequest) = MPI.isnull(req.request)
MPI.Test(req::ElideCleanupRequest) = MPI.Test(req.request)
MPI.Test(req::ElideCleanupRequest, ::Type{MPI.Status}) = MPI.Test(req.request, MPI.Status)
function MPI.Cancel!(req::ElideCleanupRequest)
    req.signalled = true
    MPI.send(true, req.comm; dest=1, tag=req.signal_tag)
    MPI.Cancel!(req.request)
end

@testset "Owner elision" begin
    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    pinned(r) = Dagger.ExactScope(last(filter(p -> p.rank == r, cpus)))
    # Uniformity checks are collective over all ranks and so disable elision
    Dagger.check_uniformity!(false)
    # The switch is off by default and read at run time: with it off nothing is elided
    @testset "switch off: nothing is elided" begin
        @test !Dagger.ELIDE_FOREIGN_TASKS[]
        for target in 0:nranks-1
            t = Dagger.@spawn scope=pinned(target) elide_inc(41)
            @test fetch(t) == 42
            @test t.stub === nothing
            @test t.owner < 0
        end
    end
    Dagger.elide_foreign_tasks!(true)
    try
        @testset "pinned tasks: results, stubs, uniform ids" begin
            for target in 0:nranks-1
                t = Dagger.@spawn scope=pinned(target) elide_inc(41)
                wait(t)
                @test (t.stub !== nothing) == (rank != target)
                @test t.owner == target
                @test fetch(t) == 42
                @test allequal(MPI.Allgather(Int(t.uid), comm))
                # the placeholder and the real chunk agree on type and space
                chunk = fetch(t; raw=true)
                @test chunk.chunktype === Int
                @test allequal(MPI.Allgather(hash((chunk.handle.rank, chunk.handle.id, chunk.chunktype)), comm))
            end
        end

        @testset "rank-level scope: the scheduler picks the thread" begin
            # `scope(mpi_rank=r)` names a rank, not a thread; the rank is all a spectator needs
            for target in 0:nranks-1
                t = Dagger.@spawn scope=Dagger.scope(mpi_rank=target) elide_inc(1)
                wait(t)
                @test (t.stub !== nothing) == (rank != target)
                @test t.owner == target
                @test fetch(t) == 2
                @test allequal(MPI.Allgather(Int(t.uid), comm))
                chunk = fetch(t; raw=true)
                @test chunk.handle.rank == target
                @test allequal(MPI.Allgather(hash((chunk.handle.rank, chunk.handle.id, chunk.chunktype)), comm))
            end
            # one scope object shared by many tasks (a `with_options` block): the owner spreads them over its threads
            target = nranks - 1
            tasks = Dagger.with_options(; scope=Dagger.scope(mpi_rank=target)) do
                [Dagger.@spawn(elide_where()) for _ in 1:16]
            end
            where = fetch.(tasks)
            @test all(w -> w[1] == target, where)
            @test length(unique(last.(where))) >= min(2, Threads.nthreads())
            @test count(t -> t.stub !== nothing, tasks) == (rank == target ? 0 : 16)
            # A spectator's placeholder names the processor the owner ran the task on (it used to name a fixed
            # member of the scope, so the ranks disagreed on `chunk.processor`)
            stamped = [(p.rank, p.innerProc.tid) for p in (fetch(t; raw=true).processor for t in tasks)]
            @test allequal(MPI.Allgather(hash(stamped), comm))
            # Predicates may inspect user options. Proven logical placement
            # must not rewrite those options before the scheduler checks them.
            option_tasks = [Dagger.@spawn(scope=Dagger.scope(mpi_rank=target), elide_option_scope_where()) for _ in 1:8]
            @test all(w -> first(w) == target, fetch.(option_tasks))
            @test all(t -> fetch(t; raw=true).processor.innerProc.tid == last(Dagger.default_pool_tids()), option_tasks)
            # a chain across two rank-level scopes, and a failure
            a = Dagger.@spawn scope=Dagger.scope(mpi_rank=0) elide_inc(1)
            b = Dagger.@spawn scope=Dagger.scope(mpi_rank=nranks-1) elide_add(a, 10)
            @test fetch(b) == 12
            bad = Dagger.@spawn scope=Dagger.scope(mpi_rank=0) elide_throws(1)
            @test (bad.stub !== nothing) == (rank != 0)
            @test_throws Exception fetch(bad)
            dep = Dagger.@spawn scope=Dagger.scope(mpi_rank=nranks-1) elide_inc(bad)
            @test_throws Exception fetch(dep)
            # What a rank scope names is cached under a key made from its contents and confirmed with `===`: two equal scopes
            # built separately resolve to the same rank and share one entry, scopes of different ranks never share an
            # answer, and a scope that is dropped and replaced by another one cannot return the old answer.
            for target in 0:nranks-1
                s1 = Dagger.scope(mpi_rank=target); s2 = Dagger.scope(mpi_rank=target)
                @test s1 == s2
                for s in (s1, s2, s1, s2)
                    o = Dagger.Options(; scope=s)
                    p = MPIExt.mpi_scope_processor(o)
                    @test p isa MPIExt.MPIProcessor && p.rank == target
                end
            end
            for round in 1:20, target in 0:nranks-1
                o = Dagger.Options(; scope=Dagger.scope(mpi_rank=target))     # a new scope object every time
                @test MPIExt.mpi_scope_processor(o).rank == target
                GC.gc(false)
            end
            # equal scope objects rebuilt on the way to the planner must not each get a cache entry
            MPIExt.mpi_union_scope_processor(Dagger.scope(mpi_rank=rank))
            n1 = length(MPIExt.MPI_UNION_SCOPE_CACHE.table)
            for _ in 1:20
                MPIExt.mpi_union_scope_processor(Dagger.scope(mpi_rank=rank))
            end
            @test length(MPIExt.MPI_UNION_SCOPE_CACHE.table) == n1
            # several ranks allowed: the rank is the scheduler's choice, nothing is elided
            multi = Dagger.@spawn scope=Dagger.scope(mpi_ranks=:) elide_inc(1)
            @test multi.stub === nothing
            @test fetch(multi) == 2
        end

        @testset "tasks without a scope: placed at spawn" begin
            # The owner follows the deterministic placement rule and is decided when the
            # task is created, so every other rank can elide it. The scheduler must
            # then run it exactly where the rule said.
            n = nranks * Threads.nthreads()
            tasks = [Dagger.@spawn(elide_inc(i)) for i in 1:2n]
            @test fetch.(tasks) == [i + 1 for i in 1:2n]
            @test all(t -> t.owner >= 0, tasks)
            @test all(t -> fetch(t; raw=true).handle.rank == t.owner, tasks)
            @test all(t -> allequal(MPI.Allgather(Int(t.uid), comm)), tasks[1:4])
            @test count(t -> t.stub !== nothing, tasks) == count(t -> t.owner != rank, tasks)
            @test all(r -> any(t -> t.owner == r, tasks), 0:nranks-1)   # round robin reaches every rank
            # data affinity: a task that reads an MPI chunk runs on the chunk's rank
            x = Dagger.tochunk(10, proc_for_rank(0), space_for_rank(0))
            y = Dagger.@spawn elide_inc(x)
            @test y.owner == 0
            @test fetch(y) == 11
            @test (y.stub !== nothing) == (rank != 0)
            # a chain without scopes stays on one rank, and a scoped producer is followed
            u1 = Dagger.@spawn scope=pinned(nranks-1) elide_inc(1)
            u2 = Dagger.@spawn elide_inc(u1)
            u3 = Dagger.@spawn elide_add(u2, u1)
            @test u2.owner == nranks - 1 && u3.owner == nranks - 1
            @test fetch(u3) == 3 + 2
            # an argument whose owner is unknown at spawn time: left to the scheduler
            lazy = Dagger.@spawn scope=Dagger.scope(mpi_ranks=:) elide_inc(1)
            z = Dagger.@spawn elide_inc(lazy)
            @test lazy.stub === nothing && z.stub === nothing
            @test fetch(z) == 3
            # a failing task without a scope: every rank sees an error and none hangs
            bad = Dagger.@spawn elide_throws(1)
            @test_throws Exception fetch(bad)
            dep = Dagger.@spawn elide_inc(bad)
            @test_throws Exception fetch(dep)
        end

        @testset "chunk arguments with a scope restriction (as a DArray block has)" begin
            # A chunk owned by `target` whose scope names that rank: a rank that neither runs the task nor
            # owns the chunk elides the task. The restriction only matters if it contradicts the task's scope.
            # N.B. `tochunk(x, proc, scope)` would place the chunk on rank 0 (the owner of plain values), so the memory
            # space is given as well.
            target = nranks - 1
            data = fill(5, 4)
            restricted = Dagger.tochunk(data, proc_for_rank(target), space_for_rank(target), Dagger.scope(mpi_rank=target))
            t = Dagger.@spawn scope=Dagger.scope(mpi_rank=target) elide_len(restricted)
            wait(t)
            @test (t.stub !== nothing) == (rank != target)
            @test fetch(t) == 4
            @test allequal(MPI.Allgather(Int(t.uid), comm))
            # ... and when the chunk is also an argument of a task pinned to one processor of that rank
            t2 = Dagger.@spawn scope=pinned(target) elide_len(restricted)
            wait(t2)
            @test (t2.stub !== nothing) == (rank != target)
            @test fetch(t2) == 4
            if nranks > 1
                # A scope that contradicts the task's is not elided: the scheduler of the owner fails the task
                other = (target + 1) % nranks
                clash = Dagger.tochunk(data, proc_for_rank(other), space_for_rank(other), Dagger.scope(mpi_rank=other))
                t3 = Dagger.@spawn scope=Dagger.scope(mpi_rank=target) elide_len(clash)
                @test t3.stub === nothing
                @test_throws Exception fetch(t3)
                @test allequal(MPI.Allgather(Int(t3.uid), comm))
            end
        end

        @testset "DArray blocks: where they live is known when the task that reads one is spawned" begin
            # The blocks of an array are tasks of a Datadeps region (not elidable themselves), but their placement is
            # the same grid on every rank: the consumers of a block are planned in full only by ranks that take part
            A = zeros(Blocks(2, 2), Float64, 2 * nranks, 2)
            blocks = vec(A.chunks)
            placed = [b.placed for b in blocks]
            @test all(>=(0), placed)
            held = [fetch(b; raw=true).handle.rank for b in blocks]
            @test placed == held                              # what was recorded is where the block is
            @test allequal(MPI.Allgather(hash(placed), comm))
            for (i, b) in enumerate(blocks)
                o = placed[i]
                t = Dagger.@spawn scope=Dagger.scope(mpi_rank=o) elide_blocksum(b)
                wait(t)
                @test (t.stub !== nothing) == (rank != o)     # every other rank elides it
                @test fetch(t) == 0.0
                @test allequal(MPI.Allgather(Int(t.uid), comm))
            end
            if nranks >= 3
                # on another rank than the block's: the block's rank sends the data (takes part), a third rank elides
                o = placed[1]
                other = (o + 1) % nranks
                t = Dagger.@spawn scope=Dagger.scope(mpi_rank=other) elide_blocksum(blocks[1])
                wait(t)
                @test (t.stub !== nothing) == (rank != o && rank != other)   # every rank outside the transfer elides
                @test fetch(t) == 0.0
                @test allequal(MPI.Allgather(Int(t.uid), comm))
            end
        end

        @testset "elision statistics say why a task was or was not elided" begin
            target = nranks - 1
            Dagger.reset_elision_stats!()
            @test all(==(0), values(Dagger.elision_stats()))
            wait(Dagger.@spawn scope=pinned(target) elide_inc(1))                 # elidable
            st = Dagger.elision_stats()
            @test (rank == target ? st.own_task : st.elided) == 1
            wait(Dagger.@spawn scope=pinned(target) elide_untyped(1))             # result type is not concrete
            st = Dagger.elision_stats()
            rank != target && @test st.return_type_not_concrete == 1
            rank == target && @test st.own_task == 2
            ntasks = 2
            if nranks >= 2
                # a task that reads a chunk this rank owns, run on another rank: rank 0 has to take part
                ch = Dagger.tochunk(fill(1, 4), proc_for_rank(0), space_for_rank(0))
                wait(Dagger.@spawn scope=pinned(target) elide_len(ch))
                st = Dagger.elision_stats()
                rank == 0 && target != 0 && @test st.argument_participates == 1
                ntasks += 1
            end
            @test sum(values(Dagger.elision_stats())) == ntasks                   # every task counted exactly once
            Dagger.reset_elision_stats!()
            @test sum(values(Dagger.elision_stats())) == 0
        end

        @testset "dependent chains" begin
            # a chain on one rank, then a consumer on another
            a = Dagger.@spawn scope=pinned(0) elide_inc(1)
            b = Dagger.@spawn scope=pinned(0) elide_inc(a)
            c = Dagger.@spawn scope=pinned(nranks-1) elide_add(b, a)
            @test fetch(c) == 3 + 2
            @test (a.stub !== nothing) == (rank != 0)
            @test (c.stub !== nothing) == (rank != nranks - 1 && rank != 0)  # rank 0 owns a and b: it sends them
            # many tasks across all ranks
            tasks = [Dagger.@spawn(scope=pinned(i % nranks), elide_inc(i)) for i in 1:4nranks]
            @test fetch.(tasks) == [i + 1 for i in 1:4nranks]
            @test count(t -> t.stub !== nothing, tasks) == 4nranks - 4
        end

        @testset "tasks that must not be elided" begin
            # a rank that owns an argument takes part
            x = Dagger.tochunk(10, proc_for_rank(0), space_for_rank(0))
            t = Dagger.@spawn scope=pinned(nranks-1) elide_inc(x)
            @test (t.stub !== nothing) == (rank != 0 && rank != nranks - 1)
            @test fetch(t) == 11
            # a tagged task keeps the status broadcast
            v = Dagger.@spawn scope=pinned(0) tag=UInt32(12345) elide_inc(1)
            @test v.stub === nothing
            @test fetch(v) == 2
        end

        @testset "traffic statistics count the broadcast messages of a fetch" begin
            MPI.Barrier(comm)
            Dagger.reset_traffic_stats!()
            MPI.Barrier(comm)
            @test fetch(Dagger.@spawn scope=pinned(0) elide_inc(1)) == 2     # the owner broadcasts the value to every rank
            MPI.Barrier(comm)
            st = Dagger.traffic_stats()
            @test keys(st) == (:rx_msgs, :rx_bytes, :tx_msgs, :tx_bytes)
            # every rank but the owner received the value; summed over the ranks at least one message per receiver
            totals = MPI.Allgather([st.rx_msgs + st.tx_msgs, st.rx_bytes + st.tx_bytes], comm)
            @test sum(totals[1:2:end]) >= nranks - 1
            @test nranks == 1 ? sum(totals[2:2:end]) == 0 : sum(totals[2:2:end]) > 0
            rank != 0 && @test st.rx_msgs >= 1
            Dagger.reset_traffic_stats!()
        end

        @testset "checkpoint callbacks still run on every rank" begin
            for enabled in (false, true)
                Dagger.elide_foreign_tasks!(enabled)
                before = ELIDE_CHECKPOINT_HITS[]
                t = Dagger.@spawn scope=pinned(nranks-1) checkpoint=elide_checkpoint_hit elide_inc(1)
                @test fetch(t) == 2
                @test t.stub === nothing
                @test t.owner < 0
                hits = ELIDE_CHECKPOINT_HITS[] - before
                @test hits == 1
                @test all(==(1), MPI.Allgather(hits, comm))
            end
        end

        @testset "tasks that may throw" begin
            # success: elided like any other, nobody waits for a status
            ok = Dagger.@spawn scope=pinned(0) elide_throws(0)
            @test (ok.stub !== nothing) == (rank != 0)
            @test fetch(ok) == 0
            # failure: every rank sees an error, none hangs
            bad = Dagger.@spawn scope=pinned(0) elide_throws(1)
            @test (bad.stub !== nothing) == (rank != 0)
            @test_throws Exception fetch(bad)
            # ... and so does a task that consumes the failed task's result, wherever it runs
            for target in 0:nranks-1
                dep = Dagger.@spawn scope=pinned(target) elide_inc(bad)
                @test_throws Exception fetch(dep)
            end
            # a failure far from the data: the consumer's own rank learns of it on the move
            far = Dagger.@spawn scope=pinned(nranks-1) elide_add(bad, 1)
            @test_throws Exception fetch(far)
        end

        @testset "changing the switch waits for the tasks in flight" begin
            # Whether a task reports only failures is decided when it runs: a task submitted with the
            # switch on must not run with it off (the ranks that elided it would wait for a status).
            bad = Dagger.@spawn scope=pinned(0) elide_slow_throws(1)
            Dagger.elide_foreign_tasks!(false)
            @test isready(bad)                  # the owner's task was waited for
            @test_throws Exception fetch(bad)   # old handles work while the switch stays off
            @test_throws Exception fetch(bad)   # failure is retained for repeated fetches
            Dagger.check_uniformity!(true)
            @test fetch(Dagger.@spawn scope=pinned(0) elide_inc(1)) == 2
            Dagger.check_uniformity!(false)
            Dagger.elide_foreign_tasks!(true)
            @test_throws Exception fetch(Dagger.@spawn scope=pinned(0) Dagger.elide_foreign_tasks!(false))
        end

        @testset "bulk submission keeps owner elision" begin
            target = nranks - 1
            tasks = Dagger.spawn_bulk() do
                a = Dagger.@spawn scope=pinned(target) elide_inc(1)
                b = Dagger.@spawn scope=pinned(target) elide_inc(a)
                (a, b)
            end
            @test fetch.(tasks) == (2, 3)
            @test all(t -> (t.stub !== nothing) == (rank != target), tasks)
            @test all(t -> t.owner == target, tasks)
        end

        @testset "source argument failure reaches the owner" begin
            if nranks > 1
                x = Dagger.tochunk(ElideMoveFailure(), proc_for_rank(0), space_for_rank(0))
                bad = Dagger.@spawn scope=pinned(nranks-1) elide_consume(x)
                @test_throws Exception fetch(bad)
                @test_throws Exception fetch(bad)
                Dagger.check_uniformity!(true)
                @test fetch(Dagger.@spawn scope=pinned(nranks-1) elide_inc(8)) == 9
                Dagger.check_uniformity!(false)
            end
            if nranks >= 3
                # Rank 2 can reach the second argument while the owner still
                # waits for the failing first one. Wait for receiver readiness
                # before posting this rendezvous payload, so rank 2 can abort.
                x = Dagger.tochunk(ElideMoveFailure(), proc_for_rank(0), space_for_rank(0))
                big = Dagger.tochunk(zeros(UInt8, 8*1024*1024), proc_for_rank(2), space_for_rank(2))
                bad = Dagger.@spawn scope=pinned(1) elide_consume(x, big)
                @test_throws Exception fetch(bad)
                @test_throws Exception fetch(bad)
                # Repeated arguments from one source receive distinct permits.
                a = Dagger.tochunk(ones(UInt8, 1024*1024), proc_for_rank(0), space_for_rank(0))
                b = Dagger.tochunk(ones(UInt8, 1024*1024), proc_for_rank(2), space_for_rank(2))
                @test fetch(Dagger.@spawn scope=pinned(1) elide_sum_bytes(a, b, b)) == 3*1024*1024
                Dagger.check_uniformity!(true)
                @test fetch(Dagger.@spawn scope=pinned(1) elide_inc(8)) == 9
                Dagger.check_uniformity!(false)
            end
        end

        @testset "active request retains its buffer through failure" begin
            if nranks > 1
                tag = UInt32(MPI.tag_ub() - 2048)
                if rank == 0
                    request = MPI.Isend(zeros(UInt8, 8*1024*1024), comm; dest=1, tag)
                    req = ElideCleanupRequest(request, comm, tag + UInt32(1), false)
                    @test !MPI.Test(request)
                    poison = MPIExt.OwnerElisionState(tag, 0, ErrorException("expected active-request poison"))
                    try
                        @test_throws ErrorException MPIExt.with(MPIExt.POISON_TASK => poison) do
                            MPIExt.__wait_for_request(req, comm, 0, 1, tag, "cleanup test", "send")
                        end
                        @test MPI.isnull(request)
                        @test request.buffer === nothing
                    finally
                        # The pre-fix control also drains its native request,
                        # after recording the failed lifetime assertions.
                        if !req.signalled
                            MPI.send(true, comm; dest=1, tag=tag+UInt32(1))
                        end
                        while !MPI.Test(request)
                            sleep(0.001)
                        end
                        MPI.send(true, comm; dest=1, tag=tag+UInt32(2))
                    end
                elseif rank == 1
                    MPI.recv(comm; source=0, tag=tag+UInt32(1))
                    while true
                        if MPI.Iprobe(comm; source=0, tag)
                            MPI.Recv!(zeros(UInt8, 8*1024*1024), comm; source=0, tag)
                        elseif MPI.Iprobe(comm; source=0, tag=tag+UInt32(2))
                            MPI.recv(comm; source=0, tag=tag+UInt32(2))
                            break
                        else
                            sleep(0.001)
                        end
                    end
                end
                barrier = MPI.Ibarrier(comm)
                while !MPI.Test(barrier)
                    sleep(0.001)
                end
            end
        end

        @testset "scoped placement respects processor eligibility" begin
            target = nranks - 1
            tasks = [Dagger.@spawn(scope=Dagger.scope(mpi_rank=target), elide_filtered_where()) for _ in 1:8]
            @test all(w -> first(w) == target, fetch.(tasks))
            stamped = [(p.rank, p.innerProc.tid) for p in (fetch(t; raw=true).processor for t in tasks)]
            @test all(==((target, last(Dagger.default_pool_tids()))), stamped)
            @test allequal(MPI.Allgather(hash(stamped), comm))
            # A default proclist is applied by the scheduler even when the
            # caller did not supply it explicitly. Such tasks use full planning.
            t = Dagger.@spawn scope=Dagger.scope(mpi_rank=target) elide_default_target()
            @test t.stub === nothing
            @test t.owner < 0
            @test fetch(t) == 42
        end

        @testset "failure lifetime follows handles" begin
            target = nranks - 1
            # Earlier failures have warmed the error path. Let the owner submit
            # first, so its failure arrives before peers register this task.
            if rank != target
                deadline = time() + 10
                while (@lock MPIExt.OWNER_ELISION_LOCK isempty(MPIExt.OWNER_ELISION_EARLY)) && time() < deadline
                    sleep(0.001)
                end
                @test (@lock MPIExt.OWNER_ELISION_LOCK !isempty(MPIExt.OWNER_ELISION_EARLY))
            end
            bad = Dagger.@spawn scope=pinned(target) elide_throws(1)
            @test_throws Exception fetch(bad)
            @test_throws Exception fetch(bad)
            state = bad.owner_elision
            @test state isa MPIExt.OwnerElisionState
            @test (@atomic state.error) !== nothing
            # Serialization must reconnect a ref to the live local state rather
            # than create a snapshot which misses a later failure notification.
            io = IOBuffer()
            MPIExt.Serialization.serialize(io, state)
            seekstart(io)
            @test MPIExt.Serialization.deserialize(io) === state
            # A raw failed fetch consumes no generic fetch id on either rank.
            raw = try
                fetch(bad; raw=true)
            catch
                nothing
            end
            @test (raw === nothing) == (rank == target)
            bad = nothing
            GC.gc()
            if rank != target
                @test raw.handle.owner_elision === state
                @test_throws Exception MPIExt.mpi_poisonable(raw.handle) do
                    MPIExt.mpi_check_poison()
                end
                @test_throws Exception MPIExt.mpi_poisonable(raw.handle) do
                    MPIExt.mpi_check_poison()
                end
            end
            @test fetch(Dagger.@spawn scope=pinned(target) elide_inc(2)) == 3
            # Typed failures are not retained in the relay's ordinary FIFO.
            relay = MPIExt.bcast_state_for(comm)
            @test (@lock relay.cond !haskey(relay.slots, (target, state.tid)))
            @test (@lock MPIExt.OWNER_ELISION_LOCK isempty(MPIExt.OWNER_ELISION_EARLY))
            orphan = elide_orphan_state()
            for _ in 1:10
                GC.gc()
                orphan.value === nothing && break
                sleep(0.01)
            end
            @test orphan.value === nothing
        end

        @testset "declared return type preserves failure-only protocol" begin
            target = nranks - 1
            # Bottom inference must not switch a captured task back to the
            # ordinary metadata FIFO: spectator tasks no longer consume it.
            bad = Dagger.@spawn scope=pinned(target) return_type=Int error("declared failure")
            @test bad.owner_elision isa MPIExt.OwnerElisionState
            @test_throws Exception fetch(bad)
            @test_throws Exception fetch(bad)
            relay = MPIExt.bcast_state_for(comm)
            @test (@lock relay.cond !haskey(relay.slots, (target, UInt32(bad.uid))))
        end

        @testset "later SPMD work is unaffected" begin
            y = Dagger.@spawn scope=Dagger.scope(mpi_rank=nranks-1) fill(2.0, 8)
            s = Dagger.@spawn scope=Dagger.scope(mpi_rank=0) sum(y)
            @test fetch(s) == 16.0
            @test allequal(MPI.Allgather(Int(s.uid), comm))
        end
    finally
        Dagger.elide_foreign_tasks!(false)
        Dagger.check_uniformity!(true)
    end
    MPI.Barrier(comm)
end
