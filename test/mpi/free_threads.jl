# An MPI task whose thread nobody asked for runs on any free
# thread of its rank instead of waiting behind a busy one.
hog_busy(seconds::Float64) = (t0 = time(); while time() - t0 < seconds; end; 1)   # does not yield
free_quick(x::Int) = x + 1
free_where() = Threads.threadid()
free_reported_where() = (Threads.threadid(), Dagger.task_processor().innerProc.tid)
free_scope_value() = Dagger.UnionScope(Dagger.ProcessorTypeScope(Dagger.ThreadProc))

@testset "MPI CPU processor reports the executing thread" begin
    tasks = [Dagger.@spawn free_reported_where() for _ in 1:32]
    @test all(pair -> first(pair) == last(pair), fetch.(tasks))
end

@testset "Exact-scope union membership metadata" begin
    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    all_threads = Dagger.UnionScope(map(Dagger.ExactScope, cpus))
    members = MPIExt.mpi_exact_scope_members(all_threads)
    @test members isa Dict{Dagger.AbstractScope,Nothing}
    @test length(members) == length(cpus)
    reordered = Dagger.UnionScope(reverse(map(Dagger.ExactScope, cpus)))
    @test all_threads == reordered
    @test hash(all_threads) == hash(reordered)
    @test Dict(all_threads => true)[reordered]
    fresh = Dagger.UnionScope(map(Dagger.ExactScope, cpus))
    @test fresh === all_threads
    @test MPIExt.mpi_exact_scope_members(fresh) === members
    accel = Dagger.current_acceleration()
    procs = unique(Dagger.Processor[Dagger.get_parent(p) for p in cpus])
    a = Dagger.Sch.compatible_processors_cached(accel, all_threads, procs)
    b = Dagger.Sch.compatible_processors_cached(accel, fresh, procs)
    @test a === b
    @test a == Set(cpus)
    for proc in cpus
        @test !MPIExt.mpi_thread_requested(proc, all_threads)
    end
    mixed = Dagger.UnionScope(Dagger.ExactScope(first(cpus)), Dagger.AnyScope())
    @test MPIExt.mpi_exact_scope_members(mixed) === nothing
    @test !MPIExt.mpi_thread_requested(first(cpus), mixed)
    cached = MPIExt.mpi_thread_scopes(first(cpus))
    lock(MPIExt.MPI_PROC_CACHE_LOCK) do
        MPIExt.invalidate_uniform_cache!(comm)
    end
    @test MPIExt.mpi_thread_scopes(first(cpus)) !== cached
    @test MPIExt.mpi_exact_scope_members(all_threads) !== members
end

@testset "Serialized MPI scopes retain local identity and hash contracts" begin
    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    original = Dagger.UnionScope(Dagger.ExactScope(first(cpus)))
    io = IOBuffer(); Dagger.Serialization.serialize(io, original); seekstart(io)
    received = Dagger.Serialization.deserialize(io)
    fresh = Dagger.UnionScope(received.scopes)
    @test received === fresh
    @test hash(received) == hash(fresh)
    @test Dict(received => true)[fresh]
    # The non-owner receives this scope over MPI's serialized value path.
    owner = first(filter(p -> p.rank == 0, cpus))
    portable = fetch(Dagger.@spawn(scope=Dagger.ExactScope(owner), return_type=Dagger.UnionScope, free_scope_value()))
    @test portable === Dagger.UnionScope(portable.scopes)
    @test portable == free_scope_value()
    @test hash(portable) == hash(free_scope_value())
    @test Dict(portable => true)[free_scope_value()]
end

@testset "Free MPI threads" begin
    if Threads.nthreads() >= 2
        cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
        rank0 = sort(filter(p -> p.rank == 0, cpus); by=p -> p.innerProc.tid)
        # Warm up first: the first fetch of a task compiles for a second on slow nodes, which would be measured otherwise
        foreach(fetch, Dagger.with_options(; scope=Dagger.scope(mpi_rank=0)) do
            [Dagger.@spawn(free_quick(i)) for i in 1:16]
        end)
        foreach(fetch, [Dagger.@spawn(scope=Dagger.ExactScope(p), hog_busy(0.01)) for p in rank0])
        MPI.Barrier(comm)
        # Occupy every thread of rank 0 but the first with a pinned (so bound) task that never yields
        hogs = [Dagger.@spawn(scope=Dagger.ExactScope(p), hog_busy(2.5)) for p in rank0[2:end]]
        sleep(0.3)
        MPI.Barrier(comm)
        t0 = time()
        # Scope = the whole rank, 16 tasks: the scheduler names every thread in turn, busy ones included
        tasks = Dagger.with_options(; scope=Dagger.scope(mpi_rank=0)) do
            [Dagger.@spawn(free_quick(i)) for i in 1:16]
        end
        vals = fetch.(tasks)
        elapsed = time() - t0
        @test vals == [i + 1 for i in 1:16]
        # Before tasks ran on free threads, the tasks the scheduler places on a busy thread wait for the hogs (measured: 3.3 s of 4 s)
        rank == 0 && @test elapsed < 1.5       # the hogs still have a second to run
        # An explicit thread is still a promise
        where = fetch(Dagger.@spawn scope=Dagger.ExactScope(last(rank0)) free_where())
        @test where == last(rank0).innerProc.tid
        foreach(wait, hogs)
    end
    MPI.Barrier(comm)
end

# A scope that names some threads of a rank is a request for one of them, not only an
# `ExactScope`: the task must stay on a thread of the scope even while all of them are busy.
@testset "Free MPI threads respect a scope that names threads" begin
    if Threads.nthreads() >= 3
        cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
        rank0 = sort(filter(p -> p.rank == 0, cpus); by=p -> p.innerProc.tid)
        subset = rank0[2:3]
        subset_tids = [p.innerProc.tid for p in subset]
        subset_scope = Dagger.UnionScope(map(Dagger.ExactScope, subset))
        # Warm up the task shapes first
        foreach(fetch, [Dagger.@spawn(scope=subset_scope, free_where()) for _ in 1:4])
        foreach(fetch, [Dagger.@spawn(scope=Dagger.ExactScope(p), hog_busy(0.01)) for p in subset])
        MPI.Barrier(comm)
        # Both threads of the scope are busy for a while. A task that did not care would run on
        # another thread at once; these must wait for one of the two.
        hogs = [Dagger.@spawn(scope=Dagger.ExactScope(p), hog_busy(1.0)) for p in subset]
        sleep(0.3)
        MPI.Barrier(comm)
        tasks = [Dagger.@spawn(scope=subset_scope, free_where()) for _ in 1:6]
        tids = fetch.(tasks)
        @test all(in(subset_tids), tids)
        # The same through `compute_scope`, and with a scope that names every thread of the rank
        tasks = [Dagger.@spawn(compute_scope=subset_scope, free_where()) for _ in 1:6]
        @test all(in(subset_tids), fetch.(tasks))
        foreach(wait, hogs)
        all_threads = Dagger.UnionScope(map(Dagger.ExactScope, rank0))
        MPI.Barrier(comm)
        hogs = [Dagger.@spawn(scope=Dagger.ExactScope(p), hog_busy(2.5)) for p in rank0[2:end]]
        sleep(0.3)
        MPI.Barrier(comm)
        t0 = time()
        vals = fetch.([Dagger.@spawn(scope=all_threads, free_quick(i)) for i in 1:8])
        @test vals == [i + 1 for i in 1:8]
        rank == 0 && @test time() - t0 < 1.5    # the hogs still have a second to run
        foreach(wait, hogs)
    end
    MPI.Barrier(comm)
end

# The task of an MPI processor starts pinned to the thread of its inner processor, so
# `execute!(::ThreadProc)` runs the function inline instead of creating a second pinned task
# and waiting for it (measured: 160-190 us per task). A task that asked for no particular
# thread starts migratable.
@testset "MPI task starts pinned to its processor's thread" begin
    cpus = filter(p -> p.innerProc isa Dagger.ThreadProc, mpi_procs())
    mine = first(sort(filter(p -> p.rank == rank, cpus); by=p -> p.innerProc.tid))
    others = filter(p -> p.rank != rank, cpus)
    tid_for = Dagger.Sch.task_tid_for_processor
    function spec(scope)
        task = Dagger.Sch.TaskSpec()
        task.scope = scope
        task.options = Dagger.Options()
        task.Tf = typeof(free_where)
        push!(task.data, Dagger.Argument(1, free_where))
        return task
    end
    # (a rank with one thread has none to choose from: its exact scope leaves nothing out)
    nthr = count(p -> p.rank == rank, cpus)
    @test tid_for(mine, spec(Dagger.ExactScope(mine))) == (nthr > 1 ? mine.innerProc.tid : nothing)
    # A task that did not ask for a thread is not pinned
    @test tid_for(mine, spec(nothing)) === nothing
    @test tid_for(mine, spec(Dagger.DefaultScope())) === nothing
    @test tid_for(mine, spec(Dagger.AnyScope())) === nothing
    # A processor of another rank has no thread here
    isempty(others) || @test tid_for(first(others), spec(Dagger.ExactScope(first(others)))) === nothing
    # And it runs where it was pinned
    if rank == 0
        @test fetch(Dagger.@spawn(scope=Dagger.ExactScope(mine), free_where())) == mine.innerProc.tid
    else
        fetch(Dagger.@spawn(scope=Dagger.ExactScope(first(filter(p -> p.rank == 0, cpus))), free_where()))
    end
    # A one-member union names a subset on two-thread ranks as well. Exercise
    # the union membership cache and pinned pool without requiring three threads.
    target = first(sort(filter(p -> p.rank == 0, cpus); by=p -> p.innerProc.tid))
    subset = Dagger.UnionScope(Dagger.ExactScope(target))
    @test MPIExt.mpi_thread_requested(target, subset) == (nthr > 1)
    @test tid_for(target, spec(subset)) == (rank == 0 && nthr > 1 ? target.innerProc.tid : nothing)
    @test fetch(Dagger.@spawn(scope=subset, free_where())) == target.innerProc.tid
    MPI.Barrier(comm)
end

# In a job of one rank every task is on a communicator of one rank: nobody to tell about its
# status or result type, so none is sent. The result must still be right, and a failure rethrown.
if nranks == 1
    @testset "Task on a one-rank communicator" begin
        @test fetch(Dagger.@spawn(free_quick(41))) == 42
        @test fetch(Dagger.@spawn(identity(nothing))) === nothing
        t = Dagger.@spawn(error("one-rank failure"))
        @test_throws Exception fetch(t)
        @test fetch(Dagger.@spawn(free_quick(1))) == 2   # still working afterwards
    end
end

# Explicit allocator tuning keeps freed tile memory in the heap (glibc mallopt); it is a no-op elsewhere
@testset "tune_malloc!" begin
    ok = Dagger.tune_malloc!()
    @test ok isa Bool
    # Idempotent
    @test Dagger.tune_malloc!() == ok
    # Allocating and freeing a tile-sized libc buffer still works with the settings in place
    A = Dagger.alloc_libc_array(Float64, (256, 256))
    A .= 1.0
    @test sum(A) == 256 * 256
end

# Compatibility can constrain physical execution even when scope leaves a
# whole rank open. These hooks intentionally support only its last CPU thread.
free_filtered_where() = Threads.threadid()
struct FreeFilteredArgument end
free_filtered_argument(::FreeFilteredArgument) = Threads.threadid()
Dagger.iscompatible_func(p::MPIExt.MPIProcessor{Dagger.ThreadProc}, ::Dagger.Options,
                         ::Type{typeof(free_filtered_where)}) =
    p.innerProc.tid == last(Dagger.default_pool_tids())
Dagger.iscompatible_arg(p::MPIExt.MPIProcessor{Dagger.ThreadProc}, ::Dagger.Options,
                        ::Type{FreeFilteredArgument}) =
    p.innerProc.tid == last(Dagger.default_pool_tids())

@testset "Free MPI execution respects compatibility hooks" begin
    cpus = filter(p -> p.rank == 0 && p.innerProc isa Dagger.ThreadProc, mpi_procs())
    target = only(filter(p -> p.innerProc.tid == last(Dagger.default_pool_tids()), cpus))
    scope = Dagger.scope(mpi_rank=0)
    spec = Dagger.Sch.TaskSpec()
    spec.scope = scope
    spec.options = Dagger.Options()
    spec.Tf = typeof(free_filtered_where)
    push!(spec.data, Dagger.Argument(1, free_filtered_where))
    @test MPIExt.mpi_task_thread_requested(target, spec) == (length(cpus) > 1)
    spec.Tf = typeof(free_filtered_argument)
    spec.data[1].value = free_filtered_argument
    push!(spec.data, Dagger.Argument(2, FreeFilteredArgument()))
    @test MPIExt.mpi_task_thread_requested(target, spec) == (length(cpus) > 1)
    # A busy eligible thread must still execute these tasks itself; another
    # free CPU thread may not bypass the function/argument predicate.
    foreach(fetch, Dagger.with_options(; scope) do
        [Dagger.@spawn(free_filtered_where()),
         Dagger.@spawn(free_filtered_argument(FreeFilteredArgument()))]
    end)
    warm = Dagger.@spawn scope=Dagger.ExactScope(target) hog_busy(0.01)
    wait(warm)
    blocker = Dagger.@spawn scope=Dagger.ExactScope(target) hog_busy(1.0)
    sleep(0.1)
    tasks = Dagger.with_options(; scope) do
        [Dagger.@spawn(free_filtered_where()),
         Dagger.@spawn(free_filtered_argument(FreeFilteredArgument()))]
    end
    @test fetch.(tasks) == fill(target.innerProc.tid, 2)
    wait(blocker)
    MPI.Barrier(comm)
end
