# Keep the protocol call and its public task cancellation in one scheduler
# Task. ThreadProc can otherwise hand the body to a different Julia Task.
struct DelegCancelCPUProc <: Dagger.Processor
    owner::Int
end
Dagger.get_parent(proc::DelegCancelCPUProc) = Dagger.OSProc(proc.owner)
Dagger.memory_spaces(proc::DelegCancelCPUProc) = Dagger.memory_spaces(Dagger.OSProc(proc.owner))
Dagger.short_name(proc::DelegCancelCPUProc) = "delegation cancellation CPU $(proc.owner)"
Dagger.iscompatible(::DelegCancelCPUProc, opts, f, args...) = true
function Dagger.execute!(::DelegCancelCPUProc, f, args...; kwargs...)
    Dagger.in_task() || error("cancellation fixture must execute inside a Dagger task")
    f === deleg_cancel_queued_owner && (DELEG_CANCEL_EXECUTOR[] = current_task())
    return Base.invokelatest(f, args...; kwargs...)
end
const DELEG_CANCEL_STATE = Ref{Any}(nothing)
const DELEG_CANCEL_BODY = Ref{Union{Nothing,Task}}(nothing)
const DELEG_CANCEL_EXECUTOR = Ref{Union{Nothing,Task}}(nothing)
const DELEG_CANCEL_EXITED = Threads.Atomic{Bool}(false)
function deleg_cancel_queued_owner()
    DELEG_CANCEL_BODY[] = current_task()
    st = DELEG_CANCEL_STATE[]
    proc = MPIExt.MPIProcessor(Dagger.ThreadProc(Dagger.myid(), Threads.threadid()), MPI.COMM_SELF, 0)
    try
        return MPIExt.mpi_lend_run(st, proc, identity, (41,), (;))
    finally
        DELEG_CANCEL_EXITED[] = true
    end
end
function deleg_cancel_following()
    st = DELEG_CANCEL_STATE[]
    proc = MPIExt.MPIProcessor(Dagger.ThreadProc(Dagger.myid(), Threads.threadid()), MPI.COMM_SELF, 0)
    return MPIExt.mpi_lend_run(st, proc, identity, (42,), (;))
end

@testset "Delegation: cancellation before the answer wait abandons ownership" begin
    Dagger.check_uniformity!(false)
    Dagger.add_processor_callback!(() -> DelegCancelCPUProc(Dagger.myid()), :deleg_cancel_cpu)
    MPIExt.populate_children!(comm)
    try
        pool = MPIExt.LendPool(1)
        st = MPIExt.LendState(MPI.COMM_SELF, MPI.COMM_SELF, pool,
            Threads.Atomic{Bool}(true), nothing, ReentrantLock(),
            Tuple{MPI.Request,Vector{UInt8}}[], ReentrantLock(), Tuple{Int,Int}[],
            zeros(Int, 1), (Threads.Atomic{Int}(0) for _ in 1:5)..., typemax(Int))
        DELEG_CANCEL_STATE[] = st
        DELEG_CANCEL_EXITED[] = false
        sc = Dagger.ExactScope(MPIExt.MPIProcessor(DelegCancelCPUProc(Dagger.myid()), comm, 0))
        # The original lease fills the isolated pool. There is no service or
        # network traffic, so this record can only run if we release the lease.
        rank == 0 && @test MPIExt.lend_pool_try_take!(pool)
        rank == 0 && lock(st.wlock)
        owner = Dagger.@spawn scope=sc lend=false deleg_cancel_queued_owner()
        if rank == 0
            try
                @test timedwait(() -> @lock(pool.lock, length(pool.queue) == 1), 20.0) == :ok
                @test DELEG_CANCEL_BODY[] === DELEG_CANCEL_EXECUTOR[]
                @test timedwait(() -> lock(st.wlock.cond_wait) do
                    any(t -> t === DELEG_CANCEL_BODY[], st.wlock.cond_wait.waitq)
                end, 20.0) == :ok
                cancelled = Threads.@spawn Dagger.cancel!(owner;
                    force=true, graceful=false, warn=false)
                @test timedwait(() -> istaskdone(cancelled), 20.0) == :ok
                fetch(cancelled)
                # This finally belongs to the user body, before outer executor
                # cleanup. It needs only the pool lock, not the service lock.
                @test timedwait(() -> DELEG_CANCEL_EXITED[], 20.0) == :ok
                @test @lock(pool.lock, isempty(pool.queue) && isempty(pool.lent))
            finally
                unlock(st.wlock)
            end
        end
        aligned = MPI.Ibarrier(comm)
        ready = timedwait(() -> MPI.Test(aligned), 60.0)
        @test ready == :ok
        ready == :ok || MPI.Abort(comm, 1)
        @test timedwait(() -> isready(owner), 20.0) == :ok
        @test_throws Exception fetch(owner)
        if rank == 0
            MPIExt.lend_pool_release!(pool)
            @test @lock(pool.lock, pool.free == pool.capacity)
            if pool.free != pool.capacity
                MPIExt.lend_pool_release!(pool) # bounded teardown on the old leak
            end
        end
        following = Dagger.@spawn scope=sc lend=false deleg_cancel_following()
        @test timedwait(() -> isready(following), 20.0) == :ok
        @test fetch(following) == 42
        if rank == 0
            @test @lock(pool.lock, pool.free == pool.capacity && isempty(pool.queue) && isempty(pool.lent))
        end
    finally
        DELEG_CANCEL_STATE[] = nothing
        Dagger.delete_processor_callback!(:deleg_cancel_cpu)
        MPIExt.populate_children!(comm)
        Dagger.check_uniformity!(true)
    end
    MPI.Barrier(comm)
end
