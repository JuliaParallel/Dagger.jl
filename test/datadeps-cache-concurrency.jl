# Fixtures clear/restore the internal cache only while no regions are active.
function with_datadeps_cache_fixture(f)
    saved = Base.@lock Dagger.DAG_SPECS_LOCK copy(Dagger.DAG_SPECS)
    Base.@lock Dagger.DAG_SPECS_LOCK empty!(Dagger.DAG_SPECS)
    try
        return f()
    finally
        Base.@lock Dagger.DAG_SPECS_LOCK begin
            empty!(Dagger.DAG_SPECS)
            append!(Dagger.DAG_SPECS, saved)
        end
    end
end

mutable struct DatadepsCacheGate
    condition::Threads.Condition
    arrived::Int
    total::Int
    expired::Bool
    tids::Set{Int}
end
DatadepsCacheGate(n) = DatadepsCacheGate(Threads.Condition(), 0, n, false, Set{Int}())
mutable struct ConcurrentCacheScheduler
    gate::DatadepsCacheGate
    calls::Int
end
function Dagger.datadeps_create_schedule(policy::ConcurrentCacheScheduler, state, specs_tasks)
    policy.calls += 1
    gate = policy.gate
    lock(gate.condition) do
        push!(gate.tids, Threads.threadid())
        gate.arrived += 1
        gate.arrived == gate.total && notify(gate.condition; all=true)
        while gate.arrived < gate.total && !gate.expired
            wait(gate.condition)
        end
        gate.expired && error("Concurrent scheduler hooks could not make progress")
    end
    return Dict{Dagger.DTask,Dagger.Processor}(
        task => first(state.all_procs) for (_, task) in specs_tasks)
end
concurrent_cache_touch!(x) = (x .+= 1; nothing)
function concurrent_cache_region(policy)
    x = zeros(Int, 4)
    Dagger.spawn_datadeps(; scheduler=policy) do
        Dagger.@spawn concurrent_cache_touch!(Dagger.InOut(x))
    end
    return x
end

@testset "Concurrent reusable-plan publication" begin
    if Threads.nthreads(:default) >= 2
        with_datadeps_cache_fixture() do
            width = 8
            for wave in 1:32
                gate = DatadepsCacheGate(width)
                policies = [ConcurrentCacheScheduler(gate, 0) for _ in 1:width]
                results = Vector{Vector{Int}}(undef, width)
                timer = Timer(10.0) do _
                    lock(gate.condition) do
                        if gate.arrived < gate.total
                            gate.expired = true
                            notify(gate.condition; all=true)
                        end
                    end
                end
                try
                    # Four waiting callers on each of two real threads make
                    # the publication race reachable without spinning.
                    Threads.@threads :static for lane in 1:2
                        @sync for slot in 1:4
                            index = (lane - 1) * 4 + slot
                            @async results[index] = concurrent_cache_region(policies[index])
                        end
                    end
                finally
                    close(timer)
                end
                @test all(x -> x == ones(Int, 4), results)
                @test all(policy -> policy.calls == 1, policies)
                @test length(gate.tids) == 2
                count = Base.@lock Dagger.DAG_SPECS_LOCK length(Dagger.DAG_SPECS)
                @test count == wave * width
            end
        end
    end
end

mutable struct CacheComparisonProgress
    started::Channel{Nothing}
    published::Channel{Nothing}
    called::Bool
    progressed::Bool
end
struct CacheComparisonAliasing <: Dagger.AbstractAliasing
    progress::CacheComparisonProgress
    pause::Bool
end
function Dagger.equivalent_structure(a::CacheComparisonAliasing, b::CacheComparisonAliasing)
    progress = a.progress
    if a.pause && !progress.called
        progress.called = true
        put!(progress.started, nothing)
        progress.progressed = timedwait(() -> isready(progress.published), 5.0) == :ok
    end
    return a.pause == b.pause
end
function cache_comparison_spec(ainfo)
    spec = Dagger.DAGSpec()
    Dagger.add_vertex!(spec.g)
    spec.id_to_uid[1] = UInt(1)
    spec.uid_to_id[UInt(1)] = 1
    spec.id_to_functype[1] = typeof(identity)
    spec.id_to_argtypes[1] = [Dagger.DatadepsArgSpec(1, Vector{Int}, identity, ainfo)]
    return spec
end

@testset "Cache comparisons allow another task to publish" begin
    with_datadeps_cache_fixture() do
        progress = CacheComparisonProgress(Channel{Nothing}(1), Channel{Nothing}(1), false, false)
        first_spec = cache_comparison_spec(CacheComparisonAliasing(progress, true))
        query = cache_comparison_spec(CacheComparisonAliasing(progress, false))
        owner = Ref(0)
        proc = Dagger.ThreadProc(Dagger.myid(), first(Threads.threadpooltids(:default)))
        candidates = Dagger.Processor[proc]
        first_plan = Dagger.DAGSpecSchedule(owner)
        first_plan.id_to_proc[1] = proc
        matching_plan = Dagger.DAGSpecSchedule(owner)
        matching_plan.id_to_proc[1] = proc
        @test Dagger.datadeps_cached_schedule(query, owner, candidates) === nothing
        Dagger.cache_datadeps_schedule!(first_spec, first_plan)

        publisher = Threads.@spawn begin
            timedwait(() -> isready(progress.started), 5.0) == :ok || return false
            take!(progress.started)
            Dagger.cache_datadeps_schedule!(query, matching_plan)
            put!(progress.published, nothing)
            return true
        end
        lookup = Threads.@spawn Dagger.datadeps_cached_schedule(query, owner, candidates)
        # The newly appended match belongs to the next captured-length scan.
        @test fetch(lookup) === nothing
        @test fetch(publisher)
        @test progress.called && progress.progressed
        @test Dagger.datadeps_cached_schedule(query, owner, candidates) === matching_plan
        later_plan = Dagger.DAGSpecSchedule(owner)
        later_plan.id_to_proc[1] = proc
        Dagger.cache_datadeps_schedule!(query, later_plan)
        @test Dagger.datadeps_cached_schedule(query, owner, candidates) === matching_plan
        @test Dagger.datadeps_cached_schedule(query, Ref(0), candidates) === nothing
        @test Dagger.datadeps_cached_schedule(query, owner, Dagger.Processor[]) === nothing
        @test Dagger.equivalent_structure(first_spec.id_to_argtypes[1][1].ainfo,
                                          first_spec.id_to_argtypes[1][1].ainfo)
        @test Dagger.equivalent_structure(query.id_to_argtypes[1][1].ainfo,
                                          query.id_to_argtypes[1][1].ainfo)
        @test !Dagger.equivalent_structure(first_spec.id_to_argtypes[1][1].ainfo,
                                           query.id_to_argtypes[1][1].ainfo)
        @test !Dagger.equivalent_structure(query.id_to_argtypes[1][1].ainfo,
                                           first_spec.id_to_argtypes[1][1].ainfo)
    end
end
