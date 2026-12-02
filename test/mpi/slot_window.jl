# Under uniform planning, the aliasing info of the remote slots a window of tasks needs is
# exchanged in one batch (schedule_slot_window!). Tasks are spread round-robin over all ranks,
# so most of their arguments need a slot on another rank. The result must be what sequential
# execution gives, across several windows and with arguments owned by different ranks.
# Keep the long dependency chain finite; Inf == Inf would hide wrong ordering.
window_add!(x, y, k) = (x .+= (mod(k, 7) / 1024) .* y; nothing)

@testset "Windowed slot aliasing exchange" begin
    ntasks = 3 * Dagger.DATADEPS_SLOT_WINDOW + 17
    narr = 2 * nranks
    @testset "hierarchical=$hierarchical" for hierarchical in (false, true)
        arrs = [Dagger.tochunk(fill(float(j), 4), proc_for_rank(mod(j, nranks)),
                               space_for_rank(mod(j, nranks))) for j in 1:narr]
        # Every task writes one array and reads its neighbour, owned by another rank, so one
        # of the two is a remote slot for whichever rank runs the task
        Dagger.spawn_datadeps(; hierarchical) do
            for i in 1:ntasks
                Dagger.spawn(window_add!, InOut(arrs[mod1(i, narr)]),
                             In(arrs[mod1(i + 1, narr)]), i)
            end
        end
        vals = [fill(float(j), 4) for j in 1:narr]
        for i in 1:ntasks
            vals[mod1(i, narr)] .+= (mod(i, 7) / 1024) .* vals[mod1(i + 1, narr)]
        end
        for j in 1:narr
            @test all(isfinite, vals[j])
            @test fetch(arrs[j]) == vals[j]
        end
    end
end

# The window is really used: the aliasing infos of remote slots arrive through `schedule_slot_window!`
# (counted by the `:slot_window_ainfos` operation counter), and a scheduler that is not stateless never
# takes that path.
@testset "Slot window is taken, and only for stateless schedulers" begin
    old_bias = Dagger.DATADEPS_LOCALITY_BIAS[]
    # The combined branch's locality-aware RoundRobin reads evolving replica
    # state. Only its pure round-robin configuration may place a window early.
    Dagger.DATADEPS_LOCALITY_BIAS[] = 0.0
    push!(Dagger.OPCOUNTER_CATEGORIES, :slot_window_ainfos)
    try
        count() = Dagger.OPCOUNTER_slot_window_ainfos.value[]
        narr = 2 * nranks
        run(; scheduler=nothing) = begin
            arrs = [Dagger.tochunk(fill(float(j), 4), proc_for_rank(mod(j, nranks)),
                                   space_for_rank(mod(j, nranks))) for j in 1:narr]
            c0 = count()
            Dagger.spawn_datadeps(; scheduler) do
                for i in 1:(2 * Dagger.DATADEPS_SLOT_WINDOW)
                    Dagger.spawn(window_add!, InOut(arrs[mod1(i, narr)]), In(arrs[mod1(i + 1, narr)]), i)
                end
            end
            foreach(fetch, arrs)
            return count() - c0
        end
        if nranks > 1
            @test run() > 0
        end
        # a scheduler that reads the planning state is never asked ahead of time
        struct_free = Dagger.datadeps_schedule_is_stateless(Dagger.RoundRobinScheduler())
        @test struct_free
        @test !Dagger.datadeps_schedule_is_stateless(Dagger.NaiveScheduler())
        Dagger.DATADEPS_LOCALITY_BIAS[] = 0.5
        @test !Dagger.datadeps_schedule_is_stateless(Dagger.RoundRobinScheduler())
    finally
        Dagger.DATADEPS_LOCALITY_BIAS[] = old_bias
        filter!(!=(:slot_window_ainfos), Dagger.OPCOUNTER_CATEGORIES)
    end
end
# A failed window must release reusable payload references before another
# window runs on the same planning task.
mutable struct SlotWindowHashProbe
    fail::Bool
    saw_candidate::Bool
end
function Base.hash(probe::SlotWindowHashProbe, seed::UInt)
    if probe.fail
        probe.saw_candidate = !isempty(Dagger.__slot_window_objects_TLV_ReusableVector[])
        error("slot window modifier hash failure")
    end
    return hash(:SlotWindowHashProbe, seed)
end

@testset "Slot window scratch lifetime" begin
    if nranks > 1
        proc = proc_for_rank(1)
        scope = Dagger.ExactScope(proc)
        arg = Dagger.tochunk(ones(4), proc_for_rank(0), space_for_rank(0))
        # This task is metadata for placement only; it is never submitted.
        task = Dagger.DTask(Dagger.eager_next_id(), Dagger.ThunkFuture(), Dagger.DTaskMetadata(Nothing))
        spec = Dagger.DTaskSpec((Dagger.TypedArgument(1, identity),), Dagger.Options(; scope))
        pair = Dagger.DTaskPair(spec, task)
        queues = [Dagger.DataDepsTaskQueue(Dagger.DefaultTaskQueue(); scheduler=Dagger.RoundRobinScheduler())]
        scopes = [scope]
        partition_procs = [Dagger.Processor[proc]]
        selected = Dagger.Processor[]
        function prepare(state, dependencies)
            metas = [Dagger.HierarchicalTaskMeta(pair, arg, true, true, dependencies, Int[], false, false)]
            Dagger.schedule_slot_window!(state, metas, [1], selected, queues, scopes, partition_procs, [1])
        end
        empty_scratch() = isempty(Dagger.__slot_window_objects_TLV_ReusableVector[]) &&
                          isempty(Dagger.__slot_window_modifiers_TLV_ReusableVector[]) &&
                          isempty(Dagger.__slot_window_seen_TLV_ReusableDict[])
        Dagger.with(Dagger.CHUNK_AINFO_MEMO => Dagger.ChunkAinfoMemo()) do
            state = Dagger.DataDepsState()
            dependencies = [Dagger.HierarchicalTaskInfo(Dagger.ArgumentWrapper(arg, identity), true, false)]
            prepare(state, dependencies)
            slot = Dagger.get_or_generate_slot!(state, only(Dagger.memory_spaces(proc)), arg)
            @test Dagger.has_memoized_ainfo(Dagger.ainfo_memo_key(slot, identity))
            @test selected == [proc]
            @test empty_scratch()
        end
        Dagger.with(Dagger.CHUNK_AINFO_MEMO => Dagger.ChunkAinfoMemo()) do
            state = Dagger.DataDepsState()
            probe = SlotWindowHashProbe(false, false)
            dependencies = [Dagger.HierarchicalTaskInfo(Dagger.ArgumentWrapper(arg, identity), true, false),
                            Dagger.HierarchicalTaskInfo(Dagger.ArgumentWrapper(arg, probe), true, false)]
            probe.fail = true
            @test_throws "slot window modifier hash failure" prepare(state, dependencies)
            @test probe.saw_candidate
            @test empty_scratch()
            prepare(state, dependencies[1:1])
            @test empty_scratch()
        end
    end
end
