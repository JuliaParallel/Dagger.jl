@everywhere begin
    check_option(option, value, default) = Dagger.get_options(option, default) == value
    function inc_by_myid(x)
        m = Dagger.@spawn myid()
        fetch(Dagger.@spawn x + m)
    end
    switch_option(option, value, default) = Dagger.with_options(NamedTuple([option=>value])) do
        fetch(Dagger.@spawn Dagger.get_options(option, default))
    end

    struct SpecialFunc
        x::Int
    end
    function (sf::SpecialFunc)(obj)
        if obj isa Dagger.Chunk
            return fetch(obj)+sf.x
        else
            return sf.x
        end
    end
    Dagger.move(from::Union{OSProc,Dagger.ThreadProc}, to::Dagger.ThreadProc, sf::SpecialFunc) =
        (to.owner == 1 && to.tid == Dagger.first_default_tid()) ? SpecialFunc(1) : sf
end

option_default_target(x; ignored=nothing) = x
Dagger.@option :meta option_default_target(Integer) = true
Dagger.@option :get_result option_default_target(AbstractFloat) = true
Dagger.default_option(::Val{:name}, ::Type{typeof(option_default_target)},
                      ::Type{T}) where {T<:AbstractFloat} = string(T)

@testset "Signature option defaults" begin
    positional = Dagger.Signature(Any[typeof(option_default_target), Int])
    keyword = Dagger.Signature(Any[typeof(Core.kwcall), @NamedTuple{ignored::String},
                                   typeof(option_default_target), Int])
    other_keyword = Dagger.Signature(Any[typeof(Core.kwcall), @NamedTuple{other::Float64},
                                         typeof(option_default_target), Int])
    @test positional.hash_nokw == keyword.hash_nokw == other_keyword.hash_nokw
    @test positional.hash != keyword.hash

    # Exercise both the vector and kwarg-view cache-miss paths, independently
    # of the cache entries left by other tests in this task.
    cache = Dagger.SIGNATURE_DEFAULT_CACHE[]
    for sig in (positional, keyword, other_keyword)
        for option in (:meta, :get_result)
            key = (sig.hash_nokw, option)
            delete!(cache.cache, key)
            delete!(cache.freq, key)
        end
        opts = Dagger.populate_defaults!(Dagger.Options(), sig)
        @test opts.meta === true
        @test opts.get_result === nothing
        @test Dagger.populate_defaults!(Dagger.Options(; meta=false), sig).meta === false
    end

    floating = Dagger.Signature(Any[typeof(option_default_target), Float64])
    opts = Dagger.populate_defaults!(Dagger.Options(), floating)
    @test opts.meta === nothing
    @test opts.get_result === true
    @test opts.name == "Float64"
    @test Dagger.default_option(Val(:meta), typeof(option_default_target), String) === nothing
    @test_throws ArgumentError Dagger.default_option(Val(:meta))
end

@testset "Signature option defaults are memoized per task" begin
    fetch(Threads.@spawn begin
        int_sig = Dagger.Signature(Any[typeof(option_default_target), Int])
        flt_sig = Dagger.Signature(Any[typeof(option_default_target), Float64])
        # alternate signatures: the memo must follow the signature, not stick to the first one
        for _ in 1:3
            o1 = Dagger.populate_defaults!(Dagger.Options(), int_sig)
            o2 = Dagger.populate_defaults!(Dagger.Options(), flt_sig)
            @test o1.meta === true && o1.get_result === nothing && o1.name === nothing
            @test o2.meta === nothing && o2.get_result === true && o2.name == "Float64"
        end
        # options the caller set are left alone, including ones whose default would differ
        @test Dagger.populate_defaults!(Dagger.Options(; meta=false), int_sig).meta === false
        # a memo hit gives exactly what the cache path gives
        memo = Dagger.memo_for(Dagger.SIGNATURE_DEFAULT_MEMO[], int_sig)
        @test memo.valid && memo.hash == int_sig.hash_nokw
        # signatures in different slots keep their memos while the others are in use
        if int_sig.hash_nokw % UInt(Dagger.SIGNATURE_MEMO_SLOTS) != flt_sig.hash_nokw % UInt(Dagger.SIGNATURE_MEMO_SLOTS)
            Dagger.populate_defaults!(Dagger.Options(), flt_sig)
            memo = Dagger.memo_for(Dagger.SIGNATURE_DEFAULT_MEMO[], int_sig)
            @test any(v -> v !== Dagger.DEFAULT_OPTION_UNFILLED, memo.vals)
        end
        @test Dagger.cached_default_option(Val(:meta), int_sig) === true
    end)
end

priority_default_target(x; ignored=nothing) = Dagger.get_tls().task_spec.options.priority
Dagger.@option :priority priority_default_target(Integer) = 9
Dagger.default_option(::Val{:priority}, ::Type{typeof(priority_default_target)},
                      ::Type{T}) where {T<:AbstractFloat} = -4

@testset "Priority signature defaults" begin
    integer = Dagger.Signature(Any[typeof(priority_default_target), Int])
    keyword = Dagger.Signature(Any[typeof(Core.kwcall), @NamedTuple{ignored::String},
                                  typeof(priority_default_target), Int])
    floating = Dagger.Signature(Any[typeof(priority_default_target), Float64])
    for _ in 1:3, (sig, expected) in ((integer, 9), (keyword, 9), (floating, -4))
        @test Dagger.populate_defaults!(Dagger.Options(), sig).priority === expected
        @test Dagger.populate_defaults!(Dagger.Options(; priority=7), sig).priority === 7
        memo = Dagger.memo_for(Dagger.SIGNATURE_DEFAULT_MEMO[], sig)
        @test length(memo.vals) == 26 && memo.vals[25] === expected
    end
    # Defaults belong to each call's signature, including after an Options reset.
    pooled = Dagger.take_options!(; priority=7)
    Dagger.recycle_options!(pooled)
    @test pooled.priority === nothing
    reused = Dagger.take_options!()
    try
        @test reused.priority === nothing
        @test Dagger.populate_defaults!(reused, integer).priority === 9
    finally
        Dagger.recycle_options!(reused)
    end
    sc = Dagger.scope(worker=1)
    @test fetch(Dagger.@spawn scope=sc priority_default_target(1)) === 9
    @test fetch(Dagger.@spawn scope=sc priority_default_target(1; ignored="kw")) === 9
    @test fetch(Dagger.@spawn scope=sc priority_default_target(1.0)) === -4
    @test fetch(Dagger.@spawn scope=sc priority=7 priority_default_target(1)) === 7
    @test fetch(Dagger.@spawn scope=sc priority_default_target("none")) === nothing
    @test Dagger.with_options(; priority=-2) do
        fetch(Dagger.@spawn scope=sc priority_default_target(1)) === -2
    end
end

lend_default_target(x; ignored=nothing) = Dagger.get_tls().task_spec.options.lend
Dagger.@option :lend lend_default_target(Integer) = true
Dagger.default_option(::Val{:lend}, ::Type{typeof(lend_default_target)},
                      ::Type{T}) where {T<:AbstractFloat} = false

@testset "Lend signature defaults" begin
    @test Dagger.default_option(Val(:lend), typeof(lend_default_target), Int) === true
    @test Dagger.default_option(Val(:lend), typeof(lend_default_target), Float64) === false
    integer = Dagger.Signature(Any[typeof(lend_default_target), Int])
    keyword = Dagger.Signature(Any[typeof(Core.kwcall), @NamedTuple{ignored::String},
                                  typeof(lend_default_target), Int])
    floating = Dagger.Signature(Any[typeof(lend_default_target), Float64])
    for _ in 1:3, (sig, expected) in ((integer, true), (keyword, true), (floating, false))
        @test Dagger.populate_defaults!(Dagger.Options(), sig).lend === expected
        @test Dagger.populate_defaults!(Dagger.Options(; lend=!expected), sig).lend === !expected
        memo = Dagger.memo_for(Dagger.SIGNATURE_DEFAULT_MEMO[], sig)
        @test length(memo.vals) == 26 && memo.vals[26] === expected
    end
    pooled = Dagger.take_options!(; lend=true)
    Dagger.recycle_options!(pooled)
    @test pooled.lend === nothing
    reused = Dagger.take_options!()
    try
        @test reused.lend === nothing
        @test Dagger.populate_defaults!(reused, integer).lend === true
    finally
        Dagger.recycle_options!(reused)
    end
    # Delegation is disabled here: inspect the filled options in real tasks
    # without promising that this introspection function is lendable.
    sc = Dagger.scope(worker=1)
    @test fetch(Dagger.@spawn scope=sc lend_default_target(1)) === true
    @test fetch(Dagger.@spawn scope=sc lend_default_target(1; ignored="kw")) === true
    @test fetch(Dagger.@spawn scope=sc lend_default_target(1.0)) === false
    @test fetch(Dagger.@spawn scope=sc lend=false lend_default_target(1)) === false
    @test fetch(Dagger.@spawn scope=sc lend=true lend_default_target(1.0)) === true
    @test fetch(Dagger.@spawn scope=sc lend_default_target("none")) === nothing
    @test Dagger.with_options(; lend=false) do
        fetch(Dagger.@spawn scope=sc lend_default_target(1)) === false
    end
end

@testset "Scope propagation" begin
    first_wid = first(workers())
    last_wid = last(workers())
    for (option, default, value, value2) in [
        # Special handling
        (:scope, AnyScope(), ProcessScope(first_wid), ProcessScope(last_wid)),
        # Options field
        (:single, 0, first_wid, last_wid),
        (:meta, false, true, false)
    ]
        # Test local and remote default values
        @test Dagger.get_options(option, default) == default
        @test fetch(Dagger.@spawn check_option(option, default, default))

        # Test local propagation
        Dagger.with_options(NamedTuple([option=>value])) do
            fetch(@async @test Dagger.get_options(option, default) == value)
            fetch(Threads.@spawn @test Dagger.get_options(option, default) == value)
        end

        # Test remote option switching
        Dagger.with_options(NamedTuple([option=>value])) do
            @test fetch(Dagger.@spawn switch_option(option, value2, default)) == value2
        end
    end

    # Test previous option preservation
    Dagger.with_options(scope=Dagger.scope(worker=last_wid)) do
        Dagger.with_options(meta=true) do
            @test haskey(Dagger.get_options(), :meta)
            @test Dagger.get_options(:meta) == true
            @test haskey(Dagger.get_options(), :scope)
            @test Dagger.get_options(:scope) == Dagger.scope(worker=last_wid)
        end
    end

    # Test scope/single is applied
    for wid in workers()
        for (option, value) in [
            (:scope, ProcessScope(wid)),
            (:single, wid)
        ]
            Dagger.with_options(NamedTuple([option=>value])) do
                @test fetch(Dagger.@spawn inc_by_myid(1)) == 1+wid
                @test fetch(Dagger.@spawn inc_by_myid(2)) == 2+wid
            end
        end
    end

    # Test processor/meta is applied
    sf = SpecialFunc(0)
    obj = Dagger.tochunk(42)
    if nprocs() > 1
        Dagger.with_options(;scope=Dagger.ExactScope(Dagger.first_thread_proc(first_wid))) do
            @test fetch(Dagger.@spawn sf(obj)) == 0
            @test fetch(Dagger.@spawn sf(obj)) == 0
        end
    end
    Dagger.with_options(;scope=Dagger.ExactScope(Dagger.first_thread_proc(1)), meta=true) do
        @test fetch(Dagger.@spawn sf(obj)) == 43
        @test fetch(Dagger.@spawn sf(obj)) == 43
    end
end

@testset "Propagation list ownership" begin
    # `propagates` vectors belong to the caller: spawning must not append to,
    # filter, or reorder them, however many tasks are spawned.
    scoped_props = Symbol[:scope]
    Dagger.with_options(; propagates=scoped_props,
                          scope=Dagger.ExactScope(Dagger.first_thread_proc(1))) do
        @test fetch(Dagger.@spawn 1+1) == 2
        @test fetch(Dagger.@spawn 1+1) == 2
    end
    @test scoped_props == Symbol[:scope]

    # Likewise for a `propagates` passed directly to a task.
    task_props = Symbol[:meta]
    @test fetch(Dagger.@spawn propagates=task_props meta=false 1+1) == 2
    @test task_props == Symbol[:meta]
end

# Tasks waiting in one processor queue are ordered by `priority` among equal occupancies.
const PRIORITY_LOG = Int[]
const PRIORITY_LOCK = ReentrantLock()
const PRIORITY_STARTED = Threads.Atomic{Bool}(false)
const PRIORITY_GO = Threads.Atomic{Bool}(false)
function priority_blocker()
    PRIORITY_STARTED[] = true
    while !PRIORITY_GO[]
        sleep(0.005)
    end
    return 0
end
function priority_record(i::Int)
    @lock PRIORITY_LOCK push!(PRIORITY_LOG, i)
    return i
end

@testset "Task priority" begin
    registered = sort!(filter(p -> p isa Dagger.ThreadProc && p.owner == 1,
                              collect(Dagger.get_processors(Dagger.OSProc(1)))); by=p -> p.tid)
    default_first = Threads.threadpoolsize(:interactive) + 1
    default_tids = default_first:(default_first + Threads.nthreads(:default) - 1)
    preferred = filter(p -> p.tid in default_tids, registered)
    # Older registries can contain only the interactive CPU on a one-default-
    # thread process. Keep the fixture on a processor it actually registered.
    sc = Dagger.ExactScope(first(isempty(preferred) ? registered : preferred))
    empty!(PRIORITY_LOG)
    PRIORITY_STARTED[] = false
    PRIORITY_GO[] = false
    blocker = Dagger.@spawn scope=sc priority_blocker()
    while !PRIORITY_STARTED[]
        sleep(0.005)
    end
    # The blocker holds the processor, so the following tasks queue up in submission order
    neg = Dagger.@spawn scope=sc priority=-5 priority_record(9)      # queued first, but with a priority below the default
    low = [Dagger.@spawn(scope=sc, priority_record(i)) for i in 1:6]
    mid = Dagger.@spawn scope=sc priority=3 priority_record(7)
    high = Dagger.@spawn scope=sc priority=9 priority_record(8)
    sleep(0.2)
    PRIORITY_GO[] = true
    fetch(blocker)
    foreach(fetch, low)
    fetch(mid); fetch(high); fetch(neg)
    @test sort(PRIORITY_LOG) == 1:9
    @test PRIORITY_LOG[1] == 8
    @test PRIORITY_LOG[2] == 7
    @test PRIORITY_LOG[end] == 9
    @test Dagger.Sch.QueueKey(UInt32(1), 9) < Dagger.Sch.QueueKey(UInt32(1), 0) < Dagger.Sch.QueueKey(UInt32(1), -5)
    @test Dagger.Sch.QueueKey(UInt32(1), 9) < Dagger.Sch.QueueKey(UInt32(2), 100)     # occupancy still comes first
end

# Delegation is an MPI feature: everywhere else the option does nothing and the functions say so
@testset "Task delegation without MPI" begin
    @test Dagger.Options().lend === nothing
    @test Dagger.Options(lend=true).lend === true
    @test fetch(Dagger.@spawn lend=true 1 + 1) == 2               # ignored without delegation
    @test Dagger.delegation_stats() === nothing
    @test Dagger.disable_delegation!() === nothing
    @test_throws ErrorException Dagger.enable_delegation!()
    @test Dagger.delegation_stats() === nothing
end

@testset "Task priority preserves the entire Int range" begin
    priorities = [typemax(Int), 2^30 + 1, 2^30, 1, 0, -1, -2^30, -2^30 - 1, typemin(Int)]
    keys = [Dagger.Sch.QueueKey(UInt32(1), p) for p in priorities]
    @test all(i -> isless(keys[i], keys[i + 1]), 1:length(keys)-1)
    reversed = reverse(priorities)
    @test sort(reversed; by=p -> Dagger.Sch.QueueKey(UInt32(1), p)) == priorities
    @test Dagger.Sch.QueueKey(UInt32(0), typemin(Int)) < Dagger.Sch.QueueKey(UInt32(1), typemax(Int))
    @test isbitstype(Dagger.Sch.QueueKey)
end
