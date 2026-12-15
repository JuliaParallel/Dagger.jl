@testset "Throughput counts materialized payload bytes" begin
    counter = Ref(0)
    expected = 0
    for payload in (zeros(UInt8, 1024), zeros(Float64, 7), "λ-data")
        @test Dagger._measure_throughput!(counter, payload) === payload
        expected += sizeof(payload)
        @test counter[] == expected
    end
end

@testset "Throughput monitor forwards current streaming payloads" begin
    bytes = Threads.Atomic{Int}(0)
    payloads = [fill(UInt8(1), 16), fill(UInt8(2), 32), fill(UInt8(3), 7)]
    produced = Ref(0)
    consumed = Ref(0)
    source = counted = sink = nothing
    cpu = first(p for p in Dagger.get_processors(Dagger.OSProc(1)) if p isa Dagger.ThreadProc)
    try
        Dagger.with_options(scope=Dagger.ExactScope(cpu)) do
            Dagger.spawn_streaming() do
                source = Dagger.@spawn (() -> begin
                    produced[] += 1
                    produced[] > 24 && return Dagger.finish_stream()
                    payloads[mod1(produced[], length(payloads))]
                end)()
                counted = Dagger.throughput_monitor(bytes, source)
                sink = Dagger.@spawn (value -> begin
                    consumed[] += 1
                    value == payloads[mod1(consumed[], length(payloads))] ||
                        error("Throughput monitor changed the stream payload order")
                    consumed[] == 9 && return Dagger.finish_stream(; result=consumed[])
                    nothing
                end)(counted)
            end
        end
        result = Threads.@spawn fetch(sink)
        @test timedwait(() -> istaskdone(result), 60.0) == :ok
        if istaskdone(result)
            @test fetch(result) == 9
            @test bytes[] >= 3 * sum(sizeof, payloads)
        end
    finally
        for task in (source, counted, sink)
            task === nothing || Dagger.cancel!(task; graceful=false, warn=false)
        end
    end
end

@testset "Monitor owns all its work" begin
    cpu=first(p for p in Dagger.get_processors(Dagger.OSProc(1)) if p isa Dagger.ThreadProc)
    for mode in (:complete,:cancel)
        tasks=Dagger.DTask[]
        produced=Ref(0)
        try
            source,counted,sink=Dagger.with_options(scope=Dagger.ExactScope(cpu)) do
                Dagger.spawn_streaming(;teardown=false) do
                    source=Dagger.@spawn (() -> begin
                        produced[]+=1
                        produced[]> (mode==:complete ? 3 : 100) && return Dagger.finish_stream()
                        mode==:cancel && sleep(0.02)
                        fill(UInt8(1),16)
                    end)()
                    counted=Dagger.throughput_monitor(Threads.Atomic{Int}(0),source)
                    sink=Dagger.@spawn identity(counted)
                    append!(tasks,(pair.task for pair in Dagger.get_options(:task_queue).tasks))
                    (source,counted,sink)
                end
            end
            if mode==:cancel
                sleep(0.15)
                for t in (source,counted,sink)
                    Dagger.cancel!(t;graceful=false,warn=false)
                end
            end
            @test timedwait(()->all(isready,(source,counted,sink)),10.0)==:ok
            @test count(!isready,tasks)==0
        finally
            for t in tasks
                Dagger.cancel!(t;graceful=false,warn=false)
            end
        end
    end
end

function throughput_producer(ctr,payload,start,ready)
    Threads.atomic_add!(ready,1)
    wait(start)
    for _ in 1:100_000
        Dagger._measure_throughput!(ctr,payload)
    end
end
@testset "Concurrent Atomic throughput updates" begin
    payload=zeros(UInt8,16)
    for _ in 1:3
        ctr=Threads.Atomic{Int}(0)
        ready=Threads.Atomic{Int}(0)
        start=Base.Event()
        tasks=[Threads.@spawn throughput_producer(ctr,payload,start,ready) for _ in 1:2]
        @test timedwait(()->ready[]==2,5.0)==:ok
        notify(start)
        foreach(fetch,tasks)
        @test ctr[]==2*100_000*sizeof(payload)
    end
end

struct ThroughputCaptureQueue <: Dagger.AbstractTaskQueue
    tasks::Vector{Dagger.DTaskPair}
end
Dagger.enqueue!(q::ThroughputCaptureQueue,p::Dagger.DTaskPair)=(push!(q.tasks,p);nothing)

@testset "Throughput starts its clock where payloads run" begin
    for worker in (myid(), filter(!=(myid()), procs())...)
        q=ThroughputCaptureQueue(Dagger.DTaskPair[])
        payload=zeros(UInt8,16)
        Dagger.with_options(task_queue=q) do
            Dagger.throughput_monitor(Threads.Atomic{Int}(0),payload)
        end
        args=[Dagger.value(a) for a in only(q.tasks).spec.fargs]
        sleep(0.15)
        runner=args->begin
            before=time_ns()
            value=args[1](args[2:end]...)
            after=time_ns()
            clock=args[3]
            stamp=clock isa UInt64 ? clock : clock.start_ns
            (before,stamp,after,value)
        end
        before,stamp,after,value=worker==myid() ? runner(args) : remotecall_fetch(runner,worker,args)
        @test before<=stamp<=after
        @test value==payload
    end
end
