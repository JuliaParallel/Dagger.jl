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
