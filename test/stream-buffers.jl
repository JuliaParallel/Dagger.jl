@testset "Channel buffers return their payload" begin
    for B in (Dagger.ChannelBuffer, Dagger.RemoteChannelBuffer)
        buffer = B{Float64}(2)
        put!(buffer, 10.5)
        put!(buffer, 20.5)
        @test Dagger.isfull(buffer)
        @test take!(buffer) === 10.5
        @test take!(buffer) === 20.5
        B === Dagger.ChannelBuffer && @test isempty(buffer)
    end
end

@testset "Ring buffer preserves the sequence under backpressure" begin
    if Threads.nthreads() > 1
        buffer = Dagger.ProcessRingBuffer{Int}(2)
        n = 100_000
        output = Vector{Int}(undef, n)
        producer = Threads.@spawn for i in 1:n
            put!(buffer, i)
        end
        consumer = Threads.@spawn for i in 1:n
            output[i] = take!(buffer)
        end
        wait(producer)
        wait(consumer)
        @test output == collect(1:n)
    else
        @test_skip "needs two threads"
    end
end
