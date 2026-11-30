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

@testset "Remote channel emptiness is nonblocking and nondestructive" begin
    buffer = Dagger.RemoteChannelBuffer{Float64}(2)
    put!(buffer, 10.5)
    @test !isempty(buffer)
    put!(buffer, 20.5)
    @test take!(buffer) === 10.5

    empty_buffer = Dagger.RemoteChannelBuffer{Float64}(1)
    check = Threads.@spawn isempty(empty_buffer)
    status = timedwait(() -> istaskdone(check), 1.0)
    if status != :ok
        # A destructive iteration blocks on empty channels; release it even
        # when running this regression against the broken implementation.
        put!(empty_buffer, 99.0)
    end
    @test status == :ok
    @test fetch(check)
end
