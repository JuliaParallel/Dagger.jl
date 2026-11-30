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
