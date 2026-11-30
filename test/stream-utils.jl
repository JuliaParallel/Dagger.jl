@testset "Throughput counts materialized payload bytes" begin
    counter = Ref(0)
    expected = 0
    for payload in (zeros(UInt8, 1024), zeros(Float64, 7), "λ-data")
        @test Dagger._measure_throughput!(counter, payload) === payload
        expected += sizeof(payload)
        @test counter[] == expected
    end
end
