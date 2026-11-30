using Test
using MetricsTracker
const MT=MetricsTracker
@testset "result metric values" begin
    cache=MT.MetricsCache();spec=MT.MetricsSpec(MT.ResultShapeMetric())
    result=MT.with_metrics(spec,Main,:probe,:matrix,MT.SyncInto(cache)) do
        ones(2,3)
    end
    @test size(result)==(2,3)
    @test MT.cache_lookup(cache,Main,:probe,:matrix,MT.ResultShapeMetric())==(2,3)
    @test MT.with_metrics(()->nothing,spec,Main,:probe,:none,MT.SyncInto(cache))===nothing
    @test MT.cache_lookup(cache,Main,:probe,:none,MT.ResultShapeMetric())===nothing
    @test_throws ErrorException MT.with_metrics(()->error("original"),spec,Main,:probe,:error,MT.SyncInto(cache))
end
@testset "tuple specification forwarding" begin
    cache=MT.MetricsCache()
    @test MT.with_metrics(()->42,(MT.TimeMetric(),),Main,:probe,:tuple,MT.SyncInto(cache))==42
    @test MT.cache_lookup(cache,Main,:probe,:tuple,MT.TimeMetric()) isa UInt64
end

@testset "Standalone thread clock" begin
    first = MT.start_metric(MT.ThreadTimeMetric())
    @test first isa UInt64
    @test MT.stop_metric(MT.ThreadTimeMetric(), first) isa UInt64
end
