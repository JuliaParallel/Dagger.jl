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

@testset "Global metrics cache helper" begin
    @test MT.global_metrics_cache(identity) === MT.GLOBAL_METRICS_CACHE
    MT.global_metrics_cache() do global_cache
        local_cache = MT.MetricsCache()
        MT.with_metrics(()->42, (MT.TimeMetric(),), Main, :completion_probe, :task, MT.SyncInto(local_cache))
        MT.sync_results_into!(global_cache, local_cache)
        @test MT.cache_lookup(global_cache, Main, :completion_probe, :task, MT.TimeMetric()) isa UInt64
        delete!(global_cache.results, (Main, :completion_probe))
    end
end

struct SubtypeProbeMetric <: MT.AbstractMetric end
abstract type AbstractProbeProcessor end
struct ProbeProcessor <: AbstractProbeProcessor end
@testset "Subtype queries accept recorded instances and types" begin
    query=MT.LookupSubtype(SubtypeProbeMetric(),AbstractProbeProcessor)
    @test MT.lookup_match_value(query,ProbeProcessor())
    @test !MT.lookup_match_value(query,1)
    @test MT.lookup_match_value(query,ProbeProcessor)
    @test !MT.lookup_match_value(query,String)
    @test MT.lookup_match_value(MT.LookupSubtype(SubtypeProbeMetric(),Number),Int)
end

struct OtherProbeProcessor <: AbstractProbeProcessor end
@testset "Exact queries reject other recorded value types" begin
    query=MT.LookupExact(SubtypeProbeMetric(),ProbeProcessor())
    @test MT.lookup_match_value(query,ProbeProcessor())
    @test !MT.lookup_match_value(query,OtherProbeProcessor())
    @test !MT.lookup_match_value(query,nothing)
end
