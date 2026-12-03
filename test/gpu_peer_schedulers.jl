using Dagger, Test

# Build fresh instances of the supported policy for each vendor's test region.
# Mainline does not define the GreedyScheduler previously named here.
gpu_peer_copy_schedulers() = (Dagger.RoundRobinScheduler(),)

@testset "GPU peer-copy scheduler fixtures" begin
    schedulers = gpu_peer_copy_schedulers()
    @test schedulers isa Tuple{Dagger.RoundRobinScheduler}
    @test first(schedulers) !== first(gpu_peer_copy_schedulers())
end
