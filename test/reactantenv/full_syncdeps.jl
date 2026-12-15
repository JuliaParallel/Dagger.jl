full_sync_increment!(X) = (X .+= 1; nothing)
function full_sync_region(A, deps)
    Dagger.spawn_datadeps() do
        Dagger.@spawn syncdeps=deps full_sync_increment!(InOut(A))
    end
end

@testset "Full mode preserves explicit synchronization dependencies" begin
    failed = Dagger.@spawn error("explicit region dependency failed")
    @test_throws Dagger.DTaskFailedException fetch(failed)
    # Submission normalizes a syncdeps set in place; use a fresh explicit
    # dependency set for each independent control.
    A = zeros(2)
    @test_throws Dagger.DTaskFailedException full_sync_region(A, Set([Dagger.ThunkSyncdep(failed)]))
    @test A == zeros(2)
    B = zeros(2)
    @test_throws Dagger.DTaskFailedException begin
        Dagger.@reactant mode=:full full_sync_region(B, Set([Dagger.ThunkSyncdep(failed)]))
    end
    @test B == zeros(2)
    C = zeros(2)
    @test_throws Dagger.ReactantOptimizationError begin
        Dagger.@reactant mode=:full must_opt=true full_sync_region(C, Set([Dagger.ThunkSyncdep(failed)]))
    end
    @test C == zeros(2)
    # An explicitly empty set imposes no extra dependency and stays eligible.
    D = zeros(2)
    Dagger.@reactant mode=:full must_opt=true full_sync_region(D, Set{Dagger.ThunkSyncdep}())
    @test D == ones(2)
end
