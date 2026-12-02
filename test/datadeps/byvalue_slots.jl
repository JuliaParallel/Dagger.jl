using Dagger, Test

@everywhere begin
    using Dagger
    struct ProbeNoAliasTile
        x::Int
    end
    Dagger.aliasing(::Vector{ProbeNoAliasTile}) = Dagger.NoAliasing()
    probe_sum(v::Vector{ProbeNoAliasTile}) = sum(x -> x.x, v)
    Dagger.move!(dep, to::Dagger.MemorySpace, from::Dagger.MemorySpace,
                 dst::Vector{ProbeNoAliasTile}, src::Vector{ProbeNoAliasTile}) =
        error("must not copy into by-value argument")
end

@testset "NoAliasing transfers retain values" begin
    remote = filter(!=(Dagger.myid()), Dagger.workers())
    if isempty(remote)
        @test_skip "requires another worker"
    else
        for hierarchical in (false, true)
            A = fill(ProbeNoAliasTile(7), 4)
            C = Dagger.tochunk(A)
            # Read both a cold slot and the same argument in a later region.
            # Source mutation makes a retained by-value copy observably stale.
            for value in (7, 11)
                fill!(A, ProbeNoAliasTile(value))
                result = Ref{Any}()
                Dagger.spawn_datadeps(; hierarchical) do
                    result[] = Dagger.@spawn scope=Dagger.scope(worker=first(remote)) probe_sum(Dagger.In(C))
                end
                @test fetch(result[]) == 4value
            end
        end
    end
end
