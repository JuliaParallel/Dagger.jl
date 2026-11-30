# Replica currency is shared planning logic, including on uniform MPI graphs.
replica_read(A) = (sum(A); nothing)
replica_write!(A) = (A .= 1; nothing)
function replica_logs(f)
    Dagger.enable_logging!(; taskdeps=true, taskargs=true, timeline=true)
    try
        f()
        return Dagger.fetch_logs!()
    finally
        Dagger.disable_logging!()
    end
end
function replica_copy_count(logs)
    n = 0
    for entries in values(logs), event in entries[:core]
        n += event.category == :datadeps_copy && event.kind == :finish
    end
    return n
end
@testset "MPI replicas are reused, hierarchical=$hierarchical" for hierarchical in (false, true)
    if nranks >= 2
        home = Dagger.ExactScope(proc_for_rank(0))
        other = Dagger.ExactScope(proc_for_rank(1))
        A = ones(4, 4)
        logs = replica_logs() do
            Dagger.spawn_datadeps(; hierarchical) do
                for i in 1:6
                    scope = isodd(i) ? other : home
                    Dagger.@spawn scope=scope replica_read(In(A))
                end
            end
        end
        @test replica_copy_count(logs) == 1
        B = zeros(4, 4)
        local result
        logs = replica_logs() do
            Dagger.spawn_datadeps(; hierarchical) do
                Dagger.@spawn scope=other replica_read(In(B))
                Dagger.@spawn scope=home replica_write!(InOut(B))
                Dagger.@spawn scope=other replica_read(In(B))
                result = Dagger.@spawn scope=home sum(In(B))
            end
        end
        @test replica_copy_count(logs) == 2
        @test fetch(result) == 16
        rank == 0 && @test all(==(1), B)
    end
end
