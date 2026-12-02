# Batch indices follow the task walk, rather than dictionary iteration.
# cpu.jl runs this with its ordinary uniformity checks enabled.
using Dagger, MPI, LinearAlgebra, Test

alias_order_upper_sum(A) = sum(UpperTriangular(A))
alias_order_lower_sum(A) = sum(LowerTriangular(A))

@testset "MPI mixed alias batch order" begin
    hosts = Any[]
    inputs = Any[]
    outputs = Any[]
    for T in (Float32, Float64, ComplexF64)
        host = reshape(T.(1:16), 4, 4)
        T <: Complex && (host .*= T(1 + 0.25im))
        push!(hosts, host)
        push!(inputs, Dagger.DArray(host, Dagger.Blocks(2, 2)))
        push!(outputs, Dagger.zeros(Dagger.Blocks(2, 2), T, 4, 4))
    end
    foreach(wait, inputs)
    foreach(wait, outputs)
    for hierarchical in (false, true)
        Dagger.spawn_datadeps(; hierarchical) do
            for (A, B) in zip(inputs, outputs), i in eachindex(A.chunks)
                Dagger.@spawn copyto!(Dagger.Out(B.chunks[i]), Dagger.In(A.chunks[i]))
            end
        end
        for (B, host) in zip(outputs, hosts)
            @test collect(B) ≈ host
        end
    end
    tasks = Dagger.DTask[]
    expected = Any[]
    Dagger.spawn_datadeps(; hierarchical=true) do
        for (A, host) in zip(inputs, hosts), I in CartesianIndices(A.chunks)
            tile = view(host, (2I[1] - 1):(2I[1]), (2I[2] - 1):(2I[2]))
            for (f, modifier) in ((sum, identity),
                                  (alias_order_upper_sum, UpperTriangular),
                                  (alias_order_lower_sum, LowerTriangular))
                push!(tasks, Dagger.@spawn f(Dagger.Deps(A.chunks[I], Dagger.In(modifier))))
                push!(expected, sum(modifier(tile)))
            end
        end
    end
    for (task, value) in zip(tasks, expected)
        @test fetch(task) ≈ value
    end
end
