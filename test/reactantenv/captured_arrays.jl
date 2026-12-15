# An array that reaches Reactant without being converted to a buffer is baked into
# the compiled program as a constant: compilation then grows with the array's
# size, and the program cannot be cached, so every call compiles again. A program
# that is cached, and gives the right answer when reused with different data,
# was not compiled with that data baked in.

captured_add(B) = x -> x .+ B
captured_write(B) = x -> (B .+= x; nothing)
add_into!(C, B) = (C .+= B; nothing)
triangular_solve(U, y) = U \ y
symmetric_mul(S, y) = S * y
# Writes the whole parent; only the triangle the wrapper exposes may come back
fill_parent!(U, value) = (parent(U) .= value; nothing)
add_arrays(A, B) = A .+ B

@testset "Arrays are inputs, not constants" begin
    @testset "Inner mode: arrays captured by the task function" begin
        Dagger.reactant_cache_clear!()
        A = rand(4, 4)
        B1 = rand(4, 4)
        B2 = rand(4, 4)
        @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn captured_add(B1)(A))) ≈ A .+ B1
        @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn captured_add(B2)(A))) ≈ A .+ B2
        @test Dagger.reactant_cache_size() == 1

        # Writes to a captured array are written back
        target = zeros(4, 4)
        Dagger.@reactant must_opt=true fetch(Dagger.@spawn captured_write(target)(A))
        @test target ≈ A
    end

    @testset "Inner mode: wrapped array arguments" begin
        Dagger.reactant_cache_clear!()
        A = rand(4, 4)
        for _ in 1:2
            B = rand(4, 4)
            @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn add_arrays(A, transpose(B)))) ≈ A .+ transpose(B)
        end
        @test Dagger.reactant_cache_size() == 1

        # Wrappers keep their type, so a triangular solve stays one
        y = rand(4)
        for _ in 1:2
            M = rand(4, 4) + 4I
            @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn triangular_solve(UpperTriangular(M), y))) ≈
                  UpperTriangular(M) \ y
        end

        # Which triangle a `Symmetric` refers to is part of the program
        M = rand(4, 4)
        @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn symmetric_mul(Symmetric(M, :U), y))) ≈ Symmetric(M, :U) * y
        @test Dagger.@reactant(must_opt=true, fetch(Dagger.@spawn symmetric_mul(Symmetric(M, :L), y))) ≈ Symmetric(M, :L) * y

        # A write through a triangular wrapper touches only its triangle
        M = zeros(4, 4)
        Dagger.@reactant must_opt=true fetch(Dagger.@spawn fill_parent!(UpperTriangular(M), 1.0))
        @test M == triu(ones(4, 4))

        # As does one through a transpose
        M = zeros(2, 3)
        Dagger.@reactant must_opt=true fetch(Dagger.@spawn add_into!(transpose(M), [1.0 2.0; 3.0 4.0; 5.0 6.0]))
        @test M == [1.0 3.0 5.0; 2.0 4.0 6.0]
    end

    @testset "Inner mode: DArray broadcast with a non-distributed operand" begin
        DA = distribute(rand(8, 8), Blocks(4, 4))
        wait(DA)
        Dagger.reactant_cache_clear!()
        sizes = Int[]
        for _ in 1:3
            B = rand(8, 8)
            @test collect(Dagger.@reactant must_opt=true DA .+ B) ≈ collect(DA) .+ B
            push!(sizes, Dagger.reactant_cache_size())
        end
        # Every tile has the same shape, so the programs compiled for the first
        # call (the broadcast, and the slicing of `B` into tiles) serve every tile
        # of every later call
        @test first(sizes) > 0
        @test allequal(sizes)
    end

    @testset "Full mode: captured and wrapped arrays" begin
        Dagger.reactant_cache_clear!()
        for _ in 1:2
            C = zeros(4, 4)
            B = rand(4, 4)
            D = rand(4, 4)
            Dagger.@reactant mode=:full must_opt=true Dagger.spawn_datadeps() do
                Dagger.@spawn add_into!(InOut(C), In(transpose(B)))
                Dagger.@spawn (x -> x .+= D)(InOut(C))
            end
            @test C ≈ transpose(B) .+ D
        end
        @test Dagger.reactant_cache_size() == 1

        # A captured array written by the region is written back
        C = rand(4, 4)
        target = zeros(4, 4)
        Dagger.@reactant mode=:full must_opt=true Dagger.spawn_datadeps() do
            Dagger.@spawn captured_write(target)(In(C))
        end
        @test target ≈ C
    end
end
