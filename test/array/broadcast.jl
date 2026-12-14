Dagger.allowscalar!(false)

@testset "Broadcasting" begin
    @testset "Out-of-place" begin
        A = distribute(ones(10, 10), Blocks(5, 5))
        B = distribute(ones(10, 10), Blocks(5, 5))

        # Binary operation
        C = A .+ B
        @test C isa DArray
        @test collect(C) == fill(2.0, 10, 10)

        # Multiple operations
        D = A .* B .+ 1.0
        @test D isa DArray
        @test collect(D) == fill(2.0, 10, 10)

        # Mixed dimensions
        v = distribute(ones(10), Blocks(5))
        E = A .+ v
        @test E isa DArray
        @test collect(E) == fill(2.0, 10, 10)
    end

    @testset "Mixed dimensions with mismatched blocking" begin
        # A lower-dimensional operand whose blocks do not line up with the
        # result's is re-blocked to the result's splits. That re-blocking was
        # given the result's (higher-dimensional) partitioning and threw a
        # `MethodError` constructing the operand's `DArray`. Nonuniform values
        # check that every element lands in the right place.
        a = reshape(collect(1.0:120.0), 10, 12)
        v = collect(1.0:10.0)
        r = collect(1.0:12.0)'
        A = distribute(a, Blocks(4, 5))
        for vpart in (Blocks(3), Blocks(10), Blocks(7))
            V = distribute(v, vpart)
            @test collect(A .+ V) == a .+ v
            @test collect(V .+ A) == v .+ a
            @test collect(A .* V .+ 1) == a .* v .+ 1
            # A plain `Vector` operand is distributed with the same splits.
            @test collect(A .+ v) == a .+ v

            dest = distribute(zeros(10, 12), Blocks(5, 6))
            dest .= A .+ V
            @test collect(dest) == a .+ v
        end
        R = distribute(r, Blocks(1, 7))
        @test collect(A .+ R) == a .+ r
        @test collect(A .+ distribute(v, Blocks(3)) .+ R) == a .+ v .+ r

        a3 = reshape(collect(1.0:(6 * 5 * 4)), 6, 5, 4)
        A3 = distribute(a3, Blocks(4, 2, 3))
        @test collect(A3 .+ distribute(a[1:6, 1:5], Blocks(5, 5))) == a3 .+ a[1:6, 1:5]
        @test collect(A3 .- distribute(v[1:6], Blocks(5))) == a3 .- v[1:6]
    end

    @testset "Mixed dimensions: result metadata matches its tiles" begin
        # A result's partitioning must describe its actual tiles, whichever
        # operand comes first. `V .+ A` used to take its row splits from `V`
        # (3, 6, 9, 10) but its partitioning from `A` (`Blocks(4, 5)`), so
        # `collect` was right while `*` read a wrong last row and `+` with
        # another DArray asserted. Check consumers that trust the metadata.
        a = reshape(collect(1.0:120.0), 10, 12)
        v = collect(1.0:10.0)
        r = collect(1.0:12.0)'
        c = reshape(collect(1.0:10.0), 10, 1)
        A = distribute(a, Blocks(4, 5))
        V = distribute(v, Blocks(3))
        W = distribute(v, Blocks(7))
        R = distribute(r, Blocks(1, 7))
        Cc = distribute(c, Blocks(3, 1))
        b = reshape(collect(1.0:36.0), 12, 3)
        DB = distribute(b, Blocks(5, 3))
        for (C, ref) in ((A .+ V, a .+ v), (V .+ A, v .+ a),
                         (V .+ W .+ A, v .+ v .+ a), (R .+ V, r .+ v),
                         (Cc .+ R, c .+ r), (V .+ R .+ A, v .+ r .+ a))
            @test size(C) == size(ref)
            @test Dagger.domainchunks(C).cumlength ==
                  Dagger.partition(C.partitioning, Dagger.domain(C)).cumlength
            @test collect(C) == ref
            @test collect(C[2:9, 3:11]) == ref[2:9, 3:11]
            @test collect(C * DB) ≈ ref * b
            @test collect(C + A) == ref + a
            dest = distribute(zeros(10, 12), Blocks(6, 4))
            copyto!(dest, C)
            @test collect(dest) == ref
        end
    end

    @testset "Mixed dimensions: empty operands" begin
        for (vpart, x) in ((Blocks(2), zeros(0)), (Blocks(3), zeros(0)))
            E = distribute(zeros(0, 4), Blocks(2, 2))
            EV = distribute(x, vpart)
            for C in (E .+ EV, EV .+ E, E .+ x)
                @test C isa DArray
                @test size(C) == (0, 4)
                @test collect(C) == zeros(0, 4)
            end
        end
        E = distribute(zeros(0, 4), Blocks(2, 2))
        @test size(collect(E .+ distribute(zeros(0, 4), Blocks(3, 3)))) == (0, 4)
        # Zero columns, nonempty vector.
        Z = distribute(zeros(4, 0), Blocks(2, 2))
        for vpart in (Blocks(2), Blocks(3))
            C = Z .+ distribute(ones(4), vpart)
            @test size(C) == (4, 0)
            @test collect(C) == zeros(4, 0)
        end
    end

    @testset "Distributed view operands" begin
        # Nonuniform values expose misplaced slices; offset ranges cross tile
        # boundaries in the second layout. Keep scalar indexing disabled.
        ref = reshape(Float32.(1:64), 8, 8)
        for part in (Blocks(8, 8), Blocks(3, 3))
            A = distribute(ref, part)
            wait(A)
            V = @view A[2:7, 2:7]
            W = @view A[1:6, 2:7]
            expected = ref[2:7, 2:7] .+ ref[1:6, 2:7]

            @views C = A[2:7, 2:7] .+ A[1:6, 2:7]
            @test C isa DArray
            @test collect(C) == expected
            @test collect(2 .* V .+ W .- 1) == 2 .* ref[2:7, 2:7] .+ ref[1:6, 2:7] .- 1
            @test collect(V .+ 1) == ref[2:7, 2:7] .+ 1
            @test collect(V .+ ones(Float32, 6, 6)) == ref[2:7, 2:7] .+ 1

            B = distribute(ref[1:6, 2:7], Blocks(2, 2))
            @test collect(B .+ V) == expected
            dest = distribute(zeros(Float32, 6, 6), Blocks(2, 2))
            dest .= V .+ W
            @test collect(dest) == expected

            nested = @view V[2:5, 2:5]
            @test collect(nested .+ 1) == ref[3:6, 3:6] .+ 1
            column = @view A[2:7, 2]
            @test collect(column .+ 1) == ref[2:7, 2] .+ 1
            @test collect(V .+ column) == ref[2:7, 2:7] .+ ref[2:7, 2]
            row = @view A[2, 2:7]
            @test collect(row .+ 1) == ref[2, 2:7] .+ 1
            scalar_view = @view A[2, 3]
            @test collect(V .+ scalar_view) == ref[2:7, 2:7] .+ ref[2, 3]
            @test Dagger.allowscalar(() -> scalar_view .+ 1) == ref[2, 3] + 1
            @test_throws ArgumentError scalar_view .+ 1
            @test collect(A) == ref
        end
    end

    @testset "In-place" begin
        A = distribute(ones(10, 10), Blocks(5, 5))
        B = distribute(ones(10, 10), Blocks(5, 5))

        # Simple in-place update
        A .+= B
        @test collect(A) == fill(2.0, 10, 10)

        # In-place with scalar
        A .*= 2.0
        @test collect(A) == fill(4.0, 10, 10)

        # In-place with mixed dimensions
        v = distribute(ones(10), Blocks(5))
        A .+= v
        @test collect(A) == fill(5.0, 10, 10)

        # In-place assignment to pre-allocated array
        C = distribute(zeros(10, 10), Blocks(5, 5))
        C .= A .+ B
        @test collect(C) == fill(6.0, 10, 10)
    end

    @testset "Complex Broadcast" begin
        A = distribute(rand(10, 10), Blocks(5, 5))
        B = distribute(rand(10, 10), Blocks(5, 5))
        f(x, y) = x^2 + y^2

        C = f.(A, B)
        @test collect(C) ≈ (collect(A).^2 .+ collect(B).^2)

        dest = distribute(zeros(10, 10), Blocks(5, 5))
        dest .= f.(A, B)
        @test collect(dest) ≈ (collect(A).^2 .+ collect(B).^2)
    end
end

Dagger.allowscalar!(true)