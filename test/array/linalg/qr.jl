@testset "Trapezoidal scalar bounds" begin
    for wrap in (LowerTrapezoidal, UpperTrapezoidal, UnitLowerTrapezoidal, UnitUpperTrapezoidal)
        data = reshape(collect(1.0:6.0), 2, 3)
        wrapped = wrap(data)
        for (i, j) in ((0, 1), (1, 0), (3, 1), (1, 4), (3, 4), (0, 0))
            @test_throws BoundsError wrapped[i, j]
        end
    end
end

@testset "Triangular and trapezoidal allocation constructors" begin
    p = Blocks(2, 2)
    for wrap in (LowerTriangular, UpperTriangular, LowerTrapezoidal, UpperTrapezoidal)
        expected = Matrix(wrap(ones(4, 4)))
        @test collect(wrap(ones, p, 4, 4)) == expected
        @test collect(wrap(ones, p, (4, 4))) == expected
        @test collect(wrap(ones, p, Int, 4, 4)) == expected
        @test collect(wrap(ones, p, Int, (4, 4))) == expected
        @test eltype(wrap(undef, p, 4, 4)) == Float64
        @test eltype(wrap(undef, p, Int, (4, 4))) == Int
    end
end

@testset "Right-side Q application to rectangular tile grids" begin
    for T in (Float64, ComplexF64)
        original = rand(T, 8, 8)
        factors = qr!(distribute(original, Blocks(4, 4)))
        reference = collect(factors.Q)
        for rows in (4, 12), trans in ('N', T <: Complex ? 'C' : 'T')
            input = rand(T, rows, 8)
            destination = distribute(input, Blocks(4, 4))
            @test pormqr!('R', trans, factors.factors, factors.T, destination) === destination
            expected = input * (trans == 'N' ? reference : reference')
            @test collect(destination) ≈ expected
        end
    end
end

 @testset "Tile QR:  $T" for T in (Float32, Float64, ComplexF32, ComplexF64)
     ## Square matrices
     A = rand(T, 128, 128)
     Q, R = qr(A)
     DA = distribute(A, Blocks(32,32))
     DQ, DR = qr!(DA)
     @test abs.(DQ) ≈ abs.(Q)
     @test abs.(DR) ≈ abs.(R)
     @test DQ * DR ≈ A
     @test DQ' * DQ ≈ I
     @test I * abs.(DQ) ≈ abs.(Q)
     @test I * abs.(DQ') ≈ abs.(Q')
     
     ## Rectangular matrices (block and element wise)
     # Tall Element and Block
     A = rand(T, 128, 64)
     Q, R = qr(A)
     DA = distribute(A, Blocks(32,32))
     DQ, DR = qr!(DA)
     @test abs.(DR) ≈ abs.(R)
     @test DQ * DR ≈ A
     @test DQ' * DQ ≈ I
     @test I * DQ ≈ collect(DQ)
     @test I * DQ' ≈ collect(DQ')
 
     # Wide Element and Block
     A = rand(T, 64, 128)
     Q, R = qr(A)
     DA = distribute(A, Blocks(16,16))
     DQ, DR = qr!(DA)
     @test abs.(DR) ≈ abs.(R)
     @test DQ * DR ≈ A
     @test DQ' * DQ ≈ I
     @test I * DQ ≈ collect(DQ)
     @test I * DQ' ≈ collect(DQ')
end
