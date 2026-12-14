@testset "$T" for T in (Float64, ComplexF64)
    tol = 1e-10

    for i_block_scale in (1.0, 0.5), j_block_scale in (1.0,)
        N = 128
        bs_i = round(Int, N*i_block_scale)
        bs_j = round(Int, N*j_block_scale)

        # LU decomposition — DMatrix RHS
        A = rand(T, N, N)
        B = rand(T, N, N)
        DA = DArray(A, Blocks(bs_i, bs_j))
        DB = DArray(B, Blocks(bs_i, bs_j))

        lu_A = lu(A, RowMaximum())
        lu_DA = lu(DA, RowMaximum())
        LinearAlgebra.ldiv!(lu_A, B)
        LinearAlgebra.ldiv!(lu_DA, DB)
        @test collect(DB) ≈ B

        # LU decomposition — DVector RHS
        A = rand(T, N, N)
        b = rand(T, N)
        b_ref = copy(b)
        DA = DArray(A, Blocks(bs_i, bs_j))
        Db = DArray(b, Blocks(bs_i))

        lu_A = lu(A, RowMaximum())
        lu_DA = lu(DA, RowMaximum())
        LinearAlgebra.ldiv!(lu_A, b_ref)
        LinearAlgebra.ldiv!(lu_DA, Db)
        @test collect(Db) ≈ b_ref rtol=tol

        # LU decomposition — plain Vector RHS
        A = rand(T, N, N)
        b = rand(T, N)
        b_ref = copy(b)
        DA = DArray(A, Blocks(bs_i, bs_j))

        lu_A = lu(A, RowMaximum())
        lu_DA = lu(DA, RowMaximum())
        LinearAlgebra.ldiv!(lu_A, b_ref)
        LinearAlgebra.ldiv!(lu_DA, b)
        @test b ≈ b_ref rtol=tol

        # Cholesky decomposition — DMatrix RHS
        A = rand(T, N, N)
        A = A'A + I
        B = rand(T, N, N)
        DA = DArray(A, Blocks(bs_i, bs_j))
        DB = DArray(B, Blocks(bs_i, bs_j))

        chol_A = cholesky(A)
        chol_DA = cholesky(DA)
        LinearAlgebra.ldiv!(chol_A, B)
        LinearAlgebra.ldiv!(chol_DA, DB)
        @test collect(DB) ≈ B

        # Cholesky decomposition — DVector RHS
        A = rand(T, N, N)
        A = A'A + I
        b = rand(T, N)
        b_ref = copy(b)
        DA = DArray(A, Blocks(bs_i, bs_j))
        Db = DArray(b, Blocks(bs_i))

        chol_A = cholesky(A)
        chol_DA = cholesky(DA)
        LinearAlgebra.ldiv!(chol_A, b_ref)
        LinearAlgebra.ldiv!(chol_DA, Db)
        @test collect(Db) ≈ b_ref rtol=tol

        # `\` must keep the result distributed. `\` routes through
        # `LinearAlgebra.ldiv`, which stages the right-hand side into a buffer
        # from `LinearAlgebra._zeros`; when Dagger's `_zeros` methods do not
        # match, that buffer is a dense `Array`, so `\` silently returns one
        # and the distribution is lost. Every other test in this file calls
        # `ldiv!` directly and so never reaches that path -- which is why
        # JuliaLang/LinearAlgebra.jl#1746, changing `_zeros`' third argument
        # from the factorization's width to the factorization itself, went
        # unnoticed here until the allocations testsuite tripped over it.
        A = rand(T, N, N); A = A'A + I
        B = rand(T, N, N)
        b = rand(T, N)

        x = cholesky(DArray(A, Blocks(bs_i, bs_j))) \ DArray(b, Blocks(bs_i))
        @test x isa DVector{T}
        @test (wait(x); true)
        @test collect(x) ≈ A \ b rtol=tol

        X = cholesky(DArray(A, Blocks(bs_i, bs_j))) \ DArray(B, Blocks(bs_i, bs_j))
        @test X isa DMatrix{T}
        @test collect(X) ≈ A \ B rtol=tol

        y = lu(DArray(A, Blocks(bs_i, bs_j)), RowMaximum()) \ DArray(b, Blocks(bs_i))
        @test y isa DVector{T}
        @test collect(y) ≈ A \ b rtol=tol
    end
end

@testset "Factorization solves retain distributed RHS storage" begin
    A = Matrix{Float64}(I, 8, 8) + fill(0.1, 8, 8)
    for b in (collect(1.0:8.0), reshape(collect(1.0:16.0), 8, 2))
        Db = distribute(b, b isa AbstractVector ? Blocks(3) : Blocks(3, 1))
        for F in (cholesky(distribute(A, Blocks(4, 4))),
                  lu(distribute(A, Blocks(4, 4))))
            x = F \ Db
            @test x isa Dagger.DArray
            @test collect(x) ≈ A \ b
            @test collect(Db) == b
            # Exercise both allocation protocols even on older Julia.
            dest = LinearAlgebra._zeros(Float64, Db, F)
            @test dest isa Dagger.DArray
            @test size(dest) == size(b)
            @test iszero(sum(dest))
        end
    end
end

@testset "inv ($T)" for T in (Float64, ComplexF64)
    A = rand(T, 64, 64)
    for M in (A + 64I, A + A' + 64I, triu(A) + 64I, tril(A) + 64I, Matrix(Diagonal(A)) + I)
        DM = DArray(M, Blocks(16, 16))
        @test collect(inv(DM)) ≈ inv(M)
    end
end

# `ldiv!` returns its solved argument, and `\` on a triangular wrapper is
# `ldiv!` on a copy, so a solve that wrote the right values but returned the
# wrong thing (`nothing`) made `UpperTriangular(DA) \ DB` return `nothing`.
# The 4 x 4 block layout of `DA` against the 3 x 3 layout of `DB` exercises
# the re-blocking path, and the matching layouts exercise the direct path.
@testset "ldiv! returns its solved argument" begin
    n = 12
    A = rand(n, n) + n * I
    B = rand(n, 3)
    b = rand(n)
    for (partA, partB, partb) in ((Blocks(4, 4), Blocks(4, 4), Blocks(4)),
                                  (Blocks(4, 4), Blocks(3, 3), Blocks(3)))
        DA = distribute(A, partA)
        for W in (UpperTriangular, LowerTriangular,
                  UnitUpperTriangular, UnitLowerTriangular)
            for (X, part) in ((B, partB), (b, partb))
                ref = W(A) \ X
                DX = distribute(X, part)
                x = W(DA) \ DX
                @test x isa Dagger.DArray
                @test collect(x) ≈ ref
                @test collect(DX) == X

                DY = distribute(X, part)
                @test LinearAlgebra.ldiv!(W(DA), DY) === DY
                @test collect(DY) ≈ ref

                C = distribute(zero(X), part)
                @test LinearAlgebra.ldiv!(C, W(DA), DX) === C
                @test collect(C) ≈ ref
            end
        end

        # Factorization and plain-matrix forms.
        for (X, part) in ((B, partB), (b, partb))
            ref = A \ X
            for F in (lu(DA), qr(DA), cholesky(distribute(A'A, partA)))
                ref_F = F isa Cholesky ? (A'A) \ X : ref
                DY = distribute(X, part)
                @test LinearAlgebra.ldiv!(F, DY) === DY
                @test collect(DY) ≈ ref_F
            end
            DY = distribute(X, part)
            @test LinearAlgebra.ldiv!(DA, DY) === DY
            @test collect(DY) ≈ ref
            C = distribute(zero(X), part)
            @test LinearAlgebra.ldiv!(C, DA, distribute(X, part)) === C
            @test collect(C) ≈ ref
        end
    end
end

# A plain `Array` right-hand side takes another path through the same
# methods: it is wrapped in a `view` with a DArray layout, re-blocked when
# that layout differs from the square tiles the solve uses, and copied back.
# `ldiv!` must still return the caller's `Array`, holding the solution.
# The 4 x 2 tiles force the matrix right-hand side to be re-blocked to 2 x 2
# (the vector one is laid out by `AutoBlocks`, so whether it is re-blocked
# depends on the processor count).
@testset "ldiv! returns a plain Array right-hand side" begin
    n = 12
    A = rand(n, n) + n * I
    B = rand(n, 3)
    b = rand(n)
    for partA in (Blocks(4, 4), Blocks(2, 2), Blocks(4, 2))
        DA = distribute(A, partA)
        for W in (UpperTriangular, LowerTriangular,
                  UnitUpperTriangular, UnitLowerTriangular)
            for X in (B, b)
                Y = copy(X)
                @test LinearAlgebra.ldiv!(W(DA), Y) === Y
                @test Y ≈ W(A) \ X
            end
        end
        F = lu(DA)
        for X in (B, b)
            Y = copy(X)
            @test LinearAlgebra.ldiv!(F, Y) === Y
            @test Y ≈ A \ X
        end
    end
end
