@testset "$T" for T in (Float32, Float64, ComplexF32, ComplexF64)
    D = rand(Blocks(4, 4), T, 32, 32)
    if !(T <: Complex)
        @test !issymmetric(D)
    end
    @test !ishermitian(D)

    A = rand(T, 128, 128)
    A = A * A'
    A[diagind(A)] .+= size(A, 1)
    B = copy(A)
    DA = view(A, Blocks(32, 32))
    if !(T <: Complex)
        @test issymmetric(DA)
    end
    @test ishermitian(DA)

    # Out-of-place
    chol_A = cholesky(A)
    chol_DA = cholesky(DA)
    @test chol_DA isa Cholesky
    @test chol_A.L ≈ chol_DA.L
    @test chol_A.U ≈ chol_DA.U
    # Check that cholesky did not modify A or DA
    @test A ≈ DA ≈ B

    # In-place
    A_copy = copy(A)
    chol_A = cholesky!(A_copy)
    chol_DA = cholesky!(DA)
    @test chol_DA isa Cholesky
    @test chol_A.L ≈ chol_DA.L
    @test chol_A.U ≈ chol_DA.U
    # Check that changes propagated to A
    @test UpperTriangular(collect(DA)) ≈ UpperTriangular(collect(A))

    # Non-PosDef matrix
    A = rand(T, 128, 128)
    A = A * A'
    A[diagind(A)] .+= size(A, 1)
    A[1, 1] = -100
    DA = view(A, Blocks(32, 32))
    if !(T <: Complex)
        @test issymmetric(DA)
    end
    @test ishermitian(DA)
    # The first leading minor fails, inside the first tile, so the tile-local
    # info Dagger reports is LAPACK's too.
    ref_info = cholesky(A; check=false).info
    @test ref_info == 1
    @test_throws PosDefException cholesky(DA)
    @test cholesky(DA; check=false).info == ref_info
    # The failing potrf! writes its status in its own memory space, which never
    # reaches the caller's when it runs on another worker; the status must come
    # from the PosDefException instead.
    if length(procs()) > 1
        Dagger.with_options(; scope=Dagger.scope(workers=workers())) do
            @test_throws PosDefException cholesky(DA)
            for W in (UpperTriangular, LowerTriangular)
                _, info = LinearAlgebra._chol!(copy(DA), W)
                @test info == ref_info
            end
        end
    end
end

@testset "Mixed precision Cholesky updates" begin
    for T in (Float32, Float64), Uplo in (LowerTriangular, UpperTriangular), n in (4, 5)
        G = reshape(T.(1:n^2), n, n) ./ T(n^2)
        A = G * G' + T(n) * I
        DA = distribute(A, Blocks(2, 2))
        precisions = fill(T, size(DA.chunks))
        factor, info = Dagger.MixedPrecisionChol!(DA, Uplo, precisions)
        @test info == 0
        F = Uplo(collect(parent(factor)))
        @test Uplo === LowerTriangular ? F * F' ≈ A : F' * F ≈ A
    end
end

@testset "Mixed Cholesky preserves factorization failure status" begin
    for Uplo in (LowerTriangular, UpperTriangular)
        DA = Dagger.distribute(-Matrix{Float64}(I,4,4), Dagger.Blocks(2,2))
        factor, info = Dagger.MixedPrecisionChol!(DA,Uplo,fill(Float64,size(DA.chunks)))
        @test info == 1
        @test factor isa Uplo
    end
end

@testset "Selected real and complex Cholesky precisions" begin
    for T in (Float32,Float64,ComplexF32,ComplexF64), Uplo in (LowerTriangular,UpperTriangular), n in (4,5)
        R = real(T)
        G = reshape(T.(1:n^2),n,n) ./ R(n^2)
        T <: Complex && (G .+= im .* reverse(G;dims=1))
        A = G*G' + R(n)*I
        low = T <: Complex ? (R === Float32 ? Complex{Float16} : ComplexF32) : (T === Float32 ? Float16 : Float32)
        for P in (T,low)
            DA = Dagger.distribute(A,Dagger.Blocks(2,2))
            factor,info=Dagger.MixedPrecisionChol!(DA,Uplo,fill(P,size(DA.chunks)))
            @test info == 0
            F=Uplo(collect(parent(factor)))
            reconstructed=Uplo === LowerTriangular ? F*F' : F'*F
            @test isapprox(reconstructed,A;rtol=max(sqrt(eps(real(T))), 5eps(real(P))))
        end
    end
end

@testset "Adaptive precision matrix construction" begin
    for T in (Float32,Float64), wrap in (identity,LowerTriangular,UpperTriangular)
        A = Matrix{T}(I,4,4) .+ T(0.01)
        DA = Dagger.distribute(A,Dagger.Blocks(2,2))
        tol = wrap === UpperTriangular ? 0.01 : T(0.01)
        MP = Dagger.adapt_precision(wrap(DA),tol)
        @test size(MP) == size(DA.chunks)
        @test all(MP[i,j] === (wrap === identity && i == j ? T : Float16)
                  for i in 1:2, j in 1:2
                  if wrap === identity || (wrap === LowerTriangular ? i>=j : i<=j))
        if wrap !== identity
            factor,info = Dagger.MixedPrecisionChol!(DA,wrap,MP)
            @test info == 0
            F = wrap(collect(factor))
            @test (wrap === LowerTriangular ? F*F' : F'*F) ≈ A rtol=0.01
        end
    end
end

@testset "Complex adaptive precision preserves component types" begin
    for T in (ComplexF32,ComplexF64), wrap in (identity,LowerTriangular,UpperTriangular), tol in (0.01f0,0.01)
        G = Matrix{T}(I,4,4) .+ reshape(T.(1:16),4,4).*T(0.001+0.002im)
        A = G*G'
        DA = Dagger.distribute(A,Dagger.Blocks(2,2))
        MP = Dagger.adapt_precision(wrap(DA),tol)
        @test size(MP) == size(DA.chunks)
        @test all(MP[i,j] === (wrap === identity && i == j ? T : Complex{Float16})
                  for i in 1:2, j in 1:2
                  if wrap === identity || (wrap === LowerTriangular ? i>=j : i<=j))
        if wrap !== identity
            factor,info = Dagger.MixedPrecisionChol!(DA,wrap,MP)
            @test info == 0
            F = wrap(collect(factor))
            @test (wrap === LowerTriangular ? F*F' : F'*F) ≈ A rtol=0.01
        end
    end
end
