function test_herk_coefficients()
    @testset "HERK real coefficients $T $uplo $trans" for T in (ComplexF32, ComplexF64), uplo in ('U', 'L'), trans in ('N', 'C')
        R = real(T)
        A = reshape(T.(1:12), 3, 4) / R(10) .+ T(im) / R(7)
        n = size(A, trans == 'N' ? 1 : 2)
        C = reshape(T.(1:n*n), n, n) / R(5) .+ T(im) / R(3)
        expected = copy(C)
        alpha, beta = R(0.75), R(-0.25)
        BLAS.herk!(uplo, trans, alpha, A, beta, expected)
        actual = fetch(Dagger.@spawn BLAS.herk!(uplo, trans, alpha, A, beta, C))
        # Compare the whole result: the unselected triangle must stay intact,
        # and the selected diagonal's imaginary part is cleared by HERK.
        @test Array(actual) ≈ expected
    end
end

function test_cholesky(AT)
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
        device_A = AT(A)
        DA = view(device_A, Blocks(32, 32))
        if !(T <: Complex)
            @test issymmetric(DA)
        end
        @test ishermitian(DA)
    
        # Out-of-place
        chol_A = cholesky(A)
        chol_DA = cholesky(DA)
        @test chol_DA isa Cholesky
        @test chol_A.L ≈ collect(chol_DA.L)
        @test chol_A.U ≈ collect(chol_DA.U)
        # Check that cholesky did not modify A or DA
        @test A ≈ DA ≈ B
    
        # In-place
        A_copy = copy(A)
        chol_A = cholesky!(A_copy)
        chol_DA = cholesky!(DA)
        @test chol_DA isa Cholesky
        @test chol_A.L ≈ collect(chol_DA.L)
        @test chol_A.U ≈ collect(chol_DA.U)
        # Check that changes propagated to A
        @test UpperTriangular(collect(DA)) ≈ UpperTriangular(Array(device_A))
    
        # Non-PosDef matrix
        A = rand(T, 128, 128)
        A = A * A'
        A[diagind(A)] .+= size(A, 1)
        A[1, 1] = -100
        device_A = AT(A)
        DA = view(device_A, Blocks(32, 32))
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
end

for (kind, AT, scope) in ALL_SCOPES
    kind in (:oneAPI, :Metal, :OpenCL) && continue
    @testset "$kind" begin
        Dagger.with_options(;scope) do
            test_herk_coefficients()
            test_cholesky(AT)
        end
    end
end
