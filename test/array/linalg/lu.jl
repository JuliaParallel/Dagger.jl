@testset "$T with $pivot" for T in (Float32, Float64, ComplexF32, ComplexF64), pivot in (NoPivot(), RowMaximum())
    A = rand(T, 128, 128)
    B = copy(A)
    DA = view(A, Blocks(64, 64))

    # Out-of-place
    lu_A = lu(A, pivot)
    lu_DA = lu(DA, pivot)
    @test lu_DA isa LU{T,DMatrix{T},DVector{Int}}
    if !(T in (Float32, ComplexF32) && pivot == NoPivot()) # FIXME: NoPivot is unstable for FP32
        @test lu_A.L ≈ lu_DA.L
        @test lu_A.U ≈ lu_DA.U
    end
    @test lu_A.P ≈ lu_DA.P
    @test lu_A.p ≈ lu_DA.p
    # Check that lu did not modify A or DA
    @test A ≈ DA ≈ B

    # In-place
    A_copy = copy(A)
    lu_A = lu!(A_copy, pivot)
    lu_DA = lu!(DA, pivot)
    @test lu_DA isa LU{T,DMatrix{T},DVector{Int}}
    if !(T in (Float32, ComplexF32) && pivot == NoPivot()) # FIXME: NoPivot is unstable for FP32
        @test lu_A.L ≈ lu_DA.L
        @test lu_A.U ≈ lu_DA.U
    end
    @test lu_A.P ≈ lu_DA.P
    @test lu_A.p ≈ lu_DA.p
    # Check that changes propagated to A
    @test DA ≈ A
    @test !(B ≈ A)

    # Non-square block sizes
    @test lu(rand(Blocks(64, 32), T, 128, 128), pivot) isa LU{T,DMatrix{T},DVector{Int}}
    @test lu!(rand(Blocks(64, 32), T, 128, 128), pivot) isa LU{T,DMatrix{T},DVector{Int}}

    # Singular Values
    @test_throws LinearAlgebra.SingularException lu(ones(Blocks(64,64), T, 128, 128)) # FIXME: NoPivot needs to handle info
end
@testset "Later-panel pivot singularity" begin
    for T in (Float32, Float64, ComplexF32, ComplexF64)
        ipiv = zeros(Int, 1)
        info = Ref(0)
        Dagger.update_ipiv!(ipiv, info, [1, 1], T[0, 2], 2, 2, 1)
        @test info[] == 0
        @test ipiv[1] == 3
        info[] = 0
        Dagger.update_ipiv!(ipiv, info, [1, 1], T[2, 0], 2, 2, 1)
        @test info[] == 3
        @test ipiv[1] == 3
    end
end

@testset "Non-square tile LU preserves in-place storage" begin
    for T in (Float32,Float64,ComplexF32,ComplexF64), pivot in (NoPivot(),RowMaximum())
        input=T[4 2 1 0;2 5 1 1;1 1 6 2;0 1 2 7]
        A=DArray(copy(input),Blocks(2,4));wait(A)
        result=lu!(A,pivot;check=false)
        wait(result.factors);wait(A)
        reference=lu!(copy(input),pivot;check=false)
        @test collect(A)≈reference.factors
        @test result.factors===A
        @test collect(result.L)*collect(result.U)≈input[collect(result.p),:]
    end
end

@testset "Small nonzero pivots remain nonsingular" begin
    for T in (Float32,Float64,ComplexF32,ComplexF64)
        for value in (T(eps(real(T))/100), zero(T))
            ipiv=zeros(Int,1);info=Ref(0)
            Dagger.update_ipiv!(ipiv,info,[1],T[value],1,2,1)
            @test info[] == (iszero(value) ? 1 : 0)
            @test ipiv[1] == 1
        end
    end
end

@testset "LU compatibility and singularity checks" begin
    @test Dagger._lu_check_success(0,false) === nothing
    @test Dagger._lu_check_success(1,true) === nothing
    @test_throws LinearAlgebra.SingularException Dagger._lu_check_success(1,false)
    @test_throws LinearAlgebra.ZeroPivotException Dagger._lu_check_success(-1,true)
    for T in (Float32,Float64,ComplexF32,ComplexF64), pivot in (NoPivot(),RowMaximum())
        input=T[4 2;1 3]
        result=Dagger._lu_generic_lufact!(copy(input),pivot)
        @test result.L*result.U ≈ input[result.p,:]
        @test_throws ArgumentError Dagger._lu_generic_lufact!(fill(T(Inf),2,2),pivot;allowsingular=true)
        singular=T[1 0;0 0]
        @test Dagger._lu_generic_lufact!(copy(singular),pivot;check=false).info != 0
        if pivot isa NoPivot
            @test_throws LinearAlgebra.ZeroPivotException Dagger._lu_generic_lufact!(copy(singular),pivot;allowsingular=true)
        else
            @test_throws LinearAlgebra.SingularException Dagger._lu_generic_lufact!(copy(singular),pivot)
            @test Dagger._lu_generic_lufact!(copy(singular),pivot;allowsingular=true).info > 0
        end
    end
end

@testset "LU info retains the first global zero column" begin
    for T in (Float32,Float64,ComplexF32,ComplexF64)
        for (k,p,initial,expected) in ((1,1,0,1),(1,2,0,2),(2,1,0,3),(2,2,0,4),(2,1,1,1))
            info=Ref(initial);ipiv=zeros(Int,2)
            Dagger.update_ipiv!(ipiv,info,ones(Int,k),zeros(T,k),k,2,p)
            @test info[]==expected
        end
    end
end
