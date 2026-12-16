include("matvec_defs.jl")
@testset "Dense matvec backend dispatch" begin
    test_dense_matvec()
end

@testset "With/Without Transpose" begin
    X = rand(40, 40)
    tol = 1e-12
    X1 = distribute(X, Blocks(10, 20))
    X2 = X1'*X1
    X3 = X1*X1'
    X4 = X1*X1
    @test norm(collect(X2) - (X' * X)) < tol
    @test norm(collect(X3) - (X * X')) < tol
    @test norm(collect(X4) - (X * X)) < tol
end

# `A === B` products with one side (conjugate-)transposed reach `syrk_dagger!`
# when it computes the requested product, and `gemm_dagger!` otherwise.
@testset "A * op(A) (syrk path)" begin
    # Which products the symmetric kernel may compute
    @test Dagger._syrk_applies(Float64, 'N', 'T', 1, 0)
    @test Dagger._syrk_applies(Float64, 'C', 'N', 2.0, 0.0)
    @test Dagger._syrk_applies(ComplexF64, 'N', 'C', 1, 0)
    @test Dagger._syrk_applies(ComplexF64, 'C', 'N', 2.0 + 0im, 0)
    @test !Dagger._syrk_applies(ComplexF64, 'N', 'T', 1, 0)
    @test !Dagger._syrk_applies(ComplexF64, 'T', 'N', 1, 0)
    @test !Dagger._syrk_applies(ComplexF64, 'N', 'C', 2im, 0)
    @test !Dagger._syrk_applies(Float64, 'T', 'N', 1, 1)
    @test !Dagger._syrk_applies(ComplexF64, 'C', 'N', 1, 0.5)

    # Tall and wide, with and without partial edge tiles
    sizes = [(96, 64), (64, 96), (100, 70), (70, 100)]
    # (name, sides of the product for a given matrix)
    prods = [
        ("A*A'", X -> (X, X')),
        ("A'*A", X -> (X', X)),
        ("A*transpose(A)", X -> (X, transpose(X))),
        ("transpose(A)*A", X -> (transpose(X), X)),
    ]
    @testset "T=$T" for T in (Float32, Float64, ComplexF64)
        @testset "size=$sz" for sz in sizes
            A = rand(T, sz...)
            DA = distribute(A, Blocks(32, 32))

            # The kernel itself, for both shapes of a non-square A
            DC = zeros(Blocks(32, 32), T, sz[1], sz[1])
            Dagger.syrk_dagger!(DC, 'N', DA, one(T), zero(T))
            @test collect(DC) ≈ A * A'
            DC = zeros(Blocks(32, 32), T, sz[2], sz[2])
            Dagger.syrk_dagger!(DC, T <: Complex ? 'C' : 'T', DA, one(T), zero(T))
            @test collect(DC) ≈ A' * A

            alphabetas = Any[(one(T), zero(T)), (T(2), zero(T)), (T(2), T(3))]
            if T <: Complex
                append!(alphabetas, [(2im, 0), (1 + 2im, 0.5 - 1im), (2, 0.5im)])
            end
            @testset "$name" for (name, sides) in prods
                L, R = sides(A)
                DL, DR = sides(DA)
                @test collect(DL * DR) ≈ L * R

                n = size(L, 1)
                C0 = rand(T, n, n)  # Not symmetric
                @testset "mul!(C, ..., $alpha, $beta)" for (alpha, beta) in alphabetas
                    DC = distribute(C0, Blocks(32, 32))
                    mul!(DC, DL, DR, alpha, beta)
                    @test collect(DC) ≈ mul!(copy(C0), L, R, alpha, beta)
                end
            end
        end
    end
end

@testset "Powers" begin
    x = rand(Blocks(4,4), 16, 16)
    @test collect(x^1) == collect(x)
    @test collect(x^2) == collect(x*x)
    @test collect(x^3) == collect(x*x*x)
end

function test_gemm!(T, szA, szB, partA, partB)
    @assert szA[1] == szB[2]
    szC = (szA[1], szA[1])
    @assert partA.blocksize[1] == partB.blocksize[2]
    partC = Blocks(partA.blocksize[1], partB.blocksize[2])

    A = rand(T, szA...)
    B = rand(T, szB...)

    DA = distribute(A, partA)
    DB = distribute(B, partB)

    SA = sprand(T, szA..., 0.1)
    SB = sprand(T, szB..., 0.1)

    DSA = distribute(SA, partA)
    DSB = distribute(SB, partB)

    ## Out-of-place gemm
    # No transA, No transB
    # Dense
    DC = DA * DB
    C = A * B
    @test collect(DC) ≈ C
    # Sparse
    DSC = DSA * DSB
    SC = SA * SB
    @test collect(DSC) ≈ SC

    if szA == szB
        # No transA, transB
        # Dense
        DC = DA * DB'
        C = A * B'
        @test collect(DC) ≈ C
        # Sparse
        DSC = DSA * DSB'
        SC = SA * SB'
        @test collect(DSC) ≈ SC

        # transA, No transB
        # Dense
        DC = DA' * DB
        C = A' * B
        @test collect(DC) ≈ C
        # Sparse
        DSC = DSA' * DSB
        SC = SA' * SB
        @test collect(DSC) ≈ SC
    end

    # transA, transB
    # Dense
    DC = DA' * DB'
    C = A' * B'
    @test collect(DC) ≈ C
    #= Sparse
    DSC = DSA' * DSB'
    SC = SA' * SB'
    @test collect(DSC) ≈ SC
    =#

    ## In-place gemm
    # No transA, No transB
    # Dense
    C = zeros(T, szC...)
    DC = distribute(C, partC)
    mul!(C, A, B)
    mul!(DC, DA, DB)
    @test collect(DC) ≈ C
    #= Sparse
    SC = zeros(T, szC...)
    DSC = distribute(SC, partC)
    mul!(SC, SA, SB)
    mul!(DSC, DSA, DSB)
    @test collect(DSC) ≈ SC
    =#

    if szA == szB
        # No transA, transB
        C = zeros(T, szC...)
        DC = distribute(C, partC)
        mul!(C, A, B')
        mul!(DC, DA, DB')
        @test collect(DC) ≈ C

        # transA, No transB
        C = zeros(T, szC...)
        DC = distribute(C, partC)
        mul!(C, A', B)
        mul!(DC, DA', DB)
        @test collect(DC) ≈ C
    end

    # transA, transB
    C = zeros(T, szA[2], szA[2])
    DC = distribute(C, partC)
    mul!(C, A', B')
    mul!(DC, DA', DB')
    collect(DC) ≈ C

    if szA == szB
        ## Out-of-place syrk
        # No trans, trans
        DC = DA * DA'
        C = A * A'
        @test collect(DC) ≈ C

        # trans, No trans
        DC = DA' * DA
        C = A' * A
        @test collect(DC) ≈ C

        ## In-place syrk
        # No trans, trans
        C = zeros(T, szC...)
        DC = distribute(C, partC)
        mul!(C, A, A')
        mul!(DC, DA, DA')
        @test collect(DC) ≈ C

        # trans, No trans
        C = zeros(T, szC...)
        DC = distribute(C, partC)
        mul!(C, A', A)
        mul!(DC, DA', DA)
        @test collect(DC) ≈ C
    end
end

_sizes_to_test = [
    (4, 4),
    (12, 12),
]
size_sets_to_test = map(_sizes_to_test) do sz
    rows, cols = sz
    return [
        (rows, cols) => (cols, rows),
        (rows ÷ 2, cols) => (cols, rows ÷ 2),
        (rows, cols ÷ 2) => (cols ÷ 2, rows),
    ]
end
sizes_to_test = vcat(size_sets_to_test...)
part_sets_to_test = map(_sizes_to_test) do sz
    rows, cols = sz
    return [
        Blocks(rows, cols) => Blocks(cols, rows),
        Blocks(rows ÷ 2, cols) => Blocks(cols, rows ÷ 2),
        Blocks(rows, cols ÷ 2) => Blocks(cols ÷ 2, rows),
    ]
end
parts_to_test = vcat(part_sets_to_test...)
@testset "GEMM" begin
    @testset "Size=$szA*$szB" for (szA, szB) in sizes_to_test
        @testset "Partitioning=$partA*$partB" for (partA,partB) in parts_to_test
            @testset "T=$T" for T in (Float64, ComplexF64)
                test_gemm!(T, szA, szB, partA, partB)
            end
        end
    end
end

function test_gemv!(T, szA, szB, partA, partB)
    @assert szA[2] == szB[1]
    szC = (szA[1],)
    @assert partA.blocksize[2] == partB.blocksize[1]
    partC = Blocks(partA.blocksize[1],)

    A = rand(T, szA...)
    B = rand(T, szB...)

    DA = distribute(A, partA)
    DB = distribute(B, partB)

    ## Out-of-place gemm
    # No transA
    DC = DA * DB
    C = A * B
    @test collect(DC) ≈ C

    if szA[1] == szB[1]
        # transA (square / matching inner dim for A')
        DC = DA' * DB
        C = A' * B
        @test collect(DC) ≈ C
    end

    # Tall/wide A': b matches A's row count, result matches A's column count
    if szA[1] != szA[2]
        B2 = rand(T, szA[1])
        DB2 = distribute(B2, Blocks(partA.blocksize[1]))
        DC2 = DA' * DB2
        C2 = A' * B2
        @test collect(DC2) ≈ C2
    end

    ## In-place gemm
    # No transA
    C = zeros(T, szC...)
    DC = distribute(C, partC)
    mul!(C, A, B)
    mul!(DC, DA, DB)
    @test collect(DC) ≈ C

    if szA[1] == szB[1]
        # transA
        C = zeros(T, szC...)
        DC = distribute(C, partC)
        mul!(C, A', B)
        mul!(DC, DA', DB)
        @test collect(DC) ≈ C
    end
end

_sizes_to_test = [
    (4, 4),
    (12, 12),
]
size_sets_to_test = map(_sizes_to_test) do sz
    rows, cols = sz
    return [
        (rows, cols) => (cols,),
        (rows, cols ÷ 2) => (cols ÷ 2,),
    ]
end
sizes_to_test = vcat(size_sets_to_test...)
part_sets_to_test = map(_sizes_to_test) do sz
    rows, cols = sz
    return [
        Blocks(rows, cols) => Blocks(cols,),
        Blocks(rows, cols ÷ 2) => Blocks(cols ÷ 2,),
    ]
end
parts_to_test = vcat(part_sets_to_test...)
@testset "GEMV" begin
    @testset "Size=$szA*$szB" for (szA, szB) in sizes_to_test
        @testset "Partitioning=$partA*$partB" for (partA,partB) in parts_to_test
            @testset "T=$T" for T in (Float64, ComplexF64)
                test_gemv!(T, szA, szB, partA, partB)
            end
        end
    end
end
