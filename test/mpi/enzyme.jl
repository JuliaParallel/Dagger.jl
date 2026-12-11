# Enzyme autodiff under MPI (uniform execution).
#
# Every rank runs this script. `value_and_gradient` must make the same
# decisions, in the same order, on every rank (it spawns snapshot and reverse
# tasks, whose tags must agree), so uniformity checks are on.
#
# Run (CI: the enzyme-mpi job): julia --project=<test/mpi/env + Enzyme + DifferentiationInterface>
#          test/mpi/run.jl 2 2 test/mpi/enzyme.jl

using Dagger, MPI, LinearAlgebra, Random, Test
using Dagger: In, Out, InOut
using Enzyme, DifferentiationInterface

Dagger.accelerate!(:mpi)
Dagger.check_uniformity!(true)

# Central finite differences of the dense reference (computed identically on
# every rank).
function fd_grad(f, A; h=1e-6)
    g = zeros(size(A))
    for i in eachindex(A)
        Ap = copy(A); Ap[i] += h
        Am = copy(A); Am[i] -= h
        g[i] = (f(Ap) - f(Am)) / (2h)
    end
    return g
end
function grad_matches_fd(fdag, fref, A, blocks; rtol=1e-3, atol=1e-6)
    _, g = value_and_gradient(fdag, AutoEnzyme(), DArray(A, blocks))
    return isapprox(collect(g), fd_grad(fref, A); rtol, atol)
end

scale_into!(dst, src, s) = (dst .= s .* src; nothing)
square!(a) = (a .= a .^ 2; nothing)
addinto!(a, b) = (a .+= b; nothing)

Random.seed!(1234)

@testset "Enzyme AD (MPI)" begin
    A = rand(8, 8)
    SPD = Matrix(A'A + 8I)

    @testset "Reductions, maps, broadcasts" begin
        val, _ = value_and_gradient(x -> sum(abs2, x), AutoEnzyme(), DArray(A, Blocks(4, 4)))
        @test val ≈ sum(abs2, A)
        @test grad_matches_fd(x -> sum(abs2, x), x -> sum(abs2, x), A, Blocks(4, 4))
        @test grad_matches_fd(x -> sum(map(sin, x)), x -> sum(map(sin, x)), A, Blocks(4, 4))
        @test grad_matches_fd(x -> sum(x .* x .+ 1), x -> sum(x .* x .+ 1), A, Blocks(4, 4))
    end

    @testset "GEMM" begin
        Bm = rand(8, 8)
        Bd = DArray(Bm, Blocks(4, 4))
        @test grad_matches_fd(x -> x * Bd, x -> sum(x * Bm), A, Blocks(4, 4))
    end

    @testset "LU" begin
        fref(x) = (F = copy(x); LinearAlgebra.generic_lufact!(F, NoPivot(); check=false); sum(F))
        @test grad_matches_fd(x -> lu(x, NoPivot()), fref, A + 8I, Blocks(4, 4))
        @test grad_matches_fd(x -> lu(x), x -> sum(lu(x).factors), A, Blocks(4, 4))
    end

    @testset "Cholesky" begin
        fref(x) = (F = copy(x); LinearAlgebra._chol!(F, UpperTriangular); sum(UpperTriangular(F)))
        @test grad_matches_fd(x -> cholesky(x), fref, SPD, Blocks(4, 4))
    end

    @testset "Solve" begin
        bm = rand(8)
        bd = DArray(bm, Blocks(4))
        @test grad_matches_fd(x -> x \ bd, x -> sum(x \ bm), SPD, Blocks(4, 4))
    end

    @testset "Views of the same chunk" begin
        function f(x)
            B = copy(x)
            Y = zeros(Blocks(6, 4), Float64, 6, 4)
            b = only(B.chunks); y = only(Y.chunks)
            Dagger.spawn_datadeps() do
                Dagger.@spawn scale_into!(Out(view(y, 1:3, :)), In(view(b, 1:3, :)), 2.0)
                Dagger.@spawn square!(InOut(view(b, 2:5, :)))
                Dagger.@spawn scale_into!(Out(view(y, 4:6, :)), In(view(b, 4:6, :)), 3.0)
                Dagger.@spawn addinto!(InOut(y), In(b))
            end
            return Y
        end
        function fref(x)
            b = copy(x); y = zeros(6, 4)
            y[1:3, :] .= 2.0 .* b[1:3, :]
            b[2:5, :] .= b[2:5, :] .^ 2
            y[4:6, :] .= 3.0 .* b[4:6, :]
            y .+= b
            return sum(y)
        end
        @test grad_matches_fd(f, fref, rand(6, 4), Blocks(6, 4))
    end
end
