# Autodiff (Enzyme) tests.
#
# These exercise `value_and_gradient(f, AutoEnzyme(), x::DArray)`, which
# differentiates arbitrary Dagger task graphs (functional *and* mutating/
# DataDeps regions) by sitting an `EnzymeTaskQueue` below the user's code and
# reading the argument accesses Datadeps records into task options.
#
# Enzyme is only a weak dependency and is slow to load, so this file is opt-in:
# run it with `--test enzyme` (or `CI_ENZYME=1`), which installs Enzyme and
# DifferentiationInterface on demand.

using Enzyme
using DifferentiationInterface
# Load the extension (and Enzyme's rules) on every worker so reverse-pass VJP
# kernels can run wherever Dagger schedules them.
@everywhere using Enzyme
@everywhere using DifferentiationInterface
# `@stencil` kernels reference `Pad` from the caller's module, on the workers.
@everywhere import Dagger: Pad

using LinearAlgebra
using Statistics
using Random
import Dagger: @stencil, Pad
Random.seed!(1234)

# Central finite-difference gradient of a scalar function, used as the reference.
function fd_grad(fscalar, A; h=1e-6)
    g = zeros(float(eltype(A)), size(A))
    @inbounds for i in eachindex(A)
        Ap = copy(A); Ap[i] += h
        Am = copy(A); Am[i] -= h
        g[i] = (fscalar(Ap) - fscalar(Am)) / (2h)
    end
    return g
end

# Compare the Dagger/Enzyme gradient to finite differences.
#
# `fdag` runs on a `DArray`. When it returns a scalar (a reduction), the gradient
# is of that scalar. When it returns a `DArray`/factorization (a linear-algebra
# result), `value_and_gradient` seeds its output entries with ones, so the
# gradient is of the sum of those entries. `fref` is the matching *dense scalar*
# reference.
function grad_matches_fd(fdag, fref, A, blocks; rtol=1e-3, atol=1e-6)
    DA = distribute(A, blocks)
    _, grad = value_and_gradient(fdag, AutoEnzyme(), DA)
    return isapprox(collect(grad), fd_grad(fref, A); rtol, atol)
end

# Also check that the returned primal value is correct, for scalar reductions.
function value_matches(fdag, fref, A, blocks; rtol=1e-8)
    DA = distribute(A, blocks)
    val, _ = value_and_gradient(fdag, AutoEnzyme(), DA)
    return isapprox(val, fref(A); rtol)
end

@testset "Allocation and copies" begin
    A = rand(8, 8)
    @test grad_matches_fd(x -> sum(copy(x)), x -> sum(copy(x)), A, Blocks(4, 4))
    # Allocates a fresh array then reduces it.
    @test grad_matches_fd(x -> sum(map(t -> t + 1.0, x)),
                          x -> sum(map(t -> t + 1.0, x)), A, Blocks(4, 4))
    @test grad_matches_fd(x -> sum(2 .* x), x -> sum(2 .* x), A, Blocks(4, 4))
end

@testset "Reductions: sum / prod / mapreduce" begin
    A = rand(8, 8)
    @test value_matches(x -> sum(x), x -> sum(x), A, Blocks(4, 4))
    @test grad_matches_fd(x -> sum(x), x -> sum(x), A, Blocks(4, 4))
    @test grad_matches_fd(x -> sum(abs2, x), x -> sum(abs2, x), A, Blocks(4, 4))

    # `prod` over a modest vector keeps the product (and its gradient) O(1) so
    # finite differences stay well-conditioned.
    v = rand(6) .+ 0.8
    @test value_matches(x -> prod(x), x -> prod(x), v, Blocks(3))
    @test grad_matches_fd(x -> prod(x), x -> prod(x), v, Blocks(3))

    # User-specified reduction function via `mapreduce`.
    @test grad_matches_fd(x -> mapreduce(t -> t^2, +, x),
                          x -> mapreduce(t -> t^2, +, x), A, Blocks(4, 4))
end

@testset "User-specified map functions" begin
    A = rand(8, 8)
    @test grad_matches_fd(x -> sum(map(sin, x)), x -> sum(map(sin, x)), A, Blocks(4, 4))
    @test grad_matches_fd(x -> sum(map(t -> t^3 - 2t, x)),
                          x -> sum(map(t -> t^3 - 2t, x)), A, Blocks(4, 4))
end

@testset "Broadcasting" begin
    A = rand(8, 8)
    @test grad_matches_fd(x -> sum(x .* x .+ 1), x -> sum(x .* x .+ 1), A, Blocks(4, 4))
    @test grad_matches_fd(x -> sum(sin.(x)), x -> sum(sin.(x)), A, Blocks(4, 4))
    @test grad_matches_fd(x -> sum((x .- 1) .^ 2), x -> sum((x .- 1) .^ 2), A, Blocks(4, 4))
end

@testset "GEMM (matrix-matrix multiply)" begin
    A = rand(8, 8)
    Bm = rand(8, 8)
    Bd = distribute(Bm, Blocks(4, 4))
    # Differentiate sum(x*B) and sum(B*x) w.r.t. x (primal output seeded ones).
    @test grad_matches_fd(x -> x * Bd, x -> sum(x * Bm), A, Blocks(4, 4))
    @test grad_matches_fd(x -> Bd * x, x -> sum(Bm * x), A, Blocks(4, 4))
    # A functional reduction layered on the mutating GEMM output.
    @test grad_matches_fd(x -> sum(x * Bd), x -> sum(x * Bm), A, Blocks(4, 4))
end

@testset "GEMV (matrix-vector multiply)" begin
    A = rand(8, 8)
    vm = rand(8)
    vd = distribute(vm, Blocks(4))
    @test grad_matches_fd(x -> x * vd, x -> sum(x * vm), A, Blocks(4, 4))
end

@testset "LU factorization" begin
    # Well-conditioned so unpivoted LU is stable; custom Enzyme rule for
    # `Dagger._lufact_nopivot!` drives the per-block factorization.
    A = rand(8, 8) + 8I
    fref(x) = (F = copy(x); LinearAlgebra.generic_lufact!(F, NoPivot(); check=false); sum(F))
    @test grad_matches_fd(x -> lu(x, NoPivot()), fref, A, Blocks(4, 4))

    # Pivoted: the panel kernel calls LAPACK `getrf!`, which has a custom rule.
    # Dagger factors each block column exactly as LAPACK would, so dense `lu`
    # is the reference.
    P = rand(8, 8)
    @test grad_matches_fd(x -> lu(x), x -> sum(lu(x).factors), P, Blocks(4, 4))

    # Repeated runs give identical gradients.
    DP = distribute(P, Blocks(4, 4))
    grads = [collect(last(value_and_gradient(x -> lu(x), AutoEnzyme(), DP))) for _ in 1:3]
    @test grads[1] == grads[2] == grads[3]
end

@testset "Cholesky factorization" begin
    A = rand(8, 8)
    SPD = Matrix(A'A + 8I)
    # Only the factor's triangle is output; the other triangle is scratch.
    fref(x) = (F = copy(x); LinearAlgebra._chol!(F, UpperTriangular); sum(UpperTriangular(F)))
    @test grad_matches_fd(x -> cholesky(x), fref, SPD, Blocks(4, 4))
    # The lower factor, through `Hermitian` (whose `cholcopy` copies one
    # triangle with `copytrito!`).
    fref_l(x) = (F = copy(x); LinearAlgebra._chol!(F, LowerTriangular); sum(LowerTriangular(F)))
    @test grad_matches_fd(x -> cholesky(Hermitian(x, :L)), fref_l, SPD, Blocks(4, 4))
    @test grad_matches_fd(x -> cholesky(Hermitian(x, :L)), fref_l, SPD, Blocks(8, 8))
end

@testset "QR factorization" begin
    A = rand(8, 8)
    # Dagger's tiled QR and LAPACK may choose opposite signs for rows of R
    # (both are valid QR factorizations), so compare against dense `R` with
    # Dagger's signs applied. The signs are locally constant in `x`.
    Rdag = triu(collect(qr(distribute(A, Blocks(4, 4))).factors))
    D = Diagonal(sign.(diag(Rdag)) .* sign.(diag(qr(A).R)))
    @test Rdag ≈ D * qr(A).R
    @test grad_matches_fd(x -> qr(x), x -> sum(D * qr(x).R), A, Blocks(4, 4))

    # A 7x5 matrix can't be re-tiled into uniform squares, so Dagger factors it
    # in place through overlapping views (`ChunkView`s) of its tiles.
    A = rand(7, 5)
    Rdag = triu(collect(qr(distribute(A, Blocks(3, 3))).factors))[1:5, :]
    D = Diagonal(sign.(diag(Rdag)) .* sign.(diag(qr(A).R)))
    @test Rdag ≈ D * qr(A).R
    @test grad_matches_fd(x -> qr(x), x -> sum(D * qr(x).R), A, Blocks(3, 3))
end

@testset "Linear solve and inverse" begin
    A = rand(8, 8)
    SPD = Matrix(A'A + 8I)
    bm = rand(8)
    bd = distribute(bm, Blocks(4))
    @test grad_matches_fd(x -> x \ bd, x -> sum(x \ bm), SPD, Blocks(4, 4))
    # `inv` frees its LU factors before returning, while the reverse pass still
    # needs them; the free has to wait for the reverse pass.
    @test grad_matches_fd(x -> inv(x), x -> sum(inv(x)), SPD, Blocks(4, 4))
end

@testset "Stencils" begin
    # A simple linear stencil (sum of a Pad(0) neighborhood); differentiate the
    # sum of the output w.r.t. the input.
    function stencil_apply(A)
        B = zeros(Blocks(4, 4), eltype(A), size(A)...)
        @stencil B[idx] = sum(@neighbors(A[idx], 1, Pad(0)))
        return B
    end
    function stencil_ref(A)
        n, m = size(A)
        s = 0.0
        for i in 1:n, j in 1:m
            for di in -1:1, dj in -1:1
                ni, nj = i + di, j + dj
                if 1 <= ni <= n && 1 <= nj <= m
                    s += A[ni, nj]
                end
            end
        end
        return s
    end
    A = rand(8, 8)
    @test grad_matches_fd(stencil_apply, stencil_ref, A, Blocks(4, 4))
end

# Kernels for the tests below; needed on every worker.
@everywhere begin
    # out[i] = i * src[p[i]]
    weighted_gather!(out, src, p) = (out .= src[p] .* eachindex(p); nothing)
    scale_into!(dst, src, s) = (dst .= s .* src; nothing)
    square!(a) = (a .= a .^ 2; nothing)
    addinto!(a, b) = (a .+= b; nothing)
    # Round-trips through a C call Enzyme has no derivative for.
    reparse(t::Float64) = ccall(:strtod, Float64, (Cstring, Ptr{Cvoid}), string(t), C_NULL)
end

@testset "Inputs overwritten later in the region" begin
    # The gather reads the permutation `p`, and a later task overwrites it. The
    # gather's derivative must use `p` as the gather saw it, not its final state.
    n = 6
    p0 = [3, 1, 6, 2, 5, 4]
    function f(x)
        out = zeros(Blocks(n), Float64, n)
        p = copy(p0)
        Dagger.spawn_datadeps() do
            Dagger.@spawn weighted_gather!(Out(only(out.chunks)), In(only(x.chunks)), In(p))
            Dagger.@spawn reverse!(InOut(p))
        end
        return out
    end
    x = distribute(rand(n), Blocks(n))
    _, g = value_and_gradient(f, AutoEnzyme(), x)
    expected = zeros(n)
    expected[p0] .= 1:n
    @test collect(g) ≈ expected
end

@testset "Views of the same chunk" begin
    # Tasks access overlapping row ranges of one chunk (and the whole chunk):
    # a read whose rows are later overwritten through an overlapping view,
    # writes through two different views, and a whole-chunk read after them.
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
    A = rand(6, 4)
    @test grad_matches_fd(f, fref, A, Blocks(6, 4))
end

@testset "Statistics and norms" begin
    A = rand(8, 8)
    # Their final arithmetic runs in Dagger tasks, so it is differentiated too.
    @test value_matches(x -> mean(x), x -> sum(x) / length(x), A, Blocks(4, 4))
    @test grad_matches_fd(x -> mean(x), x -> sum(x) / length(x), A, Blocks(4, 4))
    @test grad_matches_fd(x -> mean(sin, x), x -> sum(sin, x) / length(x), A, Blocks(4, 4))
    @test grad_matches_fd(x -> mean(x; dims=1), x -> sum(sum(x; dims=1) ./ size(x, 1)),
                          A, Blocks(4, 4))
    vref(x) = (m = sum(x) / length(x); sum(abs2, x .- m) / (length(x) - 1))
    @test grad_matches_fd(x -> var(x), vref, A, Blocks(4, 4))
    @test grad_matches_fd(x -> std(x), x -> sqrt(vref(x)), A, Blocks(4, 4))
    @test value_matches(x -> norm(x), x -> norm(x), A, Blocks(4, 4))
    @test grad_matches_fd(x -> norm(x), x -> norm(x), A, Blocks(4, 4))
end

@testset "Only the returned result is differentiated" begin
    A = rand(8, 8)
    # Results the caller computes but doesn't return carry no derivative.
    @test grad_matches_fd(x -> (y = x .* 2; wait(y); sum(x)), x -> sum(x), A, Blocks(4, 4))
    @test grad_matches_fd(x -> (y = sin.(x); wait(y); sum(abs2, x)), x -> sum(abs2, x),
                          A, Blocks(4, 4))
    # A branch on another reduction picks which result is returned.
    @test grad_matches_fd(x -> sum(x) > 0 ? sum(abs2, x) : 0.0, x -> sum(abs2, x),
                          A, Blocks(4, 4))
end

@testset "Scalars finished on the host fail loudly" begin
    # The tape only sees Dagger tasks; arithmetic on fetched results must raise
    # rather than yield the gradient of some other function.
    x = distribute(rand(8, 8), Blocks(4, 4))
    for f in (x -> 2 * sum(x), x -> sum(x) + sum(abs2, x), x -> sum(x)^2)
        err = try
            value_and_gradient(f, AutoEnzyme(), x)
            nothing
        catch e
            e
        end
        @test err !== nothing
        @test occursin("UntracedScalarError", sprint(showerror, err))
    end
end

@testset "Gradients are ordinary DArrays" begin
    A = rand(8, 8)
    Bd = distribute(rand(8, 8), Blocks(4, 4))
    # Gradients assembled from Datadeps adjoints hold finished chunks.
    for f in (x -> x * Bd, x -> lu(x, NoPivot()), x -> sum(abs2, x))
        _, g = value_and_gradient(f, AutoEnzyme(), distribute(A, Blocks(4, 4)))
        @test (wait(g); true)
    end
end

@testset "Undifferentiable tasks fail loudly" begin
    # A task Enzyme can't differentiate must raise, not yield a guessed (and
    # silently wrong) derivative.
    x = distribute(rand(8), Blocks(4))
    err = try
        value_and_gradient(x -> sum(map(reparse, x)), AutoEnzyme(), x)
        nothing
    catch e
        e
    end
    @test err !== nothing
    @test occursin("TaskVJPError", sprint(showerror, err))
end
