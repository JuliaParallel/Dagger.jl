# Shared by test/enzyme_gpu.jl (one process, Distributed) and
# test/mpi/enzyme_gpu.jl (MPI): autodiff cases over DArrays with device tiles,
# each checked against finite differences of a dense host reference in Float64.
# The caller loads Enzyme, DifferentiationInterface and the GPU backend.

using LinearAlgebra
using Random
import Dagger: @stencil, Pad
Random.seed!(1234)

# Float32 runs on every backend (some devices lack Float64).
const T_GPU = Float32

function fd_grad64(fscalar, A; h=1e-6)
    A = Float64.(A)
    g = zeros(size(A))
    for i in eachindex(A)
        Ap = copy(A); Ap[i] += h
        Am = copy(A); Am[i] -= h
        g[i] = (fscalar(Ap) - fscalar(Am)) / (2h)
    end
    return g
end

# A DArray with device tiles holding `x` (allocated in the current GPU scope).
function device_darray(x)
    D = rand(Blocks(ntuple(_ -> 4, ndims(x))...), T_GPU, size(x)...)
    copyto!(D, x)
    return D
end
on_device(D) = all(c -> !(Dagger.chunktype(fetch(c; raw=true)) <: Array), D.chunks)

function gpu_stencil(A)
    B = zeros(Blocks(4, 4), eltype(A), size(A)...)
    @stencil B[idx] = sum(@neighbors(A[idx], 1, Pad(0)))
    return B
end
function stencil_ref(A)
    n, m = size(A)
    s = zero(eltype(A))
    for i in 1:n, j in 1:m, di in -1:1, dj in -1:1
        ni, nj = i + di, j + dj
        (1 <= ni <= n && 1 <= nj <= m) && (s += A[ni, nj])
    end
    return s
end
spd(x) = Matrix(x'x + 8I)
chol_ref(x) = (F = copy(x); LinearAlgebra._chol!(F, UpperTriangular); sum(UpperTriangular(F)))

# name => (prepare the host input, () -> (Dagger function, dense scalar reference))
const GPU_AD_CASES = [
    "sum" => (identity, () -> (x -> sum(x), x -> sum(x))),
    "sum(abs2)" => (identity, () -> (x -> sum(abs2, x), x -> sum(abs2, x))),
    "map" => (identity, () -> (x -> sum(map(sin, x)), x -> sum(map(sin, x)))),
    "broadcast" => (identity, () -> (x -> sum(x .* x .+ 1), x -> sum(x .* x .+ 1))),
    "GEMM" => (identity, () -> (B = rand(T_GPU, 8, 8); Bd = device_darray(B);
                                (x -> x * Bd, x -> sum(x * B)))),
    "GEMV" => (identity, () -> (v = rand(T_GPU, 8); vd = device_darray(v);
                                (x -> x * vd, x -> sum(x * v)))),
    "LU" => (identity, () -> (x -> lu(x), x -> sum(lu(x).factors))),
    "Cholesky" => (spd, () -> (x -> cholesky(x), chol_ref)),
    "Solve" => (spd, () -> (b = rand(T_GPU, 8); bd = device_darray(b);
                            (x -> x \ bd, x -> sum(x \ b)))),
    "Stencil" => (identity, () -> (gpu_stencil, stencil_ref)),
]

# Cases whose *forward* pass a backend can't run yet, so there is nothing to
# differentiate. Metal: MetalExt doesn't route BLAS/LAPACK (`trsm!`, `potrf!`)
# to Metal's libraries yet (see the FIXME in ext/MetalExt.jl), so tiled LU,
# Cholesky and solves fail on Metal tiles with or without AD, and test/gpu.jl's
# Metal factorization tests are disabled for the same reason.
const GPU_AD_UNSUPPORTED = Dict(:Metal => ("LU", "Cholesky", "Solve"))

# Run every case under `scope` (on `backend`); the caller wraps this in a testset.
function run_gpu_ad_cases(scope, backend=nothing)
    skip = get(GPU_AD_UNSUPPORTED, backend, ())
    @testset "$name" for (name, (prep, mk)) in GPU_AD_CASES
        if name in skip
            @test_skip name
            continue
        end
        Dagger.with_options(; scope) do
            A = T_GPU.(prep(rand(8, 8)))
            fdag, fref = mk()
            DA = device_darray(A)
            @test on_device(DA)
            _, g = value_and_gradient(fdag, AutoEnzyme(), DA)
            # The gradient lives where the input does.
            @test on_device(g)
            @test isapprox(collect(g), fd_grad64(fref, A); rtol=1e-3, atol=1e-3)
        end
    end
end
