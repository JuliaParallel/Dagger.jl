# Autodiff (Enzyme) over DArrays whose tiles live on a GPU.
#
# The forward pass runs on the GPU; the reverse pass runs on the CPU threads of
# the GPU's worker (see `_reverse_scope` in ext/EnzymeExt.jl), and the gradient
# comes back on the GPU, tiled like the input. Each case is checked against
# finite differences of a dense host reference, computed in Float64.
#
# Opt-in: runs in a GPU job with `CI_ENZYME=1` (e.g. `CI_USE_CUDA=1
# CI_ENZYME=1`), or via `--test enzyme_gpu` with a GPU backend enabled.

using Enzyme
using DifferentiationInterface
@everywhere using Enzyme
@everywhere using DifferentiationInterface
@everywhere import Dagger: Pad

using LinearAlgebra
using Random
import Dagger: @stencil, Pad
Random.seed!(1234)

isempty(GPU_SCOPES) && @warn "No GPU backend enabled; skipping GPU autodiff tests"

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

# Known gaps: on oneAPI, Enzyme rejects the stencil's reverse kernel with an
# IllegalTypeAnalysisException inside IntelExt's `with_context`, although the
# reverse task runs on a CPU thread (CUDA passes the same case).
known_broken(backend, name) = backend === :oneAPI && name == "Stencil"

@testset "$backend" for (backend, scope) in GPU_SCOPES
    @testset "$name" for (name, (prep, mk)) in GPU_AD_CASES
        Dagger.with_options(; scope) do
            A = T_GPU.(prep(rand(8, 8)))
            fdag, fref = mk()
            DA = device_darray(A)
            @test on_device(DA)
            ok = try
                _, g = value_and_gradient(fdag, AutoEnzyme(), DA)
                # The gradient lives where the input does.
                on_device(g) && isapprox(collect(g), fd_grad64(fref, A); rtol=1e-3, atol=1e-3)
            catch err
                known_broken(backend, name) || rethrow()
                false
            end
            if known_broken(backend, name)
                @test_broken ok
            else
                @test ok
            end
        end
    end
end
