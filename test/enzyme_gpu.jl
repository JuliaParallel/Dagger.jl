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

isempty(GPU_SCOPES) && @warn "No GPU backend enabled; skipping GPU autodiff tests"

include("enzyme_gpu_defs.jl")

@testset "$backend" for (backend, scope) in GPU_SCOPES
    run_gpu_ad_cases(scope, backend)
end
