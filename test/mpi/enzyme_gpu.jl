# Enzyme autodiff under MPI with device-tiled DArrays.
#
# Every rank runs this script. Tiles live on each rank's GPU; the reverse pass
# runs on each rank's CPU threads (see `_reverse_scope` in ext/EnzymeExt.jl), so
# the scope it builds from the GPU scope must be the same on every rank.
# Uniformity checks are on.
#
# Run: julia --project=<env with MPI, the GPU package, Enzyme and
#      DifferentiationInterface> test/mpi/run.jl 2 2 test/mpi/enzyme_gpu.jl <backend>
# where <backend> is cuda, rocm or oneapi. Ranks may share one device.

using Dagger, MPI, Test
using Enzyme, DifferentiationInterface

const backend = Symbol(get(ARGS, 1, "cuda"))
if backend === :cuda
    using CUDA
elseif backend === :rocm
    # Select the external LLVM backend before any kernel compiles (AGENTS.md
    # lesson 80), when the environment provides it.
    if Base.find_package("AMDGPU_LLVM_Backend_jll") !== nothing
        @eval using AMDGPU_LLVM_Backend_jll
    end
    using AMDGPU
elseif backend === :oneapi
    using oneAPI
else
    error("Unknown backend $backend; expected cuda, rocm or oneapi")
end
const gpu_key = Dict(:cuda => :cuda_gpu, :rocm => :rocm_gpu, :oneapi => :intel_gpu)[backend]

Dagger.accelerate!(:mpi)
Dagger.check_uniformity!(true)
# Built after `accelerate!(:mpi)`, so it names GPU 1 of every rank.
const gpu_scope = Dagger.scope(; (gpu_key => 1,)...)

include(joinpath(@__DIR__, "..", "enzyme_gpu_defs.jl"))

@testset "Enzyme AD (MPI, $backend)" begin
    run_gpu_ad_cases(gpu_scope)
end
