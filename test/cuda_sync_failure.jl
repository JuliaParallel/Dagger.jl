# Run in a separate process: older CUDA devices may trap on a kernel exception
# and leave their context unusable for the rest of the GPU suite.
using Dagger, CUDA

function sync_failure_kernel(A)
    A[CUDA.threadIdx().x] = 1
    return nothing
end

proc = first(filter(p -> p isa Dagger.CuArrayDeviceProc,
                    collect(Dagger.get_processors(Dagger.OSProc()))))
cuda_ext = Base.get_extension(Dagger, :CUDAExt)
# The second thread deliberately accesses past this allocation's only element.
# Keep the allocation alive until the barrier has observed the kernel error.
buffer = cuda_ext.with_context(proc) do
    A = CUDA.zeros(Int, 1)
    CUDA.@cuda threads=2 sync_failure_kernel(A)
    A
end
Dagger.gpu_synchronize(proc)
println("DAGGER_SYNC_RETURNED_WITHOUT_EXCEPTION")
