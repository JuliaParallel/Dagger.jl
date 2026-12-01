# Guidance for AI agents working on Dagger.jl

## Lessons

1. **Check internal LinearAlgebra dispatch at the minimum supported Julia version.**
   Julia 1.10's `generic_matmatmul!` forwards strided dense matrices to BLAS,
   but Julia 1.8's method does not. Calling that internal generic directly can
   silently replace dense BLAS multiplication with scalar loops on an admitted
   version. Preserve an explicit dense BLAS tile path when adding sparse tiles;
   validate all transpose flags and nontrivial alpha/beta values separately.
