# Automatic Differentiation

Dagger can differentiate through task graphs built from `DArray` operations
using reverse-mode automatic differentiation (AD), powered by
[Enzyme.jl](https://github.com/EnzymeAD/Enzyme.jl). This works for both
*functional* code (e.g. `sum`, `map`, broadcasting, reductions) and *mutating*
code that runs inside [Datadeps](datadeps.md) regions (e.g. tiled linear algebra such
as `lu`), without requiring you to write any AD-specific kernels: ordinary
Dagger code is differentiated as-is.

AD support lives in a package extension that is loaded automatically once both
`Enzyme` and [DifferentiationInterface.jl](https://github.com/JuliaDiff/DifferentiationInterface.jl)
(DI) are present in your environment:

```julia
using Dagger
using Enzyme                    # triggers the AD extension
using DifferentiationInterface  # provides the `value_and_gradient` entry point
```

Both packages are *weak* dependencies of Dagger, so they are only required if
you use AD.

## Quick start

The recommended entry point is DifferentiationInterface's
`value_and_gradient`, using the `AutoEnzyme()` backend. Pass a function `f` and
a `DArray` `x`; you get back the primal value of `f(x)` and the gradient as a
`DArray` with the same blocking as `x`:

```julia
using Dagger, Enzyme, DifferentiationInterface

x = distribute(rand(64, 64), Blocks(16, 16))

# Scalar-valued function: gradient of the scalar.
val, grad = value_and_gradient(A -> sum(abs2, A), AutoEnzyme(), x)

@assert val ≈ sum(abs2, collect(x))
@assert collect(grad) ≈ 2 .* collect(x)   # d/dA sum(A.^2) = 2A
```

`grad` is itself a `DArray`, so it stays distributed and you only `collect` it
if/when you need the dense result.

### Scalar vs. array/factorization outputs

The shape of the gradient depends on what `f` returns:

- **Scalar output** (a reduction such as `sum`, `prod`, `mapreduce`): the
  gradient is of that scalar.
- **`DArray` or factorization output** (e.g. `A * B`, `lu(A)`): the gradient is
  of the *sum of its output entries* (equivalently, the output adjoint is
  seeded with ones on those entries). The output entries are all of a `DArray`
  or of an `LU`'s `factors`, the factor's triangle of a `Cholesky` (`U` or `L`;
  the other triangle of `factors` is scratch space), and `R` of a `QR`.

```julia
B = distribute(rand(64, 64), Blocks(16, 16))

# Array-valued function: gradient of sum(A * B).
val, grad = value_and_gradient(A -> A * B, AutoEnzyme(), x)
```

Returning anything else (e.g. a tuple of a scalar and an array) is an error.

## What works

The following operations are differentiable and are checked against finite
differences by the test suite (`test/enzyme.jl`), with multiple threads and with
multiple worker processes, and (`test/mpi/enzyme.jl`) under MPI:

- Allocation and copies (`copy`, `map`-based scaling).
- Reductions: `sum`, `prod`, and user-specified `mapreduce` operators;
  `mean`, `var`, `std` and `norm`.
- User-specified `map` functions (e.g. `map(sin, x)`, custom polynomials).
- Broadcasting (element-wise `.*`, `.^`, etc.).
- `GEMM` (`A * B`, `B * A`) and `GEMV` (`A * v`).
- LU factorization, with and without pivoting (`lu(A)`, `lu(A, NoPivot())`).
- Cholesky factorization (`cholesky`, including `cholesky(Hermitian(A, :L))`).
- QR factorization (`qr`). Note that Dagger's tiled QR may choose different
  signs for the rows of `R` than LAPACK does; both are valid factorizations.
- Linear solves (`A \ b`) and inverses (`inv`).
- Stencils (`@stencil`).
- Your own tasks inside `spawn_datadeps` regions, including ones that take
  non-differentiable inputs (indices, flags) that later tasks overwrite, and
  ones that access overlapping views of the same chunk (`view(chunk, ...)`),
  as Dagger's QR does for irregularly tiled matrices.

LAPACK kernels Enzyme cannot differentiate (the diagonal-block `getrf!`/
`potrf!` and the unpivoted LU panel) have dedicated reverse rules, as do LU's
row swaps; BLAS kernels and Dagger's pure-Julia kernels are differentiated by
Enzyme directly.

### MPI

Under MPI (`Dagger.accelerate!(:mpi)`), call `value_and_gradient` on every rank,
as with any other Dagger operation; every rank gets the same value and gradient.
`test/mpi/enzyme.jl` checks a subset of the operations above on 2 ranks, with
uniformity checks enabled: `sum`, `map`, broadcasts, GEMM, LU (pivoted and
unpivoted), Cholesky, solves, and tasks on overlapping views of one chunk.

### GPUs

`x` may have its tiles on a GPU (e.g. created by `rand(Blocks(...), ...)` inside
`Dagger.with_options(; scope=Dagger.scope(cuda_gpu=1))`). The forward pass runs
on the GPU as usual, and the gradient comes back on the GPU, tiled like `x`.
The reverse pass, however, runs on the CPU threads of the GPUs' workers: Enzyme
cannot yet reliably differentiate device kernels (or vendor BLAS/LAPACK), while
every Dagger tile kernel also runs on the host. This is correct but costs a
device-host round trip per reverse task. On GPUs the tests
(`test/enzyme_gpu_defs.jl`) cover `sum`, `sum(abs2, x)`, `map`, broadcasts,
GEMM, GEMV, pivoted LU, Cholesky, solves and stencils, on CUDA, ROCm and oneAPI
(`test/enzyme_gpu.jl`), and under MPI with CUDA and ROCm
(`test/mpi/enzyme_gpu.jl`, 2 ranks sharing one GPU). Unpivoted LU is not
covered, because its forward pass doesn't yet run on GPUs. Under MPI, the
reverse pass runs on each rank's CPU threads. On Metal (single process), the
same cases except LU, Cholesky and solves are tested; Dagger can't yet run
those three on Metal tiles at all. The other operations listed above are
checked on CPUs only.

### Limitations

- If Enzyme cannot differentiate a task's function, `value_and_gradient` throws
  a `TaskVJPError` naming that function. (Dagger never substitutes a guessed
  derivative.)
- Only work done inside Dagger tasks is differentiated. A scalar result must
  be the result of one Dagger task (as `sum`, `prod`, `mapreduce`, `mean`,
  `var`, `std` and `norm` are); arithmetic on fetched results, such as
  `2 * sum(x)` or `sum(x) + sum(abs2, x)`, throws an `UntracedScalarError`
  instead of returning a wrong gradient. Write it on the `DArray` instead
  (`sum(2 .* x)`). Results that `f` computes but does not return carry no
  derivative.

## How it works

Differentiation is implemented as a task-queue layer rather than as
AD-instrumented algorithms. When you call `value_and_gradient(f, AutoEnzyme(),
x)`, Dagger:

1. Installs an `EnzymeTaskQueue` beneath your code. As `f` runs, the queue
   *records* every spawned task onto an AD tape and forwards it downstream for
   normal (eager) execution. Because the region is not buffered, code that
   fetches intermediate results mid-region (e.g. a reduction ending in
   `collect`) works normally.
2. Learns how each task accesses its arguments. Datadeps regions inside `f`
   strip the `In`/`Out`/`InOut`/`Deps` wrappers (and may copy data between
   workers) before tasks reach the queue, so while differentiating, Datadeps
   records each task's resolved accesses, and the *logical* identity of each
   argument, in the task's `arg_accesses` option (see `Dagger.ArgumentAccess`).
3. Before forwarding a task that writes (part of) a buffer, inserts tasks that
   copy what earlier tasks read of that part, and what the task itself reads
   of it, so the reverse pass can re-run every kernel on exactly the inputs it
   saw. Adjoints are kept per whole buffer; a task that used a view of a buffer
   updates the matching view of its adjoint. Frees issued during `f` (e.g. by
   Datadeps) are held back until the reverse pass is done.
4. Walks the tape in reverse (in spawn order), running Enzyme's reverse-mode
   VJP on each task's kernel and accumulating adjoints, keyed by each buffer's
   logical identity so that adjoints chain correctly across copies and across
   Datadeps regions.

This design means the *same* user code is differentiable whether or not it uses
Datadeps, and no separate "AD-enabled" algorithm variants are needed.

### Lower-level entry point

`Dagger.spawn_enzyme` runs a closure as a differentiated region and returns
the primal value alongside EnzymeExt's raw adjoint store:

```julia
value, adjoints = Dagger.spawn_enzyme(() -> sum(abs2, x); seed=nothing)
```

`seed` is the adjoint of the closure's result: `nothing` seeds it with ones
(the gradient of a scalar result, or of the sum of an array result's entries),
a number seeds every output entry with that value, and anything else is used
as the output adjoint as given. The adjoint store's keys are internal to
EnzymeExt, so it is not meant to be inspected directly;
`value_and_gradient` is a thin wrapper over `spawn_enzyme` that assembles it
into a gradient `DArray` matching the input's blocking, and is the interface
to use.

## Other DifferentiationInterface backends

Because the entry point is DifferentiationInterface, you can in principle swap
in other AD backends (e.g. `AutoForwardDiff()`, `AutoReverseDiff()`,
`AutoFiniteDiff()`, `AutoFiniteDifferences()`). These are *not* yet supported
through the distributed task-graph machinery and many will fail or fall back to
dense evaluation; they are exercised in a separate, non-blocking CI job to track
progress. `AutoEnzyme()` is the supported backend today.
```
