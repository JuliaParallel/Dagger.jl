# Compiling distributed DAGs

The goal is to optimize across task boundaries while leaving data distributed.
Consider `sum(sqrt.(abs.(A) .+ 1) .* 2)` over tiles on four workers. Each
worker could fuse the elementwise operations with its local reduction. Only
partial sums would cross workers. The reduction tree must respect the
operation's ordering and numerical contract.

[Reactant](../reactant.md) currently has two compilation boundaries. In
`:inner`, Dagger schedules individual tasks. In `:full`, the extension
records a whole Datadeps region, pulls inputs to the caller and traces
tasks in submission order. The latter works because a correctly annotated
[Datadeps region](../datadeps.md) has sequential semantics. It loses the
information needed to decide *where* to execute each part of the computation.

## What works today

The experimental interfaces below are internal and may change. Native
inspection and map fusion work with Dagger alone. The MLIR exporter uses
the optional Reactant extension. General distributed compilation of a
`:full` region and the four-worker reduction above are future work.

### Inspect a submission

```julia
using Dagger
using Dagger: In, Out, InOut

a = [1.0, 2.0]
b = zeros(2)
ir = Dagger.datadeps_ir() do
    Dagger.@spawn copyto!(Out(b), In(a))
    Dagger.@spawn fill!(Out(a), 0.0)
    Dagger.@spawn sum(In(b))
end

@assert length(ir.tasks) == 3
@assert b == zeros(2)
```

The body runs once. Use it only to submit tasks. Captured tasks never launch,
so do not fetch their handles or pass them to live tasks. Arbitrary Julia
code in the body still has its ordinary effects. On MPI, every rank must
participate and submit the same graph. Inspecting storage can contact the
owners for alias information without collecting their payloads.

Task indices are submission positions. In this example task 2 must wait for
task 1 to finish reading `a`. Task 3 must wait for the version of `b` produced
by task 1. Tasks 2 and 3 can proceed independently.

The implementation in `src/datadeps/ir.jl` reuses the hierarchical planner's
argument scan, alias analysis and dependency construction. Keep the three
sources of edges distinct even when they connect the same pair of vertices.

| Source | Meaning | Where to look |
|:--|:--|:--|
| Value | A task argument needs another task's result | `ir.tasks[i].value_deps` |
| Memory | Overlapping accesses with at least one writer | `ir.alias_dag` and `ir.tasks[i].deps` |
| Control | Explicit synchronization, including failure propagation | `ir.syncdeps[i]` |

`ir.dag` is their union. `ir.barriers` identifies vertices that must stay
separate, including consumers whose task arguments have unresolved storage.
The execution planner can learn about aliases when those results become
available. A missing edge in an inspection snapshot is insufficient proof
that a rewrite is safe. Retain the original task specs, scopes, handles and
external dependencies until lowering. The snapshot refers to live Julia
objects and is intended for use within one submission.

### Execute a chain of maps

```julia
tile = Dagger.tochunk([-2.0, 9.0])
Dagger.spawn_datadeps_fused() do
    Dagger.fusible_map!(abs, tile)
    Dagger.fusible_map!(sqrt, tile)
end
@assert fetch(tile) == [sqrt(2.0), 3.0]
```

The caller promises a deterministic, pure, nonthrowing scalar function
whose results can be stored in the tile. The helper submits a private
in-place map and returns `nothing`. Each intermediate result is converted to
the tile element type, just as it would be by a separate store. Consecutive
eligible singleton functions on the same whole dense tile can share a
broadcast. Group length is bounded to limit specialization and compilation.
Fewer launches do not guarantee a faster kernel. A sequence of scalar
transcendental functions can vectorize differently when fused. Compare
both forms for each tile size and target before choosing a cost model.

This first rewrite runs directly on the captured task list in
`src/datadeps/fusion.jl`, before building the dependency graph. Two adjacent
maps with matching options and the same whole-tile `InOut` access present
the same read and write footprint to every surrounding task. No intervening
task can see the intermediate value, and no caller holds the private task
handles. This local proof lets the planner query storage owners just once.
Arbitrary `@spawn` calls keep their original task handles. A recording
or ordering queue above the region must see the original tasks.

The ordinary planner selects processors, moves inputs, publishes writes
and frees temporary buffers. Reactant's `:inner` mode can compile the
resulting task on its worker. Selecting `:full` retains whole-region
behavior. For broader optimizations, `ir_groups(ir, placements)` proposes
contiguous ranges with equal placement keys and splits at barriers.
The optimizer must still prove that each replacement preserves effects.

On MPI, two ranks may construct equivalent scopes differently. A rank
that reuses one processor-type scope and a rank that builds a fresh
scope for each call must produce the same plan. If only one rank fuses,
even the number of task tags and communication steps can diverge.

### Inspect the same graph in MLIR

```julia
using Reactant
if Dagger.datadeps_mlir_available()
    println(Dagger.datadeps_mlir(ir))
end
```

`ext/ReactantIR.jl` loads an [IRDL](https://mlir.llvm.org/docs/Dialects/IRDL/)
schema into a private MLIR context using
[`mlirLoadIRDLDialects`](https://github.com/llvm/llvm-project/blob/main/mlir/include/mlir-c/Dialect/IRDL.h).
Each `dagger.task` consumes predecessor completion tokens and produces a
`!dagger.token`. The module is verified and returned as text. The IDs in
the attributes let a developer correlate the printed operations with the
Julia graph. Distinct memory region IDs can still overlap. Affinity describes
a source, while a compute scope constrains eligible processors.

The text is an inspection format. The Julia graph retains the callables,
storage handles and unresolved dependencies. The IRDL schema verifies token
types. It cannot prove the accuracy of the dependency analysis or the
legality of a rewrite. To experiment with passes, create a pass manager
within the same context, implement `Reactant.MLIR.IR.pass_run` for an
`AbstractPass` and add the pass with `create_external_pass!` and
`add_owned_pass!`. Keep the low-level bindings behind the extension and test
them against the Reactant versions in use. Registration is per context.
No upstream dialect registration or custom native build is required.

## Proposed compiler architecture

Keep one logical representation usable by Julia, with an optional MLIR
projection. Extend it to ordinary DAGs by retaining value and control edges
even when there is no Datadeps region. An arbitrary Julia call is opaque
unless its effects and result contract are known. Tensor computations can
be traced separately and represented by StableHLO functions. Keep task
creation, cancellation and publication in the runtime.

```text
task submission → logical graph → legal rewrites → placement
                                                   ↓
ordinary Dagger tasks ← physical plan of launches and transfers
                              ↓
                    optional compiled kernels
```

### Values, effects and versions

Model a mutation as a new logical version of the affected storage. The
following is design pseudocode for future operations.

```text
a0 = input(A)
b0 = input(B)
b1 = task(copy, a0)       writes b0
b2 = task(increment, b1)  writes b1
s  = task(sum, b2)
publish b2 to B
yield s
```

The copy can disappear if the increment can read `a0` directly and produce
`b2`. Publishing `b2` still matters even if nobody consumes `s`. Reusing
the storage for `b0` requires waiting for all readers of the old version.
A partial write defines a version of a *region*. Keep the backing storage
identity, projection and unchanged remainder. A whole-object reader must
wait for all producers of the assembled version. Use the original owner's
alias information before any transport turns two views into separate copies.

Separate completion from data results, as in the
[MLIR Async dialect](https://mlir.llvm.org/docs/Dialects/AsyncDialect/).
A task returning `nothing` can still fail or synchronize another task.
Preserve every externally observable result, including results aliasing
inputs. Do not infer purity from unused outputs, an empty dependency set or
a successful trace.

### Placement and lowering

Keep scope, processor compatibility, memory spaces and required ordering
as constraints. Use ownership, transfer volume, available memory, compute
cost and compilation cost to choose among legal plans. Start with
`partition_dag` in `src/datadeps/hierarchical.jl`. A partition can span
several processors or memory spaces. Check the actual target for each
compiled group.

A group must be convex in the dependency graph. For a chain on workers
`A₁ → B₂ → C₁`, contracting A and C creates a cycle through B. Reject
that grouping even though both endpoints have the same placement.
Check all value, memory and synchronization paths, then verify the
contracted graph is acyclic.

Lower a placed graph to explicit launches, allocations, transfers, joins,
publication and releases. Keep this as a second level of the same dialect
until there is a reason for a separate runtime dialect. Start by emitting
ordinary Dagger tasks. Add compiled subgraphs with explicit live inputs and
outputs. Remove or lower all Dagger operations before passing compute
modules to XLA. A regular tensor subgraph may eventually use
[Reactant multi-host sharding](https://enzymead.github.io/Reactant.jl/stable/tutorials/multihost).
Compare [Shardy MPMD](https://openxla.org/shardy/mpmd/overview) fragments
and transfers before implementing a second mesh partitioner. Let one
runtime own each communication step.

## Development milestones and checks

1. **Broaden fusion.** Prove observability and effect safety for additional
   operations. Compile a tile-local elementwise chain and reduction, then
   try blocked multiplication and Cholesky. Keep opaque calls as ordinary
   tasks. Preserve failure delivery and task visibility to enclosing queues.
2. **Optimize transfers.** Track the version resident in each memory space.
   Elide redundant reads, coalesce transfers and overlap independent work.
   A removed copy may have enforced ordering. Preserve that edge. Compare
   rematerializing a pure, cheap expression against sending its output.
3. **Plan lifetimes.** Reuse scratch after its last reader, including
   asynchronous transfers. Free only slots allocated by Datadeps. Never
   donate user storage without an ownership proof.
4. **Cache plans.** Separate graph structure from per-call bindings. Key
   specializations on types, shapes, static values, alias pattern, placement
   constraints, backend and code identity. Rebind current buffers,
   including keyword arguments and closure captures. Recheck with fresh
   values and changed alias patterns.
5. **Recognize collectives.** Verify rank participation, operation semantics
   and allowed reassociation before replacing a reduction tree. Check true
   residuals and failure cases for numerical algorithms.

Decide on fallback before publishing effects. Once a worker has committed
a write, replaying the region can apply it twice. A distributed plan must
preflight required compilation on all targets or stage results privately.
After publication starts, propagate failures through the existing task
handles. A strict optimization request must never silently lose its
requirements.

| Target | Required checks for each new lowering |
|:--|:--|
| Distributed × CPU | Separate owners, forced remote writes, original buffers after return, escaped results and failed predecessors |
| Distributed × GPU | Host and device origins, device-local kernels, inter-worker transfers, correct output memory spaces and no scalar indexing |
| MPI × CPU | Identical decisions and tag allocation on every rank, including ranks with no local work, deterministic copy-back and collective failure agreement |
| MPI × GPU | All MPI checks plus rank-to-device mapping, staged and supported direct transfers, completion before release |

Use identical fixtures and compare against ordinary Datadeps. Include
repeated arguments, disjoint strided views, overlapping views, field
dependencies and synchronization-only edges. Test more than one owner.
A CPU OpenCL implementation exercises GPU dispatch, but does not validate
hardware performance or vendor-specific transport.

### Reproduce the CPU benchmark

Run from the repository root with one Julia thread per process.

```sh
OPENBLAS_NUM_THREADS=1 julia --project=. --threads=1,0 benchmark/datadeps_ir.jl
OPENBLAS_NUM_THREADS=1 julia --project=. --threads=1,0 -p 2 benchmark/datadeps_ir.jl
```

The script compares two modes of the same checkout. `base` runs ordinary
Datadeps and `head` enables fusion. Both execute eight maps on each of eight
tiles pinned to their owners. A separate logging pass checks the number of
launches on each worker. Timed samples include region submission through
completion. Reset, garbage collection and result checks are outside the
timer. The `plan` rows measure capture, alias analysis, graph construction
and candidate grouping in isolation. Allocations and bytes cover only the
driver process. This benchmark measures warmed execution with local data
on each worker. It cannot establish savings in network traffic.

For future transfer optimizations, also measure cold compilation and bytes
transferred between memory spaces. Under MPI use the slowest rank and
make sampling decisions collectively. See [Benchmarking](../benchmarking.md)
and the separate [streaming design](streaming-ir.md).
