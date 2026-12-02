# MPI (Distributed-Memory Execution)

Dagger can run on top of [MPI](https://juliaparallel.org/MPI.jl/stable/) to
scale across the nodes of a cluster or supercomputer, while keeping the same
programming model you already use with the Distributed backend: ordinary
tasks, [`DArray`s](darray.md), and [Datadeps](datadeps.md) regions. This is implemented as a
package extension (`MPIExt`) that loads automatically when `MPI` is imported
alongside `Dagger`, and is activated by switching Dagger's *acceleration* to MPI:

```julia
using Dagger, MPI
Dagger.accelerate!(:mpi)
```

The remainder of this page explains the execution model, how to launch and
write MPI programs with Dagger, how data ownership and scheduling work across
ranks, how to target specific ranks (and GPUs) with scopes, and how to test
MPI code.

## Distributed vs. MPI: which backend?

Dagger has two execution backends ("accelerations"):

- **Distributed** (the default): a single "head" process drives scheduling and
  farms tasks out to worker processes added with `addprocs`. Workers can be
  added and removed dynamically, and the head process holds the global view of
  the task graph. This is ideal for interactive use, heterogeneous clusters,
  and elastic workloads.
- **MPI**: every rank runs the *same* program (SPMD — Single Program, Multiple
  Data). There is no central head process; instead, all ranks cooperatively and
  deterministically make the same scheduling decisions, and exchange data
  point-to-point over MPI. This is the model expected by most HPC schedulers
  (Slurm, Flux, PBS) and is the right choice when you need to run across many
  nodes launched by `mpiexec`/`srun`/`flux run`.

The key practical difference is *how you launch* and *how data is owned* — the
task and array APIs are shared. Code written against `spawn_datadeps` and
`DArray` will generally run under either backend.

## Requirements and setup

1. Add `MPI` to your project and configure it as usual for MPI.jl (the default
   MPICH JLL works out of the box; use
   [`MPIPreferences`](https://juliaparallel.org/MPI.jl/stable/configuration/)
   to bind a system MPI on a cluster).
2. Import both packages and switch acceleration to MPI:

```julia
using Dagger, MPI
Dagger.accelerate!(:mpi)
```

`accelerate!(:mpi)` initializes MPI if it has not been initialized yet
(`MPI.Init` with thread level `:multiple`), registers one Dagger processor set
per rank, and builds the per-node topology used for local/IPC fast paths. It
uses `MPI.COMM_WORLD` by default.

!!! note "Thread support"
    Dagger uses multiple threads within each rank, so MPI must be initialized
    with `MPI.THREAD_MULTIPLE`. `accelerate!(:mpi)` requests this for you when it
    initializes MPI; if you call `MPI.Init` yourself beforehand, request
    `threadlevel=:multiple`.

## Launching an MPI program

An MPI Dagger program is a normal Julia script launched under `mpiexec` (or your
site's launcher), with one Julia process per rank. Give each rank multiple
threads so Dagger can exploit intra-rank parallelism:

```sh
mpiexec -n 4 julia --project --threads=4 my_program.jl
```

If you do not have a system `mpiexec` handy, Dagger's test helper
`test/mpi/run.jl` launches a script through the `mpiexec` that MPI.jl itself
provides:

```sh
# julia --project=<env> test/mpi/run.jl <nranks> <threads> <script> [args...]
julia --project test/mpi/run.jl 4 4 my_program.jl
```

## The SPMD execution model

Under MPI, **all ranks execute the same code that plans MPI work**. When you write:

```julia
Dagger.accelerate!(:mpi)
A = rand(1000, 1000)
DA = DArray(A, Blocks(250, 250))
```

every rank runs these lines. Dagger ensures the *decisions* made are identical
across ranks — which rank owns which chunk, the order in which tasks are
considered, and so on — so that the ranks agree on a single global plan without
any central coordinator. Actual data lives on exactly one rank per chunk (see
[Data ownership](@ref) below), and Dagger inserts the MPI sends/receives needed
to move data between ranks when a task on one rank consumes data owned by
another.

Because correctness depends on every rank agreeing, any *divergence* between
ranks (e.g. seeding an RNG differently per rank, or branching on
`MPI.Comm_rank`) can corrupt the plan. Dagger can catch such divergence early:

```julia
Dagger.check_uniformity!(true)
```

With uniformity checking enabled, Dagger hashes planning-time values and
compares them across ranks, throwing an error at the point of divergence rather
than deadlocking or producing wrong results later. This adds communication
overhead, so it is best used during development and testing; disable it
(`Dagger.check_uniformity!(false)`, the default) for production runs once your
program is known to be uniform.

The same check is available to your own code: call `Dagger.check_uniform(value)`
to assert that `value` is identical across all ranks (it hashes `value` and
compares it across the communicator, throwing if any rank differs). This is
useful for validating that data or parameters your program computes
independently on each rank really are the same everywhere — for example a size,
a seed, or a configuration value you are about to base scheduling decisions on.
Like the automatic checks, `check_uniform` only communicates when uniformity
checking is enabled (`Dagger.check_uniformity!(true)`) and the current
acceleration runs uniformly (e.g. MPI); otherwise it is a no-op that returns
`true`.

!!! warning "Keep planning uniform"
    Do not make Dagger scheduling or array-construction decisions depend on
    `MPI.Comm_rank`, per-rank random state, or other per-rank values. Generate
    data uniformly (e.g. seed RNGs identically on all ranks, or generate on one
    rank and let Dagger distribute it), and let *scopes* — not `if rank == …` —
    express where work should run.

### Rank-local eager tasks

An eager task can opt out of MPI execution with
`Dagger.@spawn acceleration=Dagger.DistributedAcceleration() f(args...)`.
It runs on a local processor outside the MPI scheduling protocol, so ranks may
submit different numbers of these tasks. The same option can be applied with
`Dagger.with_options(; acceleration=Dagger.DistributedAcceleration()) do ... end`.
Children spawned inside a rank-local task also use local execution and do not
change the IDs used by later uniform MPI tasks.

A rank-local task may consume an MPI result already owned by its rank. It must
not consume an MPI result owned by another rank: moving that result would require
matching MPI operations on ranks that did not submit the local task. MPI work
afterwards must still be planned uniformly on every rank.

This task option applies to eager tasks. It does not make an enclosing
`spawn_datadeps` region rank-local: a region planned under MPI acceleration still
requires uniform submission and dependency planning on every rank.

## A first example

A complete MPI program that builds a distributed array, mutates every block
in-place through a datadeps region, and collects the result:

```julia
using Dagger, MPI

Dagger.accelerate!(:mpi)
Dagger.check_uniformity!(true)   # optional, recommended during development

inc!(X) = (X .+= 1; nothing)

# Every rank runs this identically; Dagger distributes the blocks across ranks.
A = rand(12, 12)
DA = DArray(A, Blocks(4, 4))

Dagger.spawn_datadeps() do
    for chunk in DA.chunks
        Dagger.@spawn inc!(InOut(chunk))
    end
end

# `collect` gathers the (now incremented) blocks; the result is identical on
# every rank.
result = collect(DA)

if MPI.Comm_rank(MPI.COMM_WORLD) == 0
    @show result ≈ (A .+ 1)
end
```

Run it with:

```sh
mpiexec -n 4 julia --project --threads=2 first_example.jl
```

Note that there is no explicit communication in the program — Dagger moves each
block to whichever rank runs its `inc!` task, and `collect` gathers them back.

## Data ownership

Under MPI, a Dagger `Chunk` is owned by exactly one rank. The chunk's
handle is an `MPIRef`, which records the owning rank and (on that rank only) the
local `MemPool` reference to the actual data. On non-owning ranks, the same
chunk is a lightweight, typed placeholder: it carries the chunk's type and size
metadata (so planning stays uniform) but holds no data. When a task needs a
chunk that lives on another rank, Dagger performs the MPI transfer as part of
executing the datadeps region.

This is why array construction is deterministic: `DArray(A, Blocks(...))` assigns
each block to a specific rank using a fixed rule (see [Processor grids](@ref)),
and every rank computes the same assignment.

## Processors and memory spaces

The MPI backend mirrors Dagger's normal [Processors](processors.md) hierarchy, stamped
with rank information:

- `MPIClusterProc` — represents the whole communicator (all ranks).
- `MPIOSProc` — represents a single rank (analogous to an `OSProc`/worker).
- `MPIProcessor` — a rank-local compute processor wrapping an inner processor
  (a `ThreadProc` for CPU work, or a GPU device processor). This is what tasks
  actually run on.
- `MPIMemorySpace` — a rank-stamped [memory space](data-management.md)
  (CPU RAM, or device VRAM) used to track where data resides.

An MPI CPU task whose scope permits every default-pool thread of its rank can
run on any free default-pool thread when its function and arguments are also
compatible with every CPU thread. A scope or extension compatibility predicate
that excludes any of those threads keeps the task on the scheduler's selected
thread. `Dagger.task_processor()`
reports the MPI processor for the thread executing that query; a migratable task
can observe a different thread after yielding. Interactive threads remain outside
the CPU processor pool.

MPI activation leaves process allocator settings unchanged. Applications that
want glibc to retain freed tile buffers can explicitly call `Dagger.tune_malloc!()`;
the setting applies to the whole process and persists after MPI deactivation.

You can enumerate the processors of the cluster (useful for building scopes):

```julia
MPIExt = Base.get_extension(Dagger, :MPIExt)
procs = Dagger.get_processors(MPIExt.MPIClusterProc(MPI.COMM_WORLD))
for p in procs
    @show p.rank, p.innerProc   # e.g. (0, ThreadProc(1, 1)), (1, ThreadProc(1, 2)), ...
end
```

## Scopes: targeting ranks

[Scopes](scopes.md) constrain where a task may run. Under MPI, two scope keys select
by rank:

- `Dagger.scope(mpi_rank=r)` — any processor on rank `r`.
- `Dagger.scope(mpi_ranks=[r1, r2, ...])` or `Dagger.scope(mpi_ranks=:)` — any
  processor on the listed ranks (or on all ranks).

For example, to pin a task to rank 1:

```julia
t = Dagger.@spawn scope=Dagger.scope(mpi_rank=1) my_function(args...)
```

or to constrain a whole region:

```julia
Dagger.with_options(scope=Dagger.scope(mpi_ranks=[0, 1])) do
    Dagger.spawn_datadeps() do
        # ... tasks here may only run on ranks 0 and 1 ...
    end
end
```

Pass an optional `mpi_comm` in the scope specifier to use a communicator other
than `COMM_WORLD`.

`mpi_rank`/`mpi_ranks` compose with the GPU keyword specifiers (`cuda_gpu`,
`rocm_gpu`, etc.) — see "GPUs with MPI" below — to target a specific rank's
device, e.g. `Dagger.scope(mpi_rank=1, cuda_gpu=1)`.

## Processor grids

When Dagger constructs a distributed array, it must decide which rank owns each
block. Under MPI this assignment must be identical on every rank, so the MPI
backend supplies a deterministic default *processor grid* that maps blocks to
ranks in a round-robin (cyclic) fashion across the CPU processors of all ranks.
This happens automatically inside array constructors and inside datadeps
regions, so ordinary `DArray`/`Blocks` code "just works" and produces the same
layout on every rank.

Because block placement is deterministic and computed inside the datadeps
machinery, you generally do not need to think about the grid — but it is why
data is spread across ranks without any explicit placement calls on your part.

## Datadeps under MPI

[Datadeps](datadeps.md) is the recommended way to express in-place, dependency-ordered
computation, and it is the most fully-featured path under MPI. The API is
identical to the Distributed backend — `spawn_datadeps`, with `In`, `Out`,
`InOut`, and `Deps` annotations — but the execution semantics differ:

- Argument chunks that live on another rank are transferred via MPI before the
  consuming task runs.
- Writes (`Out`/`InOut`) update the owning rank's copy; dependent tasks on other
  ranks receive the updated data.
- The region completes only once all tasks on all ranks have finished, keeping
  ranks synchronized at region boundaries.

All of the datadeps features documented in [Datadeps](datadeps.md) — read/write
dependency ordering, aliasing of overlapping views, `Deps` for element-wise
dependency modifiers, and [Stencils](stencils.md) — are supported under MPI.

## GPUs with MPI

Dagger's MPI backend composes with its GPU backends (CUDA, ROCm, oneAPI, Metal,
OpenCL). Each rank exposes its local GPU device(s) as `MPIProcessor`s wrapping
the backend's device processor, and datadeps regions can move data between CPU
and GPU memory on any rank, and between ranks.

Load the GPU backend alongside Dagger and MPI, then switch to MPI acceleration:

```julia
using Dagger, MPI, CUDA
Dagger.accelerate!(:mpi)
```

By default, GPU processors are **not** part of the default scope — tasks run on
CPU processors unless you opt in with a scope that includes GPU processors.

The GPU keyword specifiers ([Scopes](scopes.md) — `cuda_gpu(s)`, `rocm_gpu(s)`,
`metal_gpu(s)`, `intel_gpu(s)`, `cl_device(s)`) are MPI-aware: combine one with
`mpi_rank`/`mpi_ranks` to target a specific rank's device, or — once
`Dagger.accelerate!(:mpi)` is active — omit the rank entirely to span every
rank:

```julia
# Rank 1's first CUDA device
rank1_gpu = Dagger.scope(mpi_rank=1, cuda_gpu=1)

# Every rank's first CUDA device (accelerate!(:mpi) is already active, so no
# `mpi_rank`/`mpi_ranks` is needed)
all_gpus = Dagger.scope(cuda_gpu=1)

A = rand(Float32, 8, 8)
add1!(X) = (X .+= 1; nothing)   # broadcast; scalar indexing is illegal on GPU arrays

nranks = MPI.Comm_size(MPI.COMM_WORLD)
Dagger.with_options(scope=all_gpus) do
    Dagger.spawn_datadeps() do
        Dagger.@spawn scope=Dagger.scope(mpi_rank=0, cuda_gpu=1) add1!(InOut(A))
        Dagger.@spawn scope=Dagger.scope(mpi_rank=min(1, nranks-1), cuda_gpu=1) add1!(InOut(A))
    end
end
```

To mix CPU and GPU tasks in one region, make the outer scope a `UnionScope` of
both the CPU and GPU processors the region will use (e.g.
`Dagger.UnionScope(Dagger.scope(mpi_ranks=:), Dagger.scope(cuda_gpu=1))`).

If you need finer control than the keyword specifiers give you (e.g. selecting
by device UUID), you can still enumerate processors and build an `ExactScope`
by hand:

```julia
MPIExt = Base.get_extension(Dagger, :MPIExt)

mpi_procs() = collect(Dagger.get_processors(MPIExt.MPIClusterProc(MPI.COMM_WORLD)))
gpu_proc(r) = first(p for p in mpi_procs()
                    if p.rank == r && p.innerProc isa Dagger.CuArrayDeviceProc)
gpu_scope(r) = Dagger.ExactScope(gpu_proc(r))
```

### GPU-aware MPI

By default the data plane is **host-staged**: GPU data is copied to host memory,
sent over MPI, and copied back to device memory on the destination rank. This
works with any MPI build and needs no special configuration.

If your MPI is GPU-aware (CUDA-aware / ROCm-aware / etc.), Dagger can send device
buffers directly. This is detected per backend and can be forced on or off with
the `DAGGER_MPI_GPU_DIRECT` environment variable (`"1"`/`"0"`). The relevant
hooks — `Dagger.mpi_device_direct`, `Dagger.mpi_device_sync`,
`Dagger.mpi_library_gpu_aware`, and `Dagger.mpi_remap_space` — are overridable
per backend for advanced setups.

## Skipping tasks a rank takes no part in (owner elision)

Under SPMD every rank plans every task, including tasks it neither runs nor owns
data for. `Dagger.elide_foreign_tasks!(true)` lets such a rank skip the thunk,
scheduling and placeholder execution of a task (it only takes the task id, so ids
and tags stay equal on every rank). It is off by default, and every rank must set
it to the same value at the same point of the program; changing it waits for the
tasks already submitted.

A CPU task is eligible when its result type proves host storage, its owner is
known at submission, it has no explicit tag, and this rank owns none of its
arguments. A rank scope supplies the owner; an unscoped task can use deterministic
placement at submission. Placement uses the scheduler's registered processors,
option defaults, and function/argument compatibility checks. GPU processors and
custom result types retain the normal metadata exchange. A rank-wide CPU scope
still permits execution on a free thread of that rank.

Elision applies to root-task submissions through the ordinary queue and
`spawn_bulk`. Tasks inside Datadeps regions and inside other tasks are never
elided, and neither are tasks of another communicator or tasks submitted while
`check_uniformity!(true)` is on.

The consequence to be aware of: the owner of an elided task reports only
failures. A rank that never fetches the task or consumes its result does not wait
for it and does not notice that it finished or failed; a rank that does consume
it sees the owner's error.
The task and its result handles retain that failure for repeated fetches, including
after elision is disabled. Failure state is released when its last handle dies.

## Measuring elision and metadata traffic

The counters are cumulative and local to each MPI process. Reset them at the
same program point on every rank, run a phase, and inspect each rank's result:

```julia
Dagger.reset_elision_stats!()
Dagger.reset_traffic_stats!()
# Submit and await the phase here on every rank.
placement = Dagger.elision_stats()
traffic = Dagger.traffic_stats()
if MPI.Comm_rank(MPI.COMM_WORLD) == 0
    @show placement traffic  # Rank 0's counters; inspect other ranks as needed.
end
```

`elision_stats()` reports `elided`, `own_task`, and the reasons submissions kept
ordinary planning, such as `no_owner_known`, `return_type_not_concrete`,
`syncdeps_or_restore`, and `not_applicable`. Decisions are counted during root
preparation, preplacement, or launch while elision is enabled; the function's
docstring lists every reason.

`traffic_stats()` reports `rx_msgs`, `rx_bytes`, `tx_msgs`, and `tx_bytes` for
serialized values, statuses, failures, and metadata, including argument readiness.
Receive counters include point-to-point and relay messages; send counters cover
metadata broadcasts originated or forwarded through the tree. Direct
point-to-point sends are excluded, so send and receive totals are asymmetric.
Raw array payload transfers are excluded from both. A single-rank communicator
has no inter-rank traffic. These diagnostics return `nothing` for other
accelerations.
### Omitting foreign submissions

For a task that this rank would elide, `Dagger.skip_tasks!(n)` can replace `n`
consecutive submissions entirely. All ranks must agree on the same task positions;
each position is either submitted or skipped on every rank. For example, run this
at the root task on every rank:

```julia
Dagger.check_uniformity!(false)
Dagger.elide_foreign_tasks!(true)
for k in 1:7
    if MPI.Comm_rank(MPI.COMM_WORLD) == 0
        Dagger.@spawn scope=Dagger.scope(mpi_rank=0) return_type=Int identity(k)
    else
        Dagger.skip_tasks!(1)
    end
end
Dagger.elide_foreign_tasks!(false)  # Wait for this phase before changing modes.
Dagger.check_uniformity!(true)
```

A skipped task must have a concrete host result type and a known CPU owner, no
explicit tag, and no argument data owned by the skipping rank. Its result must
never be fetched or used on that rank: skipping creates no placeholder, and
failure notifications for skipped ids are discarded. Callbacks, dependencies,
and other options that require the rank to participate make skipping invalid.
These task eligibility conditions are the caller's responsibility.

Positive counts require enabled elision, disabled collective uniformity checks,
the world communicator, and an ordered root-task call. Counts must fit the
remaining MPI tag range. Invalid calls leave task ids and eager initialization
unchanged; zero does nothing. Other accelerations treat skipping as a no-op.

## Collecting and fetching results

`collect(DA)` performs a deterministic, rank-uniform gather: it returns the full
array on **every** rank (each rank ends up with an identical copy). This is
convenient for reductions or for writing results out from rank 0.

`fetch` on a `DTask` is **collective**: every rank has to call it, and every rank
receives the value, which is broadcast from the rank that owns it. That makes it
the right tool for small results every rank needs (a scalar, a vector of
eigenvalues), and the wrong one for data that should stay where it was computed.

For the latter, pass `local_only=true`. Each rank then reads what it holds and
gets `nothing` for what it does not, without any communication -- so unlike a
plain `fetch`, the ranks may ask for different things:

```julia
t = Dagger.@spawn scope=Dagger.scope(mpi_rank=1) expensive(args...)
result = fetch(t; local_only=true)   # the value on rank 1, `nothing` elsewhere
```

Guard rank-specific output (printing, file writes) with
`if MPI.Comm_rank(comm) == 0`.

### Rebalancing chunks between ranks

A chunk's data lives on the rank that owns it, so work that is bound to a chunk
cannot move by itself. When the cost of the chunks drifts apart over time (for
example the partitions of a simulation), [`Dagger.rebalance`](@ref)`(chunks, costs)`
moves chunks between ranks. It is collective: every rank passes the same chunks
and the same `costs` (one number per chunk, equal on all ranks), computes the
same deterministic plan ([`Dagger.rebalance_plan`](@ref), which can also be
called on its own) and returns the chunks to use from now on. Tasks bound to a
chunk then use `scope=Dagger.scope(mpi_rank=Dagger.owner_rank(chunk))`. A move
copies the data, so call it only when the imbalance is worth that; `tolerance`
(default 1.05) is how far the most loaded rank may exceed the mean before
anything moves.

Three further options cover common cases. An element of `chunks` can be a tuple
or vector of chunks that must stay together (all of them have the same owner and
move as a unit; one cost per group). If ranks differ in speed, pass the costs as
work and `speeds=[...]` (one number per rank): the plan then equalises
`work / speed`, so a rank of half the speed ends with about half the work.
`move_cost` and `horizon` make a move pay for itself: a chunk moves only if the
time it saves over `horizon` steps exceeds the time the move takes.
[`Dagger.rebalance_loads`](@ref) gives the per-rank times a plan predicts.
### Collectives for the driver

Do not call blocking MPI collectives (`MPI.Allgather`, `MPI.Barrier`, ...) from
the driver while Dagger tasks may be in flight: the call parks an OS thread
inside MPI, where it runs no relay and reaches no GC safepoint, and across nodes
this can deadlock the whole rank. Dagger's versions post the non-blocking
request and wait for it with `MPI.Test` and `yield`. Each is called by every
rank, in the same order, and works without MPI as the one-process case.

- [`Dagger.barrier`](@ref)`()`
- [`Dagger.bcast`](@ref)`(x; root)`: the value of `root` on every rank
- [`Dagger.gather`](@ref)`(x; root)` and [`Dagger.allgather`](@ref)`(x)`: the
  contributions of all ranks, in rank order, on `root` or on every rank
- [`Dagger.scatter`](@ref)`(xs; root)` and [`Dagger.alltoall`](@ref)`(xs)`: one
  element per rank is sent to that rank
- [`Dagger.reduce_to`](@ref)`(op, x; root)` and [`Dagger.allreduce`](@ref)`(op, x)`:
  the contributions folded with `op` in rank order (identical bits everywhere)

Values may be anything that serializes; sizes may differ between ranks and
contributions may be empty. The reductions gather the (small) contributions and
fold them locally, so `op` can be any Julia function. MPI requires every rank to
start the collectives of a communicator in the same order, so two tasks that
communicate at the same time need different communicators (`MPI.Comm_dup`),
passed as `comm=`.

## Testing MPI code

Dagger ships a set of MPI test environments and suites (used by CI) that are a
good template for your own tests:

- CPU MPI environment: `test/mpi/env` (deps: `Dagger`, `MPI`, ...).
- GPU MPI environments: `test/cudaenv`, `test/rocmenv`, `test/openclenv`,
  `test/metalenv`, `test/oneapienv` (each adds its backend).
- CPU suite: `test/mpi/cpu.jl`. Shared GPU suite: `test/mpi/gpu_suite.jl`, driven by
  per-backend entry points `test/mpi/cuda.jl`, `test/mpi/rocm.jl`,
  `test/mpi/opencl.jl`, `test/mpi/metal.jl`, `test/mpi/oneapi.jl`.

Run a suite directly through MPI.jl's bundled `mpiexec` (no system MPI needed):

```sh
# CPU suite, 4 ranks, 2 threads each
julia --project=test/mpi/env test/mpi/run.jl 4 2 test/mpi/cpu.jl

# CUDA GPU suite, 2 ranks
julia --project=test/cudaenv test/mpi/run.jl 2 2 test/mpi/cuda.jl
```

## Rank-local task graphs

Rank-local graphs require an MPI tag limit of at least `2^22 - 1`.

Under SPMD every rank plans every task. When a phase of a program has a
data-dependent amount of work that differs per rank (building a local tree, say), the
shared graph forces all ranks to plan all of it, and the task counts have to agree.
[`Dagger.with_rank_local`](@ref) runs a block whose tasks only the calling rank plans
and runs; the other ranks never see them:

```julia
sums = Dagger.with_rank_local() do
    # a different number of tasks on every rank is fine here
    fetch.([Dagger.@spawn(sum(local_pieces[i])) for i in 1:length(local_pieces)])
end
```

[`Dagger.per_rank`](@ref)`(f, T)` hands the result over to the shared graph: every
rank runs `f()` as a rank-local graph and gets a vector with one shared chunk per
rank, owned by that rank. `T` is the element type of the result and must be given
by the caller; it is checked against the actual local value. The returned chunks
retain each owner's concrete type, domain, processor, memory space and scope.
Every rank receives the same error if any producer fails or returns an invalid result;
all producer reports are drained before shared planning can resume. Returning a chunk
from another communicator directly is invalid: return a result of the rank-local graph.

Rules for data crossing the two graphs:

- A rank-local task may read a chunk of the shared graph that this rank owns, in place.
  Datadeps also accepts these owned chunks and their views: its graph-local
  metadata retains the original storage, so aliases with the original array
  and region-end writes stay coherent without a WORLD collective.
- A shared task cannot read a rank-local chunk; use `per_rank`. This is an error.
- A rank-local task cannot read a chunk owned by another rank. This is an error.
- A scope `Dagger.scope(mpi_rank=me)` inside a rank-local block means this rank's
  processors of that graph; a scope naming another rank matches nothing.
- The graph is selected through the task-local acceleration, so tasks started with
  `Threads.@spawn` inside the block do not belong to it.

## Group task graphs

[`Dagger.with_group`](@ref)`(f, comm)` is the same idea for a communicator of `k` ranks
(made by the application with `MPI.Comm_split` or `MPI.Comm_create_group`): only its members
plan and run the tasks of the block, with their own task ids, so planning per rank does
not grow with the total number of tasks. Every member runs the same program inside the block.
The first use of a communicator is collective over its members.
[`Dagger.per_group`](@ref)`(f, comm, T)` is `per_rank` on `comm`, and `per_rank` is
`per_group` on the world. Data crosses between groups under the rules of rank-local graphs:
only a process that is a member of both and owns the chunk reads it, in place.

Each group runs a broadcast relay on a duplicate of its communicator. Call
[`Dagger.free_group!`](@ref)`(comm)` (collective, after the group's tasks are done and before
freeing `comm`) to stop it and free the duplicate; a chunk of a freed group cannot be fetched
any more (an error). A group costs a communicator and a relay task, so a group graph is worth
it when many ranks would otherwise plan each other's tasks, not for a few ranks. The ids of a
group's task and generic reference ids are limited to at most `2^22 - 1` per group,
because transmitted tags retain 22 bits. Group graphs also require an MPI tag limit
of at least `2^22 - 1`; the counter stops below `MPI.tag_ub() - 1` to reserve the
top two tags for framework agreement and setup. Exhaustion is an error; free the group and start a new one.
The first use of a communicator exchanges a small message with
every member on the tag `MPI.tag_ub() - 1` of `comm`; the application must not use that tag on it.
Uniformity checks are off inside groups, and a task of the world cannot read a group chunk.

## Task priority and the rank gate

The task option `priority` (an `Int`, default 0) orders tasks that wait for the same
processor: a higher priority runs first. It is a hint for the critical path of an algorithm, not a
guarantee, and a running task is never preempted.

Under MPI no task waits for a processor: every ready task starts at once as a Julia task and the Julia
scheduler runs them first come first served, so a flood of long tasks delays a small urgent task
submitted after it by the whole backlog. [`Dagger.mpi_rank_gate!`](@ref)`(true)` turns on a gate in
front of the function of every task a rank runs: at most `cap - reserve` ordinary tasks run at once
(`cap` defaults to the number of default threads, `reserve` to 1), tasks with `priority > 0` may also use
the reserved slot, and waiting tasks get slots by priority, then arrival. A task holds a slot only while
its function computes; while it waits for another task (`fetch`, `wait`) it gives the slot back. The gate
is off by default and costs about `1/cap` of the throughput of ordinary tasks, because one slot is kept free.

## Delegating tasks to idle ranks

With one task per tile, a rank that owns many ready tasks queues work while other ranks idle: ranks
move data, not ready tasks. [`Dagger.enable_delegation!`](@ref)`()` (collective, before the first lendable
task) lets the owner of a task lend its *execution* to an idle rank when the task is spawned with
`lend=true`. The owner keeps everything else: the result stays a chunk of the owner, ids and tags do not change,
and an exception on the thief comes back to the owner as the task's failure.

`lend=true` is a promise that the task is pure: no writes to its arguments or to globals, no `spawn`, no chunk
creation, no collectives. The thief runs the function on serialized copies of the arguments, so function and
arguments must serialize; this is not checked. Tasks with a scope, a compute scope or a tag (Datadeps tasks) are
never lent. `slots` limits how many lendable tasks a rank runs at once, and `max_bytes` keeps tasks with large
arguments at home. [`Dagger.disable_delegation!`](@ref) undoes it (collective); tasks still lent at that moment
fail with an error.

A signature default such as `Dagger.@option :lend f(Int) = true` makes the same purity
promise; an explicit `lend=false` overrides it.

`max_bytes` estimates storage of positional and keyword argument values, including
isbits values. It excludes the function and serialization framing.

## Limitations and tips

- **Keep planning uniform.** The single most important rule: every rank must
  make the same Dagger decisions. Use `Dagger.check_uniformity!(true)` while
  developing to catch divergence.
- **Use scopes, not `if rank == …`, to place work.** Expressing placement with
  scopes keeps the program uniform while still directing tasks to specific
  ranks or devices.
- **Datadeps is the primary supported model** for in-place, dependency-ordered
  computation under MPI; prefer it over ad-hoc `@spawn`/`fetch` chains for
  data-parallel workloads.
- **GPU processors are opt-in** via scopes; nothing runs on a GPU unless a scope
  selects it.
- **`collect` returns the whole array on every rank** — use it deliberately for
  large arrays, and guard rank-specific I/O with a rank check.
