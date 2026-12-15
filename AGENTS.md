# Guidance for AI agents working on Dagger.jl

Lessons learned the hard way while working on this codebase. Follow them, and
when you learn a new hard-won truth of your own, record it here as a new
lesson.

## Reviewing changes

When asked to review a change (a diff, a branch, a pull request), follow
`review/REVIEW.md`. It produces a fixed-format brief whose claims are checked
against the repository; do not improvise a different review format.

## Invariants

Rules about how Dagger is meant to be used that the code does not enforce or
state, as given by the maintainer. Code may rely on them; reviewers must not
report a change for relying on one (`review/review.py task` gives reviewers
this section verbatim). Each entry is one bullet starting with `- `.
`review/review.py promote` appends maintainer answers marked
`scope = "project"` here.

- **`execute!` is only ever called inside a Dagger task**, by the scheduler
  (`Sch.do_task`). An `execute!` method may therefore rely on task-local
  state (`get_tls()`, `sch_handle()`) without an `in_task()` guard, even
  though `execute!` is listed in the manual as a processor extension point:
  that listing is for *defining* methods, not for calling them directly.
- **A Datadeps argument whose aliasing describes no memory of its own
  (`NoAliasing`) is read-only and passed by value.** Only `In` is permitted
  for it; writing to it (`Out`/`InOut`, or a `move!`/`copyto!` into it) is
  not. A `NoAliasing` argument's slot in another memory space is therefore a
  by-value copy made by `move` (or the original argument itself, in its own
  space), never an uninitialized buffer filled by a later copy task, and
  nothing is ever copied back to it. A field dependency on a mutable object
  (`Deps(X, InOut(:value))`) is not such a value: the field is memory inside
  `X`, its aliasing must say so, and writing it is supported, from any worker
  or rank. Like any other written argument, a field written in another memory
  space is copied back to `X`'s owner afterwards.
- **Datadeps frees only slots it allocated itself.** User-provided data,
  including an argument that serves as its own slot, is freed by the user or
  by whatever originally allocated it, never by Datadeps' region-end frees.

## Lessons

1. **Record hard-won truths here.** When you discover something non-obvious
   about this codebase — a subtle invariant, a lifecycle rule, a performance
   cliff — add it to this file as a new lesson so the next agent doesn't have
   to rediscover it.

2. **Make tight commits.** One separable change per commit, with a commit
   message that explains the *why* (the cost being removed, the invariant
   being preserved). Tight commits make review and rebasing far easier.

3. **Avoid allocations when they're easily avoided.** Steady-state code paths
   (scheduling, planning, argument moves, task teardown) run per-task or
   per-argument; a single stray `Set`, closure capture, or splat there
   multiplies by the task count. Prefer reuse (pools, scratch buffers on
   long-lived state, `@reusable_vector`) and plain loops over closure
   pipelines. The `test/allocations.jl` suite enforces upper bounds — keep it
   green, and re-calibrate its bounds only for intentional shifts.

4. **Profile memory before and after.** When a change plausibly affects
   allocation behavior, measure it: deep warmup (~10 iterations plus `GC.gc()`),
   then compare `Base.gc_num()` deltas (count and bytes) over several runs,
   taking the minimum. Cite the numbers in the commit message.

5. **Consider type-stability in every change.** Check that hot-path locals
   infer concretely (`@code_warntype`, Cthulhu, or `--track-allocation`), that
   captured-and-reassigned variables aren't forcing `Core.Box`, and that
   containers have concrete element types.

6. **Use `@nospecialize` only on explicitly type-unstable paths** where the
   value does not need to be type-inspected by the compiler (e.g. it is only
   stored, passed through, or checked with runtime `isa`). Never use it where
   inference of the value's type feeds later dispatch or arithmetic — that
   just moves the dynamic dispatch somewhere less visible.

7. **Long-lived and pooled tasks must not inherit their creator's dynamic
   scope.** Julia copies `current_task().scope` (the `ScopedValues` chain) into
   every new `Task`. A task pool, a processor runner, or the eager scheduler
   task is created lazily by whichever call first needed it — often inside a
   `Dagger.with_options(...)` block — and then serves *every* later caller, so
   an inherited scope silently applies those options to unrelated work for the
   rest of the session. Clear it with `clear_task_scope!` before starting such
   a task (it can only be set before the task starts). Per-task option
   propagation is explicit (`get_propagated_options`), so these tasks want no
   ambient scope at all. Note that `task.scope` only exists on Julia 1.11+; on
   1.10 the `ScopedValues.jl` compat package hides the scope in `task.logstate`,
   so `clear_task_scope!` is version-split — always go through it rather than
   writing the field directly. The same reasoning applies to any other
   creation-time-captured state (e.g. `TaskLocalValue`s) on a reused task.

8. **A `Thunk`'s input slots hold *weak* references, so every path that skips
   creating a dependents edge must resolve the slot itself.** Input slots are
   normally resolved by walking the dependents edges
   (`schedule_dependents!` → `resolve_finished_input!`) when an upstream
   finishes. An upstream that is *already* finished gets no edge — there is
   nothing left to wait on — so nothing will ever resolve its slot, and the
   consumer keeps only a `WeakThunk`. With Thunk pooling that reference dies
   deterministically and immediately: the upstream is recycled and handed back
   out with a fresh id, so `unwrap_weak` returns `nothing` and
   `unwrap_weak_checked` asserts. Resolve eagerly, while the upstream is still
   alive and holding its result. The same applies to any future lifecycle
   shortcut: if you stop registering an edge, you have taken on the job that
   edge was doing.

9. **An exception on a pooled or detached task is a hang, not a crash.**
   Scheduler work runs on `ReusableTaskCache` tasks (whose loop only `@error`s
   a failed payload and moves on) and on bare `Threads.@spawn` (whose exception
   nobody fetches). Anything that has already been credited to
   `running_count` — or that some `fetch` is waiting on — is lost silently if
   an error escapes there, and the symptom is a session that hangs with one
   logged error, which is far harder to diagnose than a crash. Wrap such work
   so a failure becomes a *failed thunk* (`set_failed!` plus the matching
   `running_count` release), and attach the backtrace with `CapturedException`
   so the waiter sees where it actually broke.

10. **In a lock-free handshake, publish last and release last.** Where two
   sides coordinate through a single atomic counter (`ProcessRingBuffer`'s
   `count`), that counter is a *permission grant*, not a bookkeeping detail.
   The producer must fill the slot before incrementing (an incremented count
   entitles the consumer to read it) and the consumer must read the value out
   before decrementing (a decremented count entitles the producer to overwrite
   it). Getting the order wrong is invisible to assertions that only check
   counts and ranges — both sides stay perfectly self-consistent while values
   are silently lost or duplicated — and it only bites when the buffer is at a
   boundary, i.e. exactly under the backpressure the buffer exists to provide.
   Test such a structure by driving it from two real threads with a
   deliberately tiny capacity and checking the *sequence*, not the counts.

11. **Never iterate a shared collection across a point where you drop the
   lock.** Blocking calls in this codebase release and reacquire their lock
   (`wait(store.lock)`, `@lock`-guarded condition waits), and anything else may
   mutate the collection in that gap. Julia will not warn you: `Dict` iteration
   has no modification check, so an insert that triggers a rehash mid-iteration
   silently *revisits* some entries and *skips* others — measured, not
   theoretical. The revisit is the dangerous half, because re-processing an
   entry you already handled can block you on a resource you just consumed and
   hang the loop forever. Snapshot the keys into a `@reusable_vector` before
   the loop (steady-state allocation-free) and re-check membership per
   iteration; the resulting "entries added while we waited are picked up next
   round" semantics is well-defined, which the accidental version was not.

12. **Never wait by spinning on `yield()`.** Julia permanently marks a task
   `sticky` the moment it schedules any sticky task — an `@async`, which plenty
   of library code (Distributed's transport included) does on your behalf.
   `Base.enq_work` says so itself: *"XXX: Ideally we would be able to unset
   this."* A sticky task re-enqueues itself into its **thread-local**
   workqueue on `yield()`, and `trypoptask` drains that queue before it ever
   consults the multiqueue where `Threads.@spawn`ed tasks live. So a sticky
   task spinning on `yield()` stops its thread from picking up spawned work
   *ever again*, and once every default thread is spinning that way, nothing
   newly spawned can start at all — a permanent deadlock, not a slowdown.
   Spin briefly if you want a cheap hand-off, then `sleep`: only a real
   deschedule empties the thread's local queue. Two traps when testing this:
   `enq_work` places default threads at `threadpoolsize(:interactive)+1`
   onward, so pinning probes to tids `1:nthreads` leaves a default thread free
   and hides the bug completely; and the starved task's own `istaskstarted`
   flips the instant the spinners stop, so read it *before* releasing them.

13. **Keep type-stable and type-unstable paths at the right stability level.**
   If both kinds of path exist for an operation (e.g. typed kernel execution
   vs. dynamically-typed planning), consider whether they need to be
   *separate* paths: don't force the dynamic path to specialize per signature
   (compile-time explosion, tuple re-boxing), and don't erase types on the
   path where the compiler genuinely uses them (kernel invocation, argument
   moves). A function barrier at the boundary lets each side be what it is.

14. **`test/allocations.jl` measures scheduling overhead only while every
   task really is pinned.** Its bounds assume the pinned scope holds for the
   whole suite, but `allocate_array` tasks (the ones building each
   `let`-block DArray) take no `Chunk` inputs, so they carry *zero*
   data-transfer cost — nothing anchors them to a worker, and the scheduler
   spreads them the moment it can see per-processor load. The measured call,
   still pinned to worker 1, then pays to pull those chunks back, and a
   scheduler change shows up as a 5x allocation "regression" that is really
   cross-worker data movement. Build the fixtures inside the same
   `with_options(scope=...)` as the measurement. More generally: when this
   suite jumps on a scheduler change, first ask whether placement changed
   before hunting for a stray closure or box.

15. **A per-candidate term folded into a shared scalar is a no-op, and the
   tests won't tell you.** `estimate_task_costs!` compares candidate
   processors, so only terms that *differ per candidate* can change its
   decision. Accumulating one — e.g. summing every candidate's compute
   pressure and adding that total to `est_time_util` — leaves a constant
   offset that cancels out of both the comparison and the `sort!`, so the
   scheduler's ordering is bit-for-bit unchanged while the code reads as
   though the term is now considered. `test/scheduler.jl`'s cost assertions
   run against an *idle* scheduler where every pressure is zero, which makes
   summed and per-processor forms indistinguishable; a test that pins the
   term to one candidate and asserts the *other* one wins is what catches it.
   The behavioral check is cheaper still: 40 sleeping tasks over 4 workers
   land `[1 => 40]` when the term is dead and `10/10/10/10` when it is live.

16. **Only the acceleration x backend cross product exercises the data-movement
   paths, and one of the axes alone will pass while they are broken.** Two
   independent bugs in whole-object (`aliases_as_whole`) sparse tiles survived a
   green single-process-GPU suite *and* a green MPI-CPU suite, and both fell out
   the first time MPI x GPU ran. First: a host-to-device `move!` of a whole
   object only happens when tiles are *built* on the host and then placed on a
   device, which no single-axis configuration does. And such a hook must be
   defined at the `dep_mod` (5-argument) arity, because every GPU extension
   claims `move!(::TheirVRAMSpace, ::OtherSpace, ::AbstractArray{T,N},
   ::AbstractArray{T,N})` for the 4-argument form — a container method with
   unconstrained spaces is genuinely ambiguous with all of them (more specific
   in the value arguments, less specific in the space arguments), so it would
   need a tie-breaker per backend per space pair; nothing outside core defines
   the 5-argument form for arrays, and that is what every Datadeps copy path
   calls anyway. Second: `collect`'s gather tasks run wherever the caller's
   compute scope puts them, so under a GPU scope the `cat` tree runs *on the
   device* — and generic `cat` fills its output element by element, which is
   scalar indexing. Keep shared test bodies in a `test/array/*_defs.jl` file
   (as `stencil_defs.jl` and `sparse_defs.jl` do) and call them from all four
   entry points; `test/mpi/opencl.jl` makes the fourth cell cheap to run
   locally.

17. **Extensions of the same package must not reach into each other.** Load
   order between two extensions of one package is unspecified, so
   `Base.get_extension(Dagger, :MPIExt)` from another extension is a coin flip.
   When `AExt` and `A×BExt` both need to extend the same generic, declare that
   generic in core Dagger and let each extension add methods to it (see
   `inplace_mpi_parts` in `src/memory-spaces.jl`, the
   `mpi_device_direct`/`mpi_remap_space` hooks in `src/gpu.jl`, and the GPU
   processor types / `with_context` in `src/gpu.jl`). GPU×SparseArrays
   extensions import `CuArrayDeviceProc` (etc.) from Dagger and call
   `Dagger.with_context` — never `Base.get_extension(Dagger, :CUDAExt)`. The tempting
   shortcut — adding `B` to `AExt`'s trigger list — is worse than it looks: it
   makes `AExt` refuse to load at all until `B` is loaded, so MPI acceleration
   would have silently required SparseArrays.

18. **The scheduler needs DataStructures 0.19.** `Sch.jl` does
   `popfirst!(::PriorityQueue)`. That method exists only in DataStructures
   0.19; 0.18 resolves, loads, and then the scheduler throws on the first
   pop. Compat is `0.19` only — do not re-add `0.18` to satisfy a downstream
   pin. If a demo package pins 0.18, bump *that* package's compat (as the
   Jutul clone patch does), not Dagger's.

19. **Per-tile AMG can report `stats.solved` while `‖Ax−b‖` is O(1)–O(100).**
   `AMGPreconditioner` is block-diagonal: one V-cycle per diagonal tile,
   applied as Krylov `M` (`ldiv=false`). Left-preconditioned GMRES/BiCGStab
   then converge in the *preconditioned* residual. With many tiles that
   V-cycle is a weak additive-Schwarz operator, so Krylov stops while the
   true residual is huge (seen on Chan, VoronoiFVM penalty rows, and Jutul
   heat). BlockJacobi (exact tile LU) on the same layout is fine. Global AMG
   is `Blocks(n, n)` (one tile). Do not treat `stats.solved` as `Ax≈b` for
   block AMG; check the un-preconditioned residual. CG will also reject AMG
   as non-SPD — use GMRES.

21. **Reassigning a local to a value of a different type deoptimizes the
   *whole* body, not the assignment.** `arg = adopt_sparse_arg!(state, arg,
   deps)` in `_populate_one_arg!` looks like a cheap normalization, but
   inference must pick one type for `arg` over the entire method, so it
   widens to the join and every later use — `type_may_alias(typeof(arg))`,
   `supports_inplace_move`, the `ArgumentWrapper` construction,
   `get_or_make_arg_chunk!` — becomes a dynamic dispatch on a boxed value.
   The cost lands on the *common* path (the branch that never fires) and is
   invisible in a diff of the branch that does. Argument-processing code is
   per-argument per-task, so this is the worst possible place for it. Pass
   the new value forward into a function barrier instead of assigning it
   back; the callee then specializes per concrete type and the conditional
   is confined to choosing which call to make. `get_or_make_arg_chunk!`
   already exists for exactly this reason — extend the pattern rather than
   reintroducing the reassignment next to it.

22. **A re-tiling fallback needs the tile *backend*, and needs to outlive the
   call.** Making non-square-tiled operands work instead of erroring is two
   traps in one. First, allocate the destination through a tile-type-dispatched
   allocator (`allocate_tiled`): `DArray{T}(undef, part, dims)` gives dense
   tiles, so "repartition this sparse operator" silently becomes "densify this
   sparse operator" — an out-of-memory multiplier that a correctness test
   passes. A `DArray`'s type parameters do not record its tile type, so read it
   off a chunk (`chunktype(first(A.chunks))`). Second, `maybe_copy_buffered`
   frees its buffers when its body returns, which is only right when nothing
   escapes; a block preconditioner builds per-tile operators *from* the re-tiled
   tiles in tasks it never awaits, so it needs an ordinary array
   (`repartition`) whose lifetime is its own. And note that a *device* sparse
   tile supports neither end of a sub-range copy — reading it is scalar
   indexing, writing it would insert nonzeros into a CSC in place — so
   `copyto_view!` has to stage the whole thing on the host and re-upload
   through `move`, which is the one hook every GPU sparse extension already
   defines.

23. **A memory space must be keyed on the device, never on a handle that
   records current *ownership*.** `OpenCLExt.memory_space(::CLArray)` looked the
   buffer's `Managed.queue` up in Dagger's registered `QUEUES`. That field is
   OpenCL.jl's ownership tracking, not provenance: `convert(::CLPtr, ::Managed)`
   synchronizes and then re-stamps it with `cl.queue()` whenever the accessing
   task's queue differs, and `cl.queue()` is task-local *and lazily created*, so
   the first touch from a task that never ran `with_context!` re-stamps the
   buffer with a queue Dagger has never seen. The lookup then yields `nothing`
   and `CLMemorySpace(myid(), nothing)` does not even construct — a
   `MethodError` deep inside `aliasing`, arbitrarily far from the access that
   moved the ownership, on an array that was allocated perfectly correctly.
   Nothing about the memory changed; only a mutable bookkeeping field did. Key
   on `queue.device` (matched against `DEVICES`) instead. Suspect this shape
   whenever a space lookup fails for a value that a `Chunk` already carries a
   valid space for: the chunk recorded the space once, the value is being asked
   to re-derive it, and only the second one goes through the mutable field.

24. **`similar(::DArray)` must not fetch the source tiles.** Spawning
   `similar(chunk, T, sz)` per result tile looks like the way to preserve
   sparse/GPU backends, but it is a false data-dependency: `A * A` then moves
   every tile of `A` into the allocation tasks (and those tasks have no
   concrete `return_type`). At the small sizes the dense GEMM bench uses, that
   is a measured ~2×. Use `allocate_tiled` instead — dense stays
   `DArray(undef)` (GPU processors still override `AllocateUndef`), sparse
   stays sparse zeros. `similar(chunk)` is only right when you actually need
   the source value.

25. **Vendor GPU sparse tiles do not speak SparseArrays' names, and CSC×CSC is
   not a given.** `CuSparseMatrixCSC` / `ROCSparseMatrixCSC` store values in
   `nzVal` (and `colPtr`/`rowVal`); a kernel that reaches `.nzval` works on
   host CSC and `DeviceSparseMatrixCSC` and then dies on CUDA. Use `hasfield`
   or `nonzeros`, not a hardcoded field. Separately, `A * B` of two rocSPARSE
   CSC tiles falls into LinearAlgebra's generic matmul (scalar indexing) unless
   that AMDGPU version wraps CSR SpGEMM — tile `matmatmul!` must gather to
   host CSC, as `DeviceSparseMatrixCSC` already does, rather than hoping `*`
   stays on-device. oneAPI's `zeMemOpenIpcHandle` out-param is
   `Ptr{PtrOrZePtr{Cvoid}}`, not `Ptr{Ptr{Cvoid}}`. And once a GPU processor
   type (and its `show`) lives in core so combo extensions can dispatch on it,
   the backend extension must not redefine `show` — precompilation forbids the
   overwrite.

26. **A VRAM-stamped host `Array` is not a device buffer.** Collect's MPI cat
   tree densifies every tile to `Array` (device `cat` is scalar indexing),
   and those gather tasks run on the GPU compute scope. `execute!` used to
   label the result with the *processor's* space, so a host `Matrix` sat in
   a `ROCVRAM`/`CUDAVRAM` chunk. The next hop then took same-node device IPC
   and died in `ipc_export(::Matrix)`. Stamp the result from
   `value_memory_space`, and do not select IPC unless the chunktype is a
   GPU array (`ipc_type_eligible`). Space-only `ipc_eligible` is not enough.

27. **Log emitters in tests must be count-bounded, and chunk lists must be
   memory-bounded.** A `while !stop[]` logger on every default thread will
   starve the task that flips `stop` (lesson 12) and allocate slabs until
   the machine OOMs — measured at 250GB+ virtual across leftover
   `Pkg.test` children after only the parent shell was killed. Use a
   fixed `for i in 1:N` (N on the order of a few chunks), cap published
   slabs (`MAX_CHUNKS`), and when killing a hung Julia test kill the
   whole process group (`kill -- -$PGID`), not just the `julia -e`
   wrapper. `Pkg.test` spawns a child that keeps running if you only
   SIGTERM the wrapper.

28. **`nworkers() == 1` means "this process", not "there are workers".**
   Without `addprocs`, `workers() == [1]`. `remotecall_wait` /
   `remotecall_fetch` to `myid()` deadlocks — the Distributed waiter
   never runs on the calling task. Gate broadcasts with
   `length(procs()) > 1` (then `workers()` are remote only; Dagger does
   not import `nprocs`). `_map_workers` already calls `f()`
   locally when `p == myid()`; do not reintroduce a self-remotecall
   around `enable_logging!` / `get_logs!`.

29. **Do not mutate TimespanLogging globals at another package's toplevel.**
   `@logcategory` used to call `register_category!` while Dagger was
   precompiling. Those writes land in TimespanLogging's arrays in the
   *precompile process* and are discarded when TimespanLogging loads from
   its own image; Dagger's baked `const` IDs then disagree with a fresh
   runtime registry (or collide with MemPool/tests that register later).
   Category IDs are assigned lazily on first `category_id` use. Keep it
   that way — a `const ID = register_category!(...)` at Dagger toplevel
   is not safe.

30. **Benchmark fixtures must be fully awaited.** DArray construction is
   asynchronous: if setup launches `A` and `B` but waits only for `A`, the
   timed body inherits an arbitrary fraction of `B`'s allocation and scheduling
   work. That contamination is placement- and timing-dependent, so a scheduler
   improvement can look like a multi-fold regression. Wait every fixture that
   the measured operation consumes.

31. **SPMD benchmarks need a rank-uniform sample loop.** BenchmarkTools applies
   its `seconds` cutoff independently on each process; small timing differences
   can make one MPI rank stop while a peer enters another collective sample,
   deadlocking the next benchmark. Run one sample per rank at a time, use a
   collective maximum to make the stop decision, and use a cooperatively-waited
   `MPI.Ibarrier` after per-sample GC/teardown before timing the next sample (a
   blocking `MPI.Barrier` has the same progress-engine deadlock risk as lesson
   12). Otherwise a fast rank also charges its next sample for waiting on a
   peer's preceding GC, creating large but fake timing regressions in short
   collective operations.

32. **An empty benchmark suite is a benchmark failure, not a successful no-op.**
   AirspeedVelocity adds its own `time_to_load` result, so an orchestrator that
   swallows every leaf error still emits a plausible-looking green report with
   one row. Require a nonempty manifest, and abort an SPMD run on a leaf error:
   after one rank leaves a failed operation, attempting the next collective is
   unsafe. Also treat BenchmarkTools' generated `samplefunc` as a versioned
   internal API: 1.8 changed it from a two-argument function returning a tuple
   to a four-argument function writing measurements through a `Ref`.

33. **Synchronous and asynchronous submission need different batch sizes.** A
   large asynchronous batch amortizes channel and scheduler overhead while its
   submitter overlaps with continued planning. The same batch size on a
   one-thread `BatchedEnqueueQueue` withholds every task in a short region until
   planning has nearly or completely finished, serializing planning against
   execution. This is especially costly for iterative solvers, which execute
   many small datadeps regions. Tune the two queue types independently.

34. **A benchmark script shared across revisions must probe backend capability.**
   Airspeed runs today's script against old Dagger code, and a generic suite can
   also contain a leaf unsupported by the selected backend. MPI SVD, for
   example, uses a Distributed-only processor grid and divides by zero before
   sampling. Probe optional or newly backend-enabled operations while
   constructing the suite, so unsupported leaves are absent rather than
   aborting the comparison. When an external MPI worker does abort, persist
   each failing rank's `CapturedException` before `MPI.Abort`: the first failure
   may be off rank 0 and can terminate rank 0 before it writes anything, mpiexec
   output may disappear from the parent runner's log, and a generic "worker
   exited" message discards the only actionable diagnosis.

35. **A whole-region copy owner must represent the whole copy batch.** A
   remainder can be assembled by several copy tasks from disjoint source
   spaces. Registering each task as the owner of the whole destination makes
   the last registration replace the earlier ones; a whole-region consumer
   then waits for one piece and a late copy can overwrite its result. Making
   the last task depend on every earlier copy repairs that owner invariant,
   but couples disjoint copies unnecessarily and puts the last one on the
   critical path. Represent the logical write as a batch producer instead
   (lesson 38). Registering every exact destination span is correct too, but
   is a performance cliff for halo exchange: a 64-tile stencil produced
   hundreds of megabytes of interval-tree/overlap bookkeeping and regressed
   by 7–8x.

36. **Distributed benchmark kernels must exist on every worker before
   sampling.** Defining an `@stencil` wrapper only on the driver serializes its
   generated closure to whichever worker happens to receive a tile. Globals
   used by the closure (`Clamp`, `Reflect`, etc.) can then be missing or too new
   for that worker's world age, and even successful leaves randomly pay remote
   compilation during a timed sample. Import macros/globals in one
   `@everywhere` statement, then define the macro-using wrappers in a second
   `@everywhere` statement (the import must be evaluated before remote macro
   expansion). A one-block capability probe is not a distributed warmup.

37. **BenchmarkTools sees only the driver process's allocations.** In a
   Distributed benchmark, arbitrary tile placement makes the reported bytes
   include however many payload tiles happened to execute on the driver. A
   1024² `Float64` allocation consequently varied from 2–8 MiB with no global
   allocation change, and task overhead varied with the driver's share too.
   Give Distributed benchmark fixtures a deterministic balanced proc grid (the
   array and stencil suites use `assignment=:cyclicrow` when
   `length(procs()) > 1`) so both revisions measure the same local fraction of
   the workload. Do not force that assignment under MPI: named cyclic grids are
   built from Distributed processors, and an MPI rank's `procs()` is only `[1]`,
   so the grid is empty and allocation divides by zero. Retain `:arbitrary`
   there so the MPI-aware scheduler places tiles. The reported number is still
   process-local; deterministic placement only makes the comparison meaningful.

38. **A logical copy batch must keep every physical producer in every
   dependency view.** When a `MultiRemainderAliasing` restores one whole-region
   replica from disjoint pieces, launch each copy with its own source readers
   and syncdeps, but do not let each copy rewrite the destination's whole
   `ainfos_owner`, `arg_history`, or `arg_current`. After all copies are
   launched, record one logical writer whose producer is the complete task
   batch. Expand that producer in whole-object read/write dependencies,
   historical remainder dependencies, and free-buffer syncdeps; widening only
   the live owner silently leaves history or teardown waiting for one copy.
   Keep the singleton-copy path direct so ordinary per-argument moves do not
   allocate a batch vector.

39. **Gate diagnostic work at the call site, not only inside the logger.**
   `hier_log!` checks `HIER_TIMING[]`, but Julia evaluates its arguments before
   that check. Unconditional `time_ns()` calls around per-argument aliasing and
   slot creation therefore survived with timing disabled. Gate both the start
   timestamp and the finish/event argument evaluation; a disabled diagnostic
   should not pay for the measurement it discards.

40. **Reusable scratch macros must return their declared container types.**
   `@reusable_vector` and `@reusable_dict` expand through non-const global
   `TaskLocalValue`s. Without a type assertion, their expressions infer as
   `Any` even though the runtime containers are typed: iteration, element
   stores, and closures capturing them lose that type throughout the hot loop.
   The aliasing-result scratch introduced one boxed pair allocation per
   argument this way. Assert the container type inside the macros, before
   `empty!`, rather than relying on each caller to do so. Escape the supplied
   type expressions to resolve caller-defined types correctly, and check the
   return types with `@inferred` as well as the containers' runtime types.

41. **Remote aliasing batches must seed the driver's region memo.** Phase 1
   groups arguments by owner and computes aliasing remotely, but Distributed
   RPCs do not inherit the caller's `CHUNK_AINFO_MEMO` scoped value. Keeping
   those answers only in `arg_to_ainfo` makes Phase 4 ask the owners again.
   Seed the memo when merging each remote batch, keyed by the original local
   `Chunk`/`ChunkView` and dependency modifier, not the deserialized argument
   wrapper. Keep the local/MPI path unchanged: it already fills that memo.
   A typed merge barrier also prevents `remotecall_fetch`'s `Any` result from
   erasing the result container's type in the per-argument loop.

42. **Fix the SPD fixture's destination placement, not just its input's.**
   Giving `G` a cyclic assignment does not give `G * G'` that assignment:
   `similar(G)` allocates an arbitrarily placed result. A Cholesky benchmark
   must explicitly allocate its SPD destination with the same assignment and
   use `mul!` in untimed setup, or its input layout still varies between
   samples/revisions. Keep named grids Distributed-only and leave MPI on its
   native allocator. This controls the fixture, not the measured operation:
   out-of-place multiplication and Cholesky still allocate/place their own
   outputs normally, and neither scheduling heuristics nor thresholds change.

43. **Broadcast delivery must wake only its own consumers.** One shared
   condition for all `(root, tag)` slots makes a delivery wake every unrelated
   waiter: draining 1024 tags one at a time took 395 ms, versus 3 ms with
   per-slot conditions sharing the registry lock. Create conditions only when
   a consumer actually blocks. Keep a slot alive until all its consumers have
   left, including consumers already notified but still reacquiring the lock;
   an empty FIFO alone does not mean its condition can be replaced. Heartbeats
   and shutdown still notify every slot, and an empty consumer must also check
   `running`: a consumer already woken by a heartbeat is outside the shutdown
   notification queues and otherwise goes back to sleep after the relay stops.

44. **An uncontended MPI receive needs a lease, not an event.** Uniformity
   checks made the old receive guard create hundreds of thousands of
   `Base.Event`s per sparse product, although its `(comm, source, tag)` stream
   had only one receiver. Register `nothing` for an owned stream and create
   a one-shot event only when a competitor arrives; delete the stream and
   notify that event when the owner leaves. Never reset/recycle the event:
   notified competitors can still be inside `wait`. Use explicit locked
   blocks, since the old captured `our_event` lowered to a `Core.Box`, and
   release the lease in `finally` on both serialized and in-place paths so a
   failed receive cannot strand every subsequent receiver of that stream.

45. **Task-pool capacity is not a reason to create every slot upfront.**
   Completion and placement tasks can be short-lived, but each owns a
   task-local fire cache with capacity 32. Creating all 32 tasks, channels,
   and monitors on its first dispatch pays for 31 idle slots when that caller
   dispatches only once. Initialize slots on demand without changing capacity
   or the overflow policy; 100 single-use caches fell from 75,100 allocations
   / 4,004,800 bytes to 6,800 / 296,000. Clear the dynamic scope at actual slot
   creation, run its setup before scheduling, and register each dispatch
   before publishing the payload. Finalization must skip unassigned slots.

46. **Repeated calls do not necessarily warm the option-default cache.**
   `BasicLFUCache` can immediately evict a newly inserted frequency-1 key
   when every resident key is more frequent, so a new signature keeps taking
   the default fallback after arbitrarily many warmups. Test that path with
   a full cache in a fresh task, not by changing capacity or eviction policy.
   Splat `Signature.sig` directly for non-keyword calls: splatting its
   identical `sig_nokw` view boxes the view and an iteration pair per type.
   The generic fallback also needs no specialization of its unused arguments;
   leave type-dependent user overrides untouched. A four-type cold default
   population fell from 217 allocations / 9,088 bytes to 49 / 1,792, while
   cache hits stayed at 1 / 256. Keep keyword views instead of adding a copy
   to every signature, especially signatures whose defaults are already cached.

47. **Even a typed `findmin(::Dict)` can box its result in an eviction loop.**
   The defaults LFU allocated one `(frequency, key)` tuple per eviction
   despite its concrete key/frequency types. A direct minimum-frequency scan
   removes that allocation without changing capacity, admission or eviction
   decisions. Initialize from the first dictionary entry and update only on
   strict `<` so equal-frequency ties preserve the original iteration order.
   Compare exact cache contents and frequencies against the old algorithm
   after mixed hits/misses, including zero capacity. Ten thousand repeated
   evictions fell from 10,000 allocations / 320,000 bytes to zero; cache-hit
   behavior is unchanged. Together with lesson 46, cold default population
   is 25 allocations / 1,024 bytes rather than 217 / 9,088.

48. **A BLAS method accepting GPU arrays does not make it GPU BLAS.**
   `LinearAlgebra.BLAS.gemv!` accepts `AbstractArray` inputs on Julia 1.12,
   so a direct call with `ROCArray` tiles reaches host BLAS with device
   pointers and raises `ReadOnlyMemoryError`. Restrict direct host BLAS
   calls to CPU `Array` types, as `matmatmul!` does, and dispatch other
   tile types through the backend's `generic_matvecmul!`. Test with tiles
   allocated inside the GPU scope, including transpose, complex adjoint,
   and nonzero beta across several tiles; CPU-only multiplication tests
   cannot catch this dispatch error.

49. **A distributed view needs both broadcast style and bulk staging.**
   `SubArray` does not inherit `DArray`'s broadcast style. Adding that style
   alone still leaves `Distribute` slicing the wrapper through scalar
   parent indexing. Materialize the selected region with bulk DArray
   indexing before broadcast partitioning. Keep integer-indexed dimensions
   during that copy and drop them on individual tiles: redistributing a
   generic `ReshapedArray` of a DArray also falls back to scalar indexing.
   Use nonuniform values and offset views crossing tile boundaries, with
   scalar indexing disabled, to check placement as well as dispatch.

50. **Uniform scheduling must preserve Datadeps' chosen thread.** The
   planner already chooses a rank-uniform processor, but widening its scope
   to every processor in that memory space discards the thread choice. MPI
   ignores rank-local capacity and uses a deterministic processor order, so
   every task then lands on the first thread of its rank. MPI also disables
   work stealing; it cannot repair that placement later. Retain an exact
   processor scope under uniform execution, while leaving Distributed's
   memory-space scope available for load balancing. Test both flat and
   hierarchical planners with several rounds of tasks, checking actual thread
   IDs as well as uniform processor metadata and restricted user scopes.

51. **Asynchronous benchmark workers need explicit output streams.** Julia's
   `run(cmd; wait=false)` redirects stdout and stderr to `devnull`; it does
   not inherit them as synchronous `run` does. The benchmark orchestrator
   consequently hid all worker progress and errors while CI appeared stuck
   at "Loading benchmark script" for 85 minutes. Launch both plain and MPI
   workers through `pipeline(...; stdout=stdout, stderr=stderr)` so the last
   active benchmark and any failure are visible in the job log.

52. **A missing benchmark spread is not evidence of a repeatable change.**
   AirspeedVelocity omits quartiles when a trial has one timed sample. The
   three-second CI budget included setup, teardown and GC, so even sub-ms
   kernels often produced only one sample. Treating either missing spread as
   automatically significant bypassed the other revision's measured noise:
   a broadcast trial with 0.25 ms and 2.91 ms samples became a +327% regression
   against a single 0.37 ms sample. Report such timing changes as inconclusive
   in both directions, preserve allocation gates, and budget enough wall time
   for repeated samples. Keep the classification in one place and export its
   structured results for aggregation; do not infer significance by parsing
   rendered Markdown.

53. **Performance workers must not silently enable correctness diagnostics.**
    The MPI benchmark worker copied `check_uniformity!(true)` from the test
    bootstrap. That hashes and compares planning values across ranks for every
    task and argument, so short kernels mostly measured diagnostic traffic.
    A warmed 2-rank × 2-thread matrix-vector benchmark on the same baseline
    took a median 249 ms with checks and 13 ms without; minimum allocations
    fell from 166,088 to 78,470. Use the documented production default for
    benchmarks, log the selected mode, and make checks an explicit diagnostic
    option. Keep uniformity checking enabled in functional MPI tests. Repeat
    comparisons before attributing a few noisy samples to a scheduling change.

54. **Timing verdicts need actual sample counts and independent confirmation.**
    AirspeedVelocity's flattened statistics omit the sample count, and
    BenchmarkTools' `params.samples` is a limit rather than a measurement.
    Recover counts from raw `times` arrays. A tight spread within one process
    does not measure variation between revisions' runs: require five samples
    per revision and confirm timing regressions in fresh processes with the
    revision order reversed before counting them.

55. **CPU-only scope checks must account for MPI processor wrappers.**
    `compatible_processors` under MPI includes `MPIProcessor{ThreadProc}`, so
    `all(proc isa ThreadProc for proc in ...)` rejects an all-CPU scope.
    LU's former `use_lapack_panel` check selected the per-row task
    fallback under MPI. Test backend capability through a wrapper-aware hook
    or forwarding predicate rather than the outer processor type. Increasing
    matrix size also increases that fallback's scheduling work.

56. **MPI callers must read mutable scalar status through the dependency graph.**
    A plain `Ref` used as a Datadeps argument is updated on its owning rank;
    reading the caller's original `Ref` on other ranks can return stale status.
    Submit a final scalar read with `In(ref)` inside the region, then fetch its
    uniform task result for error checks and returned factorization status.

57. **GPU benchmark scope must cover setup, probes, and the timed run.**
    Loading a GPU extension does not enable its processors by default. Apply
    the explicit device scope around both suite construction and BenchmarkTools
    execution, so fixtures and capability probes use the same backend as the
    measured operation. CPU named cyclic grids do not preserve GPU placement;
    leave GPU fixtures on the scope-aware allocator. Use Float32 for portable
    GPU coverage (Metal and some OpenCL devices lack Float64). Require one
    backend per worker: a mixed CPU/GPU specification would otherwise measure
    GPU fixtures under the CPU method label.

58. **A reused benchmark workdir must discard old response IDs.** The plain
    worker protocol starts request IDs at one for each orchestration run.
    Reusing `BENCHMARK_WORKDIR` without removing old `response_*.json` and
    `result_*.json` lets the orchestrator accept a previous run's response
    immediately, including an error that kills a healthy new worker. Clear
    protocol outputs when starting a worker; already-loaded trials remain in
    the orchestrator's result dictionary.

59. **Buildkite dependencies do not require an actual passing test.** A test
    skipped by its condition satisfies `depends_on`, so benchmark jobs that
    require successful tests need both matching skip conditions and an outcome
    check (`buildkite-agent step get outcome`). Keep GPU+MPI dependent on the
    ordinary GPU test as well as the GPU+MPI test. Aggregate reports with one
    writer, retain only sections for the same PR head, and preserve GPU sections
    when the CPU reporter finishes later. Trigger aggregate snapshots after
    each vendor completes, with a shared writer concurrency group: an offline
    vendor queue must not withhold another vendor's finished results.

60. **Validate Buildkite matrix expansion, not just YAML syntax.** Buildkite
    replaces `{{matrix}}` once. A command containing `{{{{matrix}}}}` is valid
    YAML but passes `{{array}}` to the benchmark worker, which rejects the suite
    before sampling. Check the expanded command arguments and artifact paths
    for every pipeline; parser and dependency checks do not catch this error.

61. **Resolve optional test packages before loading dependencies or starting
    workers, and share the active test project.** Installing a GPU backend can
    downgrade LLVM and Atomix after Dagger/KernelAbstractions already loaded
    them; GPUCompiler then sees the old module with the new package graph and
    fails before any GPU test runs. `Pkg.test` uses a temporary project, so
    workers must inherit `Base.active_project()`, not the repository project.
    Install optional packages in one batch before imports and worker startup.

62. **Optional language runtimes must not initialize in unrelated test jobs.**
    Listing PythonCall/CondaPkg as unconditional test dependencies initializes
    Python during `Pkg.test` precompilation, even in GPU-only jobs. A Python
    library discovery failure then aborts Metal tests before the runner starts.
    Install those packages before imports only when the Python suite is selected;
    default CPU runs still select that suite, and GPU runs do not.

63. **Python setup failures can come from two independent upstream regressions.**
    CondaPkg scans every environment in `LOAD_PATH`, including optional global
    and stdlib environments whose `Project.toml` may not exist. CondaPkg 0.2.37
    tries to open those files and fails before Python initialization (fixed by
    JuliaPy/CondaPkg.jl#235). Once resolution succeeds, PythonCall 0.9.36 can
    still fail library discovery because conda-forge's Python 3.15 separates
    `libpython` from the interpreter (fixed by JuliaPy/PythonCall.jl#839).
    Compare unrelated PR logs and check upstream releases before changing the
    test bootstrap: installing Python only for its suite does not cause either
    failure. Both fixes together pass Dagger's Python suite on Julia 1.11.

64. **Uniform eager placement must vary by task, not by ready-arrival order.**
    MPI ignores rank-local load and capacity, so sorting every task's candidates
    identically sends all plain `@spawn` work to rank 0's first thread. Rotate
    the canonical candidates using the already-uniform thunk ID, rather than
    a scheduler cursor: ready tasks can arrive in different orders across ranks.
    With input-owner affinity, rotate only that rank's candidate prefix so
    locality survives; if a scope excludes the owner, rotate the permitted
    candidates instead. Calls without a task must retain canonical ordering
    for Datadeps and processor grids. The issue #760 reproduction changed from
    16 serial tasks on one processor to four tasks on each of four processors.

65. **A dynamic candidate scan can box even an unused backend argument.**
    Calling `processor_owner_rank(accel, proc)` from a `Vector{Processor}`
    loop boxed the isbits `MPIAcceleration` once per candidate: four candidates
    added four allocations / 64 bytes per eager placement. An out-of-line scan
    with `@nospecialize(accel)` preserves runtime hook dispatch while passing
    the already-boxed backend through the loop. Only that scan boundary now
    boxes (one allocation / 16 bytes), and the no-affinity path stays unchanged.
    This is a pass-through planning argument; do not erase types needed by
    execution or arithmetic to achieve the same effect.

66. **An MPI test timeout can leave ranks in separate process groups.**
    Timing out `test/mpi/run.jl` killed its launcher but left both Julia ranks
    running; MPICH had placed each rank in its own process group. After a
    timeout, inspect rank PIDs/PGIDs and stop those groups too. Killing only
    the wrapper's group is not sufficient for this launcher.

67. **A Distributed GPU transfer must preserve the source's ownership.**
   Sending a raw device array in a slot-creation RPC deserializes it on the
   receiver while `from_proc` still names the sender. The subsequent GPU
   `move` then activates a remote worker's context locally and asserts; some
   backends cannot serialize the array in the first place. Send an owner-side
   `Chunk` and use the backend's Chunk transport instead. The same rule
   applies when fetching a remote source for in-place copies. Pin regression
   inputs and consumers to different workers selecting device 1: a GPU scope
   alone does not guarantee that a transfer actually happens.

68. **CUDA IPC must export staging memory and return an owned copy.**
   CUDA's pooled allocations cannot be exported with `cuIpcGetMemHandle`, and
   returning an imported mapping makes the receiver alias the sender's data
   and depend on its lifetime. Use the shared `ipc_export`/`ipc_materialize`
   hooks, keep the staging token on the sender until the receiver finishes,
   and release it in `finally`. Use `CUDADRV` for closing handles too: CUDA 6
   moved the driver API into CUDACore. Test repeated transfers in both
   directions and mutate the destination to verify source independence.

69. **Two GPUs of one process are not one device, and may not even be
   peers.** Several paths assumed "same worker" meant "one kernel may touch
   both buffers": the same-worker device remainder copy, `collect`'s
   in-process `cat`, and CUDA `pointer()` (which takes ownership for the
   *active* device and throws without P2P). `CUDA.pin` is also only deduped
   per context while host registration is process-wide. Key direct device
   paths on equal memory spaces, not equal workers, read addresses without
   ownership side effects, and test with tiles on two devices of one
   process: the one-GPU-per-worker suites cannot see any of this.

70. **Reading a GPU task's result needs Dagger's stream, not the caller's.**
   GPU `execute!` returns without synchronizing: the kernels are still queued
   on Dagger's per-device stream. A plain `fetch` + `Array(x)` from the
   caller copies on the caller's own task-local stream, and is correct only
   if the array library synchronizes the previous owner when another stream
   touches a buffer. CUDA, AMDGPU and OpenCL do; oneAPI does not, and it also
   copies on the *calling task's* device. A green CUDA run therefore does not
   prove the wait exists. Before reading a tile on the host, call
   `gpu_synchronize(chunk.processor)` and copy under `with_context`, on the
   chunk's owner (as `collect` does via `_collect_host_tile`). Note that
   IntelExt's hooks sync only the calling task's stream, and each oneAPI
   `execute!` runs on a fresh task, so oneAPI's own hook is not sufficient yet.

71. **Never unregister host memory from a finalizer that can block.**
   `CUDA.pin` unregisters in a GC finalizer that takes a `ReentrantLock`
   (as does `AMDGPU.Mem.unpin`, which ROCExt's finalizer used to call). When
   that lock is contended the finalizer throws "task switch not allowed from
   inside gc finalizer", the unregistration is lost, and GC frees the memory
   anyway: the range stays registered with the driver, and a later
   allocation at that address fails to register or is DMA'd through stale
   pages. Multi-GPU GEMM segfaulted a few iterations in, with a backtrace
   that blew the stack while printing (`jl_static_show` recursion) and showed
   nothing of the cause; the "error in running finalizer" lines before it
   were the only clue. (On ROCm, 2-GPU Datadeps tests segfaulted the same
   way, inside `hipMemcpyWithStream`.) CUDAExt's and ROCExt's `pin_buffer!`
   now register buffers themselves, and their finalizers only `trylock`,
   re-arming themselves on contention (which keeps the buffer alive until a
   later GC can unregister it). Anything that must run before
   memory is freed has to be finalizer-safe: no blocking locks, no yields.

72. **Two GPUs without peer access: never let CUDA.jl stage the copy.**
   Without P2P, `copyto!` between devices goes through a fresh *pageable*
   `Vector` with a synchronous DtoH: 1.4 GB/s on PCIe-attached L40S, where
   `cuMemcpyPeerAsync` (which works without peer access; the driver pipelines
   it through its own pinned buffers) reached 22 GB/s. A 4-GPU GEMM spent
   27 s per call in copies. Check `can_access_peer` before assuming a copy
   path is cheap, and measure the copy primitive in isolation first -- it
   took one 30-line script to find a 15x. (HIP does not stage this way:
   between two RX 6900 XTs without peer access, AMDGPU's `copyto!` and
   `hipMemcpyPeerAsync` both reached ~5.5 GB/s, vs 1.4 GB/s through a
   pageable host buffer, and `copyto!` blocks until the copy is done.)

73. **One stream per device serializes every transfer with that device's
   compute.** Copies enqueued on the device stream wait behind its kernels,
   and an event recorded on the *source's* stream waits for kernels that
   merely read the data being sent (a GEMM's panel owner is busy reading the
   panel it is asked to send). Peer copies now run on a per-device copy stream
   ordered only against the allocations they touch (`BUFFER_EVENTS`, fed by
   Datadeps' `writes` option), and are host-synced so every existing
   synchronization point stays valid; 4-GPU GEMM went from ~3.9 s to ~3.1 s.
   (ROCExt does the same with HIP events and `hipMemcpyPeerAsync`.)
   Bookkeeping keyed by address outlives the allocation: a peer copy's
   "already complete, skip the next write" flag, left on short-lived packing
   buffers, swallowed the first write to the next allocation at that address,
   and a later copy out of it read stale data. Name the task the skip is for
   (`filled_by`), or keep entries to plain events.
   Two traps found on the way: Datadeps spawns copy tasks `meta`, so
   `execute!` sees `Chunk`s, not arrays (unwrap before classifying, or every
   copy looks like an opaque argument and falls back to whole-stream waits);
   and `unsafe_free!` tasks hand you a freed array (check `data.freed`).

74. **Level Zero IPC handles cannot be serialized between processes.** Intel's
   opaque `ze_ipc_mem_handle_t` includes a process-local file descriptor.
   MPI's serialized metadata copies the descriptor number, not its underlying
   resource, so `zeMemOpenIpcHandle` fails with `ZE_RESULT_ERROR_INVALID_ARGUMENT`
   on the receiving rank. A usable import needs descriptor passing, such as
   Unix-domain `SCM_RIGHTS`, before reconstructing the handle. Keep Intel MPI
   on host-staged transport until that exists; a same-node/device check or
   `DAGGER_IPC=1` cannot supply the missing descriptor. See
   https://github.com/intel/compute-runtime/issues/448.

75. **ROCm Distributed tests need a spare Julia thread for host calls.**
   AMDGPU's persistent host-call tasks poll HSA signals with
   `Libc.systemsleep` and `yield`, which can monopolize a sticky task's only
   thread (lesson 12). With one default thread the GPU suite stopped making
   progress in `hostcall_host_wait`, without an exception; with two threads
   the host-call task remained alive while the other thread continued into
   the stencil suite. Give both the driver and Distributed workers two
   default threads in ROCm CI. Increasing only the driver's thread count
   leaves remote workers exposed to the same starvation.

76. **GPU event tracking must check a chunk's acceleration ownership.**
   `root_worker_id(::MPIRef)` and MPI processors intentionally return `myid()`
   on every rank; Distributed's worker-id test therefore calls every MPI chunk
   local. A GPU copy task executes on both endpoint ranks, and recording its
   arguments then tries to unwrap the remote endpoint's placeholder and throws
   "MPIRef is not owned by this rank". Check the handle with
   `is_local(current_acceleration(), chunk.handle)` before inspecting storage.
   The existing cross-rank GPU dataflow tests exercise both endpoints; a
   Distributed-only suite cannot catch this mistake.

77. **Reduce apparent GPU ordering failures below Julia before adding fences.**
   This host's Ryzen 9600X `gfx1036` GPU with HIP 7.2 returns zeros after an
   asynchronous kernel or device copy followed by a short pause, even when
   the same stream is synchronized before reading. A native HIP C++ program
   reproduces it without Julia, KernelAbstractions, or Dagger; synchronous
   allocations and disabling SDMA do not fix it. Setting
   `AMD_SERIALIZE_KERNEL=3 AMD_SERIALIZE_COPY=3` makes that reproducer pass.
   Per-halo synchronization happened to hide the failure, but would impose
   a production cost for a host runtime problem. Use the serialization flags
   only for local correctness validation and report them with the results;
   they are not a valid configuration for performance measurements.


78. **oneMKL queue interop can fail below Dagger on Intel Xe2 GPUs.**
   With oneAPI.jl 2.9.2 and its 2025.3 support libraries, this Arc Pro B60's
   default Level Zero v2 adapter aborts with
   `UR_RESULT_ERROR_UNSUPPORTED_FEATURE` when SYCL wraps a native Level Zero
   queue for GEMM. A standalone `oneArray` `mul!` reproduces the abort; worker
   EOF errors are its aftermath. `SYCL_UR_USE_LEVEL_ZERO_V2=0` selects the
   legacy adapter and passes that reproducer. Diagnose native BLAS failures
   separately from Dagger scheduling and record the adapter used in validation.


79. **A passing GPU suite does not certify dependency finalizers.**
   Julia logs finalizer exceptions without failing the suite or its exit code.
   AMDGPU 2.8.0's `src/cache.jl` `library_state` accepts a `destroy_handle`
   callback but its task finalizer calls undefined `destroy_handle!`, producing
   an `UndefVarError` while the two-rank numerical suite passes all assertions.
   Check stderr as well as test counts, and attribute the callback to its
   owning package before changing Dagger's task or GPU resource lifecycle.


80. **Installing an external GPU compiler is not the same as selecting it.**
   GPUCompiler 1.23 defaults `GCNCompilerTarget.backend` to `:external` only
   when `AMDGPU_LLVM_Backend_jll` is already loaded, not merely installed.
   AMDGPU 2.1 on Julia 1.11 otherwise uses the embedded LLVM backend, which
   computes wrong mixed-boundary indices on this `gfx1036` host despite
   correct scalar arguments and valid-looking LLVM IR. Loading the external
   LLVM 22 backend makes the unmodified kernel compute the correct indices.
   Load it on every ROCm test/benchmark worker before kernel compilation;
   adding it only to the driver's environment leaves remote codegen unchanged.
   Keep both comparison revisions on the same backend.

81. **Small Intel MPI smokes do not validate the benchmark workload.** On this
   Arc Pro B60 with oneAPI 2.9.2, two-rank functional tests pass all 171/174
   assertions with host staging and the legacy Level Zero adapter, and the
   MPI array benchmark passes all 28 leaves at sizes 256/1024. The linalg
   worker nevertheless segfaults on `A*A` at size 1024 with 128-element tiles,
   inside SYCL's kernel-info lookup called by oneMKL GEMM. That stack identifies
   the failing native call, not its root cause. Keep Intel MPI functional tests
   enabled separately from the benchmark jobs; a green small matmul test is
   insufficient evidence to enable the larger tiled benchmark matrix.

82. **Dashboard aggregators run when logs are collected.** A `D3Renderer`
    attached to a `MultiEventLog` does not start its HTTP listener when a task
    emits an event. Call `get_logs!` to run the consumers and aggregators before
    requesting its page. A short `LogWindow` may legitimately discard every
    event emitted before a long first compilation; test the HTTP response
    independently of whether that batch still contains recent events.

83. **A log-window cutoff is a retained index, not a removal count.**
    `findfirst(timestamp >= cutoff)` names the first event that must survive;
    deleting through that index discards one valid event whenever a batch mixes
    old and recent records. Convert it to the preceding index, and use the
    full batch length only when every record expired. Apply the same removal
    count to every consumer column and deletion hook.

84. **Transport selection must cover the test harness and every extra worker.**
    Dagger, MemPool, and TimespanLogging read their transport preference before
    loading; setting only Dagger's preference or continuing to import stdlib
    Distributed in tests creates separate process registries. Import the module
    that owns `Dagger.myid` throughout the harness. Even workers launched inside
    individual tests must inherit `Base.active_project()`; bare `--project`
    selects the checkout instead and can lose DistributedNext and test-only
    dependencies. Preference tests must restore the incoming transport.

85. **Track LinearAlgebra's factorization allocation protocol across Julia versions.**
    Dagger's `_zeros(T, rhs, n::Integer)` hook keeps factorization solves over
    distributed right-hand sides distributed. Julia 1.14 now passes the
    factorization itself as the third argument. Without the matching method,
    Cholesky/QR solves silently allocate a local Array and bypass Dagger's
    distributed solve path. Forward the new protocol to the existing column-count
    method, and check both result type and values in solve tests.

86. **LU pivot chunks must match the returned factors' row blocks.**
    `_dagger_apply_ipiv_rows!` interprets every pivot chunk using the factors'
    row block size. AutoBlocks for NoPivot can therefore permute an identity
    permutation incorrectly, or run its unchecked swap kernel out of bounds.
    Pivoted LU also needs to re-tile its pivots after square-panel buffering of
    a non-square tile layout. Read the returned matrix's partitioning at that
    point: the buffering closure reassigns the captured `mb`/`nb` locals to the
    temporary square layout, so those locals no longer describe the original.

87. **Sparse benchmark fixtures need fixed placement and fixed nonzeros.**
    The sparse suite used arbitrary placement after the other suites adopted
    `benchmark_assignment()`. Driver-only BenchmarkTools allocation counts then
    changed with the driver's share of sparse tiles, even across the same
    revision. Seed sparse matrices and right-hand sides in untimed setup and
    use the shared assignment helper for both operands and capability probes.
    Keep result placement and regression thresholds unchanged; MPI/GPU fixtures
    must still use the helper's scope-aware arbitrary placement.

88. **A Finch multiply may receive a CSC destination from `similar`.**
    Dagger's generic sparse allocator does not retain Finch's tensor format.
    Forwarding such a destination to generic matmul also forwards raw Finch
    tensors to `collect`, which requires an iteration/length interface they do
    not implement. Compute the Finch result and replace the DSparseArray's
    storage; for nonzero beta, materialize the previous destination into Finch
    before accumulation. Native Finch output still uses the same path. Finch
    1.6.0 also has an independent thread-unsafe global `LogicExecutor.codes`
    Dict: cold two-thread GEMM can raise a concurrent-write assertion even when
    the one-thread-per-worker CI topology passes.

89. **Wait for scheduler teardown before removing test workers.**
    Notifying `state.halt` starts cleanup RPCs; it does not finish them. A
    one-second sleep can expire while a worker is still compiling its cleanup
    method, and removing its socket then logs a transport error after passing
    assertions. Wait on `Sch.EAGER_STATE_LOCK` until `EAGER_INIT` clears, which
    happens after scheduler cleanup, before calling `rmprocs`.

90. **Inspect peer compilation before diagnosing an MPI receive timeout.**
    The four-rank Julia 1.10 CPU suite can fail in the 4D stencil and cascade
    into later uniformity checks (reproduced as 1,433 passes and seven errors).
    Peer stack snapshots showed LLVM's `LiveDebugValues`/PHI-placement passes
    compiling planning calls while other ranks waited on uniformity or result
    broadcasts. The receive stack alone therefore does not establish a message
    ordering defect. Isolate the cold 4D stencil and inspect all ranks; changing
    planner specialization alone is not yet a validated fix, and increasing a
    timeout would not fix the underlying compilation behavior.

91. **A slow OpenCL stencil may be compiling host halo assembly.** A local
    Julia 1.11/PoCL run passes all 53 shared stencil assertions, including 4D,
    but takes 283 seconds cold: the first simple kernel takes 86 seconds and
    the 4D case another 80. A stack snapshot in 4D showed host LLVM instruction
    scheduling below `build_fused_halo`, before the device kernel runs; the
    first simple kernel instead showed GPUCompiler inference/inlining. Time
    the backend and dimension separately and inspect the active stack before
    treating silence in the combined CPU/GPU suite as a device deadlock. Also
    reproduce the CI worker topology: a single-process device pass does not
    establish that the Distributed CPU half of the same job completes.

92. **Unroll the halo tuple, not each region's construction body.**
    `_build_fused_halos` uses `ntuple(Val(NH))` to retain heterogeneous device
    view types, but inlining the view/kernel-launch body into every element
    duplicates it 80 times in 4D. A specialized, non-inlined per-region helper
    reduced an isolated cold PoCL 4D stencil from 115 to 47 seconds. Deep-warmed
    CPU and OpenCL fixtures in 2D/3D/4D retained exactly the same allocation
    counts, bytes, and inferred return types. Keep the barrier on the host
    construction path; erasing halo types or moving dynamic dispatch into the
    device sweep would break the reason for the typed tuple in the first place.

93. **Extensions must use Dagger's selected transport too.** Importing
    `Distributed.myid` or `remotecall_fetch` directly in an extension bypasses
    the transport preference. Under DistributedNext, stdlib Distributed has
    no workers, so OpenCL workers 2 and 3 both reported stdlib ID 1 and
    registered their GPU processors with owner 1. Import these functions from
    Dagger, which already selected the transport. The same rule applies to
    Python processor registration and to every GPU extension's transfer RPCs.

94. **Stencil placement must not become a kernel or planner type parameter.**
    Local halo dependencies are `DTask`s while remote ones are `Chunk`s whose
    parameters also encode processor/scope provenance. Wrapping each neighbor
    in `Read{Any}` keeps the dependency wrapper concrete without specializing
    submission on every placement pattern; execution still specializes on the
    actual arrays. Separately, local CPU Wrap halos are views but received
    regions are Arrays. Wrap received Arrays in full-range views too, or every
    local/remote mask creates another heterogeneous 80-region tuple and unrolled
    `halo_load` kernel in 4D. These are independent sources of compilation
    growth. On Julia 1.11 with three workers, CPU 4D fell from 720 to 49 seconds;
    warmed 4D allocations also fell from 217,684 / 15,401,096 bytes to
    202,918 / 13,964,416. Check both dependency metadata types and unwrapped
    value types before adding a dynamic-dispatch threshold to submission.
    Apple M2/macOS 26.7 with Julia 1.13.2 reproduces the same problem with
    CI's coverage flag and three two-thread workers: 4D fell from 200 to 31
    seconds, and the full CPU stencil suite from 310 to 117 seconds despite
    ten additional regression assertions. Native samples of the original
    driver showed LLVM dead-store elimination and alias analysis, rather than
    a blocked transport. `addprocs` inherits the coverage flag, so retain it
    when reproducing the CI compilation workload.

95. **The test project must directly declare its worker transport.**
    DistributedNext launches each worker with `using DistributedNext` in Main.
    Dagger can import a transitive dependency from its own module, but that
    does not make the package visible to Main in the active test project.
    Declaring it only in the root Project.toml therefore lets the driver load
    and every worker fail before printing its host/port. Validate with a copy
    of test/Project.toml and `JULIA_LOAD_PATH=@:@stdlib`; an ad-hoc environment
    that explicitly adds DistributedNext hides this defect.

96. **Log windows need elapsed ages, not an absolute unsigned cutoff.**
    `time_ns()` and event timestamps are UInt64 counters. On a freshly booted
    runner, subtracting a long window can underflow; constructing an older
    fixture can wrap too (GHA's counter was about 104 seconds when the fixture
    subtracted 120 seconds). Numeric timestamp ordering then retains expired
    records or drops recent ones. Compare `now - timestamp <= window_length`
    instead, and test a timestamp across UInt64 wrap explicitly so validation
    does not depend on the developer machine's uptime.

97. **A sparse indexing fallback can make ArrayDomain indexing ambiguous.**
    Julia 1.14's SparseArrays adds `getindex(::AbstractSparseMatrixCSC, I...)`.
    It is more specific in the array argument while Dagger's
    `getindex(::AbstractArray, ::ArrayDomain)` is more specific in the index,
    so ordinary `distribute(::SparseMatrixCSC, ::Blocks)` fails while slicing
    its first tile. Put the intersection method in SparseArraysExt and expand
    the domain's indices there. Test both direct sparse-domain slicing and the
    existing allocation/distribute suite on the current nightly; an older
    nightly without the fallback does not exercise the conflict.

98. **Use the public fence API in both remainder-copy transports.**
    Julia 1.14 added a sync-scope argument to the `atomic_fence` intrinsic.
    A direct one-argument call can survive precompilation and then fail when
    MPI first compiles a cross-rank remainder copy. Use
    `Base.Threads.atomic_fence()` after scattering in both the Distributed
    and MPI paths. When diagnosing MPI uniformity errors, check for an earlier
    task failure that left ranks on different operations. Compare the actual
    Julia versions behind rolling CI labels such as `pre`.

99. **`NoAliasing` does not keep a value out of Datadeps' slot machinery.**
    `type_may_alias` decides whether an argument goes through aliasing
    analysis, and it looks only at the type's *fields*: a struct holding a
    `Vector` answers `true` even when its `aliasing` method returns
    `NoAliasing()`. Such values therefore reach `aliased_object!`, whose cache
    is keyed by the aliasing value, and every `NoAliasing()` compares equal, so
    before PR #792 a second distinct argument silently received the first
    one's slot. A user declaring `NoAliasing` means "shares no memory with
    anything", not "is interchangeable with every other such value". When
    reasoning about which arguments Datadeps touches, check `type_may_alias`,
    not `aliasing`. A single-process `spawn_datadeps` with two such values
    reproduces it; it is not MPI-specific.
    
100. **An argument's write history must stay sorted by write number.**
    `compute_remainder_for_arg!` walks `arg_history` backwards and treats each
    entry as newer than the ones before it. It uses each entry both to choose
    the space a region is copied from and to choose the task that copy waits
    on. `merge_history!` used to append entries whose write number matched no
    existing entry. That put an older write through an overlapping argument
    after the argument's own newer write. For example, `InOut(A)`, then
    `InOut(view(A, ...))`, then `Deps(A, InOut(UpperTriangular))` in a new
    space: the view's write-back waited on the `A` writer instead of the view
    writer. The wrong result is timing-dependent whether the two writers share
    a space or not (with them on two workers, the history still misordered
    but no trial of 10 gave a wrong value), so do not expect a reliable
    end-to-end reproduction.
    It appeared as an intermittent MPI x CUDA failure that seemed to depend on
    unrelated precompile-workload changes, because those changes only moved
    the timing. A Distributed reproduction of the same plan failed only 1 time
    in 20. Instrumenting the history walk (entry task, space, write number)
    and the copy tasks' start and end times found it in one run. Test
    planner-ordering invariants directly on `DataDepsState`; end-to-end tests
    catch them only at whatever rate the timing allows.

101. **Make a value freeable where its payload lives, not on its handle.**
    `libc_backed` passes anything but a CPU isbits `Array` through unchanged,
    a `Chunk` included, so MPIExt's `libc_backed(mpi_endpoint_transfer(...))`
    looked like the generic slot path and did nothing: no slot transferred
    over MPI was Libc-backed, and Datadeps' region-end `unsafe_free!` released
    none of them. Nothing failed, because the uninitialized-slot path
    (`slot_may_be_uninit`) already allocates ordinary dense isbits slots with
    `alloc_libc_array`, so only transferred slots were affected (types that
    decline uninit allocation, and by-value `NoAliasing` arguments). Check a
    slot with `is_libc_allocated` on the rank that holds it, and force the
    transfer path in tests with a test-local type for which `can_alloc_uninit`
    is `false`. Receive such a payload straight into Libc memory
    (`mpi_slot_alloc`) rather than copying it afterwards; the copy leaves a
    GC-managed buffer of the same size behind, which for 16 8 MB slots per
    region was 989 MiB of GC allocation and 35 collections over 8 regions.

102. **Check TOML edit locations with the parser before inserting bindings.**
    A maintainer's multiline answer can contain a literal `[[hold]]` or
    `binding = ...`. Counting it as syntax can make the tag rewrite fail its
    round-trip check and fall back to ordinal keys, so deleting one real hold
    moves another onto the wrong finding. Parse the prefix at each candidate
    location to distinguish complete TOML from an open multiline value.

103. **In eager mode, the scheduler's root thunk counts as running for the
    scheduler's whole life.** `start_state` credits it to `running_count`, and
    it gives the credit back only after `state.halt` is notified. So
    `running_count == 0` never happens before a halt, and any wait for "all
    running work has drained" must allow for the root (`<= 1` while it is
    alive, as `cancel!`'s halt drain does via `_eager_root_thunk`). The old
    halt only looked fast because `cancel!`'s fallback pass interrupted the
    root, which released its credit; once the fallback skipped the root,
    every `cancel!(; halt_sch=true)` waited out its full 5 s timeout (PR
    #803). Note also that thunks waiting on dependencies hold no credit until
    they become ready, so `running_count` covers running and ready work only.
    Compare the root by identity and not-finished state, not by id alone:
    Thunk pooling (lesson 8) hands a recycled thunk a fresh id.

104. **Per-processor bookkeeping registered together must be dropped
    together.** The processor runner records a task's `cancel_tokens` entry
    in the same lock as its `task_specs` entry, but `DoTaskSpec` dropped the
    token only for cancelled tasks. Every normally finished task's token
    stayed behind for the processor's lifetime, and `cancel!`'s pre-running
    pass (tokens with no `istate.tasks` entry) took each one for a task that
    had not started yet: every `cancel!()` re-"cancelled" every task the
    processor had ever run, posting a discarded `InterruptException` result
    and leaving its id in `istate.cancelled` for good. Nothing visible broke,
    so it went unnoticed until `cancel!` had to report whether it did
    anything (PR #803). When code infers a state ("not started yet") from the
    *absence* of one entry next to the *presence* of another, check that
    every exit path removes them as a pair.

105. **A queued cancellation result does not yet mark the thunk finished.**
     A second cancel can acquire the scheduler lock before its result loop.
     It must recognize a cancellation already queued for this thunk, or the
     fallback posts another result and reports a cancellation it did not make.
     Hold the scheduler lock across both requests in a regression test so the
     result loop cannot make the race disappear. Reset the pending marker
     when recycling a thunk or invalidating a completed result for replay.

106. **Never leave a timer running that Dagger cannot stop on its own.**
    A background task that loops on `sleep` (or any repeating `Timer`) keeps
    libuv's event loop alive. Julia writes a package image only once that loop
    is idle (`jl_task_wait_empty`), printing a notice after 10 ms and every
    15 s after that: "waiting for IO to finish" on Julia 1.10-1.12, "Waiting
    for background task / IO / timer to finish" on 1.13 and later (match
    both when testing for it). The `errormonitor_tracked` reaper slept
    once a second until the tracked list was empty, but a downstream package
    whose precompile workload ran one `Dagger.@spawn` left the eager
    scheduler's tasks tracked forever, so its precompilation never finished
    (killed after 300 s); PackageCompiler builds are exposed the same way.
    Tasks blocked on a `Condition` or `Channel` are harmless here: they hold no
    libuv handle, and a downstream image never serializes Dagger's globals.
    Do periodic housekeeping on a path that already runs (the tracked list is
    now swept by the push that doubles it). And check what a background loop's
    *last* iteration did before removing it: the reaper's final sweep was what
    emptied the tracked list of `Task`s before Dagger's own image was written,
    and without it precompilation fails with "Task cannot be serialized". The
    precompile workload now waits for the interrupted tasks and empties the
    list itself.

107. **A wrapper lives in the host memory space unless something says
    otherwise, and may share its parent's aliasing.** `memory_space` has
    methods for device arrays, not for `Transpose`, `Adjoint` or a `SubArray`
    of one, so `transpose(X)` of a `CuArray` is a host-space argument whose
    `aliasing` is exactly `X`'s. Datadeps' aliased-object cache keys slots by
    aliasing and records a key's original in the space where it is *first*
    seen, so a region using both `transpose(X)` and `X` registers `X`'s memory
    as a host original, and the device slot for `X` -- `X` itself -- was
    recorded as a Datadeps copy and freed at region end. The same key sharing
    also handed one argument the other's slot before lesson 108's fix: a task
    asking for `InOut(A)` on another worker, after one reading
    `In(transpose(A))`, received a `Transpose`, and its write landed
    transposed in `A`. Never assume one object has one key in one space, and
    never assume a slot `f` returns is not the user's own object; check
    `slot_holds_value` before recording it for freeing.

108. **A wrapper reaches the aliased-object cache only through its leaf, and
    two arguments can share one aliasing exactly.** `transpose(A)`'s
    `aliasing` *is* `A`'s, and three places assumed one argument per aliasing
    key. `move_rewrap` cached unregistered wrappers as leaves, so `Transpose`
    and `A` shared a cache entry and one received the other's slot: a remote
    `InOut(A)` after `In(transpose(A))` got a `Transpose`, and its
    `x[1,2] += 10` landed in `A[2,1]`. `generate_slot!`'s in-place path
    returned the cache's value rather than the argument, so a copy's
    origin-space source could be the *other* argument, and the data arrived
    transposed. And `populate_ainfo!` links arguments only when an ainfo is
    new, so a second argument with an *equal* ainfo had no history and was
    "refreshed" from its stale origin over a write. Wrappers that use the
    generic struct `aliasing` (`PermutedDimsArray`, `ReshapedArray`) fail the
    opposite way: their key differs from the parent's, so as leaves each got
    a private copy of the parent's memory in a space that must hold only one.
    Any wrapper whose memory is its parent's needs the `move_rewrap` protocol
    and remainder forwarding; the cache holds only leaves. For a whole-object
    container such as `DSparseArray`, use the latest overlapping history entry
    to find the source space. Copy the aliasing root itself: a view's copy
    would update only part of the destination while marking the entire
    container current. Two gaps remain:
    `reshape(A::Array, n)` is a second *leaf* over `A`'s memory with a
    different shape, which the cache cannot tell apart without per-hit shape
    information (a collective under MPI); and `Symmetric`/`Hermitian` claim
    the whole parent while `copyto!` between them copies one triangle, so
    the protocol alone is not enough for them. Test with a remote reader
    *and* a remote writer, in both orders: in one process every slot is the
    argument itself, so none of this is visible.

109. **Disabling interactive threads needs version-specific Julia CLI flags.**
    Julia 1.10 and 1.11 reject `-t N,0`; their `-t N` already creates only
    default-pool threads. On Julia 1.12 and later, `-t N` adds an interactive
    thread, so use `-t N,0` when a subprocess requires no interactive pool.
    Test the old parser as well as modern pool placement.

110. **Report upstream failures without surviving workflow cancellation.** A
     job guarded by `always()` remains eligible after cancellation. Superseded
     PR runs were left queued on the combined benchmark summary and held their
     per-ref concurrency slots; normal cancellation left that summary queued.
     Use `!cancelled()` with the event condition for failure-reporting jobs.
     This explicit status check still permits reports after ordinary upstream
     failures, while allowing cancelled workflows to finish. Workflow-level
     policy about which refs cancel older runs is a separate decision.

111. **Specify both thread pools for benchmark subprocesses.** On Julia 1.13,
    `--threads=2` starts two default threads plus an interactive thread. A
    benchmark that records only `Threads.nthreads()` can therefore report two
    threads while Dagger revisions that register physical IDs `1:2` include the
    interactive thread and omit a default thread. Launch benchmark and
    Distributed worker subprocesses with `--threads=N,0` so the requested
    compute count also describes their physical default-thread IDs. Julia
    1.10/1.11 reject the explicit zero, so retain their bare `N` spelling,
    which already disables the interactive pool. Preserve deliberately supplied
    pool specifications. This is a benchmark topology control, separate from
    production interactive-thread placement policy. AirspeedVelocity resolves
    bare `julia` through `PATH`, so select the driver's executable directory
    around its calls before choosing version-dependent flags. Check actual
    Distributed worker versions rather than assuming a remote path matches.

112. **Enable coverage in MPI ranks, not only in their launcher.** Selecting
    `Base.julia_cmd().exec[1]` keeps the executable but drops coverage options.
    A launcher can therefore be instrumented while the extension exercised by
    every rank reports zero hits. Forward the enabled mode/path and merge the
    PID-qualified rank reports.
    
113. **Threaded test RPCs need ready peer connections.** Julia 1.11's stdlib
    `Distributed` creates its lazy peer condition on the worker's initial
    thread; the first peer RPC from another thread can throw `lock must be
    held`. Start test workers with the supported `lazy=false` option and
    exercise their first peer RPC before other tests warm it. This configures
    the fixture; the cold lazy path remains an upstream stdlib issue, and
    production transport defaults must stay unchanged. Every test worker addition
    must use the same setting: both transports reject mixing lazy and eager
    workers in one cluster.
    
114. **LU singularity is an exact zero-pivot condition, not an epsilon test.**
    The fallback pivot search marked a nonzero column maximum at or below
    `eps(T)` as singular, rejecting an invertible matrix merely because it
    was scaled down. The CPU LAPACK panel path already uses exact zeros and
    therefore hides this error in ordinary CPU factorization tests. Exercise
    the fallback search directly with tiny nonzero and true-zero pivots,
    including off-diagonal candidates and later panels; retain the first
    global zero column once it has been recorded.

115. **A version fallback must preserve Dagger's keyword contract.**
    Julia 1.9/1.10 lack LinearAlgebra's `_check_lu_success`, but replacing it
    with unconditional `checknonsingular` also discards `allowsingular=true`.
    Honor that flag before raising a positive pivot error, and retain the
    global singular-column metadata. Check the public distributed LU call
    on the older runtime: modern-runtime tests only exercise the other branch.
    
116. **A backend's generic scan and native product scan may initialize
    differently.** AMDGPU and oneAPI default generic `accumulate` to a zero
    initializer, even for multiplication; their native `cumprod` supplies the
    product initialization. Lowering every product partition to generic
    `accumulate(Base.mul_prod, ...)` therefore turns it into zeros. Use the
    native product operation for partitions without an explicit initializer,
    retaining the explicit initializer only on the first partition and the
    existing carry combination afterwards. Preserve small-integer promotion
    when choosing the native operation: generic `*` and `Base.mul_prod` are
    different contracts. This does not supply a generic scan initializer:
    without one, every independent scan lane starts from its own first value.

117. **Validate the private GPU compilation cache before blaming a change.**
    With an incomplete private cache, `--compiled-modules=existing` produced
    `LLVM.Interop.pointerset` InvalidIR errors even for a tiny broadcast in a
    pinned Julia 1.11.9 / AMDGPU 2.1.0 environment. Allowing normal precompilation
    into that private depot made the unchanged scan probe run: three controls
    passed and three genuine numerical scan failures became visible. Package
    sources and versions were unchanged. This does not make existing-only mode
    universally invalid; it means a clean backend copy/kernel preflight and a
    coherent private cache are prerequisites for interpreting a compiler error.
    Never repair this by modifying installed package caches or disabling GPU
    validation, and keep backend-only preflight and Dagger integration in
    separate processes to isolate process-level state during diagnosis.
    
118. **Span offsets must use the backend's address domain.** An array's
    `pointer` need not convert to an integer: Metal before 1.10 returns an
    opaque `MtlPtr`, while its `data_address` method supplies the numeric
    address already used by aliasing. Use that same hook for span descriptor,
    gather and scatter base addresses. A remote `MethodError` can retain the
    opaque handle in its arguments and then fail again during exception
    serialization, hiding the original conversion error. An opaque-pointer
    CPU fixture can protect the address-hook contract; it does not replace
    native backend validation.
    
119. **Choose GPU test scalar types from the selected device's capability.**
     A backend can expose both Float64-capable and incapable devices. A
     Float32 array with a `0.0` scan initializer widens to Float64, so a test
     can fail before reaching its intended value assertion. Query the actual
     device inside the task's GPU scope. Level Zero's module capability bits
     belong to `module_properties(device).flags`; `fp64flags` instead holds
     arithmetic properties, so applying a module mask there can pass by
     coincidence. Test those fields with different values. Keep the Float64 case on capable hardware and run the same
     behavioral assertion with a supported initializer elsewhere; a vendor-wide
     skip loses coverage on devices that support it.
 
120. **`type_may_alias(T) == false` is a promise, and a non-concrete field
   cannot make it.** Datadeps passes such values through untracked, with no
   reader/writer ordering. `type_may_alias` used to answer `false` for any
   abstract, `Union`, or untyped field type, so `struct Box; v::AbstractVector;
   end` was silently untracked: an `In(b)` reader ran concurrently with the
   `InOut(b)` writer and saw the old data, while the same struct with
   `v::Vector{Float64}` was ordered correctly. Such a type must be checked per
   value (`type_alias_depends_on_value` / `value_may_alias`). And a tracked value
   with *no memory spans* is a hazard in its own right: its aliasing carries no
   address, so every such value has an equal aliasing (`NoAliasing`, an empty
   `CombinedAliasing`), and the aliased-object cache, keyed by aliasing, hands one
   argument's slot to the next. Under MPI, `S(1)` and `S(2)` of `struct S; x;
   end` reached tasks as `S(2), S(2)`. Pass span-less values through untracked
   rather than giving them slots. The ordering bug reproduces with threads in
   one process; the slot collision reproduced only under MPI.

121. **Equal memory spans can belong to different argument values.** With
   default aliasing, `Part(1, v)` and `Part(2, v)` of
   `struct Part; id::Int; data::Vector{Float64}; end` have the same spans.
   An `In(Part(2, v))` reader correctly waited for an `InOut(Part(1, v))`
   writer, then received `id == 1` because `aliased_object!` reused the
   writer's entire `Chunk`. This reproduced on one process with both
   Datadeps planners. Slot reuse must preserve wrapper metadata while
   sharing the backing storage. A guard for `NoAliasing()` alone does not
   address this case, and it cannot restore dependencies for buffers hidden
   by an `aliasing` override that returns `NoAliasing()`.

122. **An untracked argument needs an empty dependency range.** A placeholder
   `DataDepsTaskDependency` with both flags false still constructs an
   `ArgumentWrapper` and checks its identity hash across MPI ranks. Two ranks
   can hold equivalent `Part` values with vector fields and produce different
   hashes, so `check_uniformity!(true)` rejects a plain input even when
   `type_may_alias(::Type{Part}) = false`. Keeping `TaskArgInfo.arg` with an
   empty range avoids the check and lets normal task transport pass the
   argument through. Both planners passed a two-rank probe with plain values
   and upstream task results produced on the opposite rank.

123. **Julia's internal mutability does not identify Datadeps metadata.**
   `DataType` is mutable internally, but `Type` values are read-only, by-value
   Datadeps arguments. Treating every mutable field as interchangeable backing
   storage therefore lets `Box(Float64, v)` reuse `Box(Int, v)`'s header. Compare
   `Type` and `Symbol` values by identity and other nonaliasing metadata by
   value before skipping mutable payload contents. Register storage-sharing
   wrapper headers through the existing `move_rewrap` protocol.

124. **A span-presence question must not materialize span vectors.**
   `memory_spans` constructs vectors for core aliasing shapes, and combined
   aliasing also copies child lists and concatenates their spans. Calling it
   solely for `isempty` on every dynamic-field argument doubled a measured
   1000-call `value_may_alias` probe from 3000 allocations / 112000 bytes to
   6000 / 224000. Recurse through core shapes with `aliasing_has_memory`, while
   retaining `memory_spans` as the extension fallback. Preserve its exact
   emptiness semantics: a zero-length contiguous span is still one span, but
   a strided view with an empty outer dimension has none.

125. **A Chunk's space label describes the wrapping process, not the data a
   handle points at.** Datadeps takes an argument's origin space from
   `memory_space` of the Chunk it tracks. `tochunk(x)` labels that Chunk with
   the *wrapping* process's space, which is right for a value but wrong for a
   handle to data elsewhere: a `ChunkView` of a chunk on worker 2, wrapped on
   worker 1, claimed worker 1's space. Two failures were stacked. Slot
   generation unwrapped the inner chunk on worker 1 (an ownership assertion);
   routing that unwrap to the right worker alone turned the crash into a
   silent wrong answer, because the planner still treated worker 1 as home,
   so the write-back landed in a copy there and the original never changed.
   Keep such handles raw (`datadeps_arg_wrap`) so their own `memory_space`
   answers. Test them with data owned by a worker *other than the spawner*,
   and check the original afterwards: with owner = spawner both labels agree
   and every version passes.

126. **Iterating a DataStructures `PriorityQueue` is a sort.** Its default
   `iterate` is *ordered*: it copies the heap and its index and pops every
   entry, allocating O(n) and costing O(n log n). `cancel!` looped
   `for (spec, _) in queue` on every processor for every task it cancelled,
   which with the thunk-table scans made cancelling 10,000 queued tasks one
   at a time take 73 s. Look an entry up by key instead (`TaskSpec` compares
   by thunk id, so a probe spec works), or iterate `pq.xs` when order does
   not matter. Count visited entries with an opt-in `@opcounter` to test
   scaling without timing anything.

127. **Escalating a graceful cancellation to `force=true` is not
   deterministic, in two ways.** First, it must find the task: a graceful
   cancellation finishes the thunk, which clears `running_on`, while its
   Julia task keeps running. `cancel!` then contacts every worker running
   *some* task. That always includes worker 1, which runs the eager root
   thunk, but misses a remote worker whose only occupant is the cancelled
   Julia task; there the escalation is neither delivered nor reported (as of
   PR #879, and on master before it). Second, even once found, it is a
   cross-thread `Base.throwto` from a spawned task, which interrupted a
   sleeping task in only 1 of 4 trials on master. A test on worker 1 can
   assert that the escalation is *reported* (by the warning), not that the
   interrupt arrives; do not generalize it to other workers. Also, when a
   test fixture blocks worker 1's first thread with gated tasks, create any
   unpinned task it needs first: the scheduler may queue it behind the gate,
   and the test then hangs in `fetch` with no error.

128. **Autotuning scores a complete configuration, and inactive grid axes still
    consume a proposal.** A whole-application runtime cannot credit each site's
    candidate independently: combining those minima can produce a layout that
    was never measured. Keep the winning choices together. A branch may reveal
    an additional tuning site only under one candidate; when enumerating its
    expanded grid, record the *proposed* indices, including inactive sites.
    Recording only observed indices retries an inactive combination forever
    and never reaches the branch's remaining candidates. Random trials need
    not populate indices for inactive sites at all.

129. **Native backtraces are cache keys, not persistent tuning identities.**
    Resolving every allocation's stack repeatedly cost more than a small GPU
    matrix product itself. Cache resolved traces by raw return addresses inside
    the process, with bounded trace/context caches, but save choices under
    source/callsite fingerprints: addresses change on recompilation and restart.
    Julia 1.12 stack frames can carry a `Core.CodeInstance`, whose `def` is the
    `MethodInstance`; earlier versions provide the `MethodInstance` directly.
    A tracer that handles only the latter silently discovers zero tuning sites.
    Inlined frames have `linfo === nothing` on both Julia 1.10 and 1.12;
    normalize physical and inlined frames to the same source/function/line
    identity. Otherwise a small benchmark can discover no sites at all, or
    training and replay disagree solely because the compiler inlined a helper.

130. **A shared tuning registry must not widen custom decisions' return types.**
    The registry stores tuple/symbol layouts alongside indexed custom choices.
    Returning that field's union through `autotune_decide((16, 32, 64))` made
    the threshold infer as `Union{Nothing,Int,Symbol,Tuple}`, even with tuning
    disabled. Assert `eltype(choices)` at the public boundary so numeric
    thresholds and homogeneous kernel arguments remain concrete; exercise
    both tuple and vector choices with `@inferred`.

131. **`__init__` must not read the source tree, and identities computed there
    are paid by every user.** `@__DIR__` is a string baked in at precompile
    time; in a relocated depot, a container copy of `~/.julia` or a
    PackageCompiler app it names a directory that no longer exists. Autotuning
    once hashed every file under `src/` and `ext/` from `__init__` to build its
    code identity, outside any `try`, so `using Dagger` failed with
    `IOError: readdir(".../ext")` and every load paid ~20 ms for a feature most
    sessions never use. Use the package version plus the manifest's
    `git-tree-sha1` (read with Base's loader internals, no Pkg), compute it on
    first use, and make failure degrade the feature rather than the load.
    Reproduce by precompiling a copied tree and renaming its `ext/`: Julia
    still loads the package (only its extensions fail), so the failure
    observed is Dagger's own.

132. **A fresh-process preferences test needs an environment, not a
    manifest.** Base applies the `LocalPreferences.toml` of every environment
    in the load path whose project names the package, under `[extras]` as well
    as `[deps]`, and `Preferences.set_preferences!` writes to the active
    project. A temporary project with only `[extras] Dagger = "<uuid>"`, active
    and first in `JULIA_LOAD_PATH` ahead of the parent's `Base.load_path()`,
    therefore isolates preferences while Dagger loads from the parent's
    environments. Fabricating a manifest entry instead ties the test to the
    active manifest's contents and fails whenever it is stale. When a test
    rewrites a TOML file that Base has parsed, replace it (`mv` a new file)
    rather than writing in place: Base's TOML cache revalidates on inode,
    mtime and size only.

133. **A tuning deadline relative to the default's runtime must not see
    compilation.** The default configuration is usually already compiled
    (the application ran before training), while a new configuration still
    compiles on first use, often on workers that never ran that code. Ten
    times a warm default of a few milliseconds is far shorter than that
    compilation, so a ratio-only deadline cancelled the new layouts' first
    allocations and rejected them spuriously. Holding the first evaluation to
    the default's *first* evaluation is not enough either, because that
    evaluation was warm too. Give each configuration's first evaluation an
    absolute `compile_allowance`. And remember that `cancel!` is cooperative:
    a cancelled trial's running task bodies keep running, so evaluation now
    waits for them (untimed) before teardown and the next trial; only the
    trial's outcome is cut short. A benchmark that keeps
    a cancelled trial's arrays then fails on `collect` with an
    `InterruptException`, which is how the spurious rejections showed up.

134. **"Forget what was learned here" must be an entry, not a deletion, when
    lookups fall back and loads are lazy.** Autotuning replay tries the
    longest trained call-path prefix first, and restore runs on first use
    and keeps only keys absent from the process. A training session that
    withheld adoption used to delete its paths' entries. That let a choice
    trained on a shorter prefix take over the path whose own training had
    just kept the defaults, and, when training was the process's first use,
    let a later restore bring back the deleted saved choice (with nothing
    dirty, the exit hook did not save the removal either). An explicit
    default entry is both a precedence answer and a tombstone. Test the
    restore half in a fresh process whose first use is training; a test that
    restores at its start cannot see it.

135. **Precompilation runs `atexit` hooks, so an exit hook must check
    `jl_generating_output`.** A downstream package's precompile workload that
    trained wrote `LocalPreferences.toml` from the image build. To test this,
    precompile a throwaway package into a temporary first depot. Put its
    implicit-environment directory *last* in `JULIA_LOAD_PATH`: Base resolves
    a package's dependencies only in the environments up to the one the
    package was found in, so a package directory placed first cannot see
    Dagger ("is required but does not seem to be installed").

136. **A gracefully cancelled `DTask` is finished before its body is.**
    Graceful `cancel!` posts an `InterruptException` result at once, so
    `wait`/`fetch` on the `DTask` return while an already-running body keeps
    going and keeps its processor busy. To wait for the body itself, poll
    the processor state: `DoTaskSpec` removes the thunk id from
    `istate.tasks` when the body returns. Do not wait on the `Task` stored
    there: it may come from a reusable pool and outlive the body. Autotuning
    measured the next trial alongside a cut-off trial's leftovers until it
    waited this way.

137. **Julia names every relative source file `./name` in stack frames.**
    Base's files (`./boot.jl`), and also `./REPL[1]`, `./none` (`-e`) and
    `include_string` names, share the prefix, while `Method.file` has none
    (`REPL[1]`). Inlined frames carry no module, so "starts with `./`" is
    not a Base test: it silently dropped every small REPL-defined entry
    point. Check the name against Base's source directory instead, and
    normalize before comparing a method's file with a frame's.

138. **Keys computed independently on every rank must not contain anything
    rank-local, and neither may their validation.** Under MPI, autotuning
    decides on every rank from identical tables, with no message per decision,
    so a key is only useful if every rank computes the same one. Absolute paths
    matched 0/16 between two ranks running the same script from two
    directories (also the case for a relocated depot). Identify a frame by its
    project-relative file name, function and line, and keep content hashes as
    a validity check keyed by those names, resolved back to a local file when
    restoring. Restore must be collective too: rank 0 sends its saved data and
    every rank keeps only the entries all ranks validate, or one rank's missing
    file silently changes its replay. The project-root cache is never
    invalidated, so a test that creates `Project.toml` in a directory it has
    already looked up sees the stale answer: create the fixture first.

139. **After a rank-local failure, a collective must outlast its peers'
    deadlock timers, and must check that the ranks still agree.** A rank that
    fails inside an autotuning evaluation reaches the outcome gather at once,
    while its peers may wait inside the benchmark on a collective it skipped
    until `JULIA_DAGGER_MPI_TIMEOUT_PERIOD` fails them. With the same timeout,
    the failed rank's wait can expire first, so the ranks throw different
    errors and some never reach the outcome. The autotuner's collectives use
    three times the timeout. And a clean finish proves nothing: a rank that
    raised `AutotuneFailure` before an allocation its peers made leaves them
    with different thunk ID counters, and the next evaluation would then use
    mismatched tags. Comparing `ID_COUNTER[]` (and a digest of the decisions)
    at every outcome is one integer per rank; treat any difference as fatal on
    every rank. In test code, note that `@test_logs` turns an exception from
    its expression into a test error instead of propagating it: catch inside
    the expression when the exception itself is under test.

140. **A fixed-size comparison of medians is not a confirmation, and a
    sequential test has two traps of its own.** Autotuning's old confirmation
    adopted a winner whose median over 5 alternating pairs beat the default's
    by the 5% margin. Simulated with lognormal noise per evaluation, that
    adopted *equally fast* configurations in 25% of sessions at 10% noise and
    37% at 20%, which matches the noise adopted on AWS. Testing the pairs'
    ratios sequentially (sign test, stop when resolved) fixes that, but
    checking after every pair at a nominal 5% level gives ~13% error over a
    30-pair round: derive the per-check level from the whole-round error,
    computed exactly over the sequential procedure (`_autotune_confirm_bounds`).
    And once a round stops early because adoption is out of reach, the cap
    may never be reached at all (with the defaults every round resolves by
    pair 29), so a test that expects "unresolved at the cap" must construct
    a sequence that stays open, from the bounds themselves. Verify such
    rules with the real implementation fed scripted or seeded pairs, not
    with end-to-end timing, which is too noisy to assert on.

141. **A batch `cancel!` is targeted only while the scheduler knows every
    task in it.** `cancel!(tasks)` looks each task up by id, but a task it
    cannot find (not submitted yet, or already collected from the thunk
    table) makes it fall back to scanning every task and every worker, which
    is the quadratic cost the batch exists to avoid when a caller cancels in
    pieces. Filter to `istaskstarted(t) && !isready(t)` first, as the
    autotuner's deadline does; a task recorded by a task queue before its
    upstream queue submits it is exactly such an unknown task. And when you
    time a cancellation, separate its first use: compiling the batch path
    took ~1 s, against ~30 ms to cancel 4000 queued tasks once compiled, so
    a single cold cut-off reads as "cancellation is still slow".

142. **A user extension point on the allocation path must return a concrete
    type to Dagger.** `build_procgrid` infers as
    `Union{Nothing,BlockedProcGrid{N},CyclicProcGrid{N}}`, and every
    `DArray` allocation, tuned or not, specializes on that small union.
    Letting a user placement (`autotune_place`) hand back an arbitrary
    `AbstractProcGrid{N}` would widen it to an abstract type and turn every
    allocation's grid handling into dynamic dispatch, a cost paid by code
    that never uses the extension. Call the user hook behind an `@noinline`
    barrier and convert its result there (a processor array becomes
    `CyclicProcGrid(vec(procs), size(procs))`, which assigns the same tiles
    a dense grid of that array would). Pin the inferred return type in a
    test (`Base.return_types(Dagger.build_procgrid, ...)`), since a widened
    union passes every functional test. The same holds for any hook reached
    from replay: the generator behind `autotune_block_candidates` runs only
    on a cache miss, so its dynamic call never reaches a cache hit.
