# Planning streaming DAGs

This is a design proposal. [Streaming tasks](../streaming.md) already
amortize task submission across many items. The first optimization worth
testing is batching transfers on a busy edge. Today each item makes a
separate trip through a `RemoteChannel`, even between stages on one worker.

## What the runtime does today

`StreamingTaskQueue` wraps each call in a `StreamingFunction` and registers
its stream. Before submission, `finalize_streaming!` in `src/stream.jl`
connects streaming arguments to their producers. Each stage then runs its
own `stream!` loop.

* Each iteration takes one item per streaming argument, positional first,
  then keyword. Other arguments retain their values. Distinct streams zip
  in FIFO order. Two occurrences of the same producer share an input buffer,
  so `f(x, x)` consumes pairs `(x₁, x₂)`, `(x₃, x₄)`, and so on.
* A producer snapshots its subscribers for each emission. A subscriber
  added during a blocked write starts with the next item. Each subscriber
  has a separate output buffer, channel and input buffer. Both buffers
  default to one item. A full output buffer stalls the producer, delaying
  delivery to later subscribers.
* `stream_max_evals=N` for positive `N` caps the stage at `N` calls.
  `finish_stream(x; result=r)` emits `x` and resolves the task to `r`.
  `finish_stream(; result=r)` skips the emission. Encountering an exhausted,
  closed input ends the loop without calling the function on a partial tuple.
* On normal exit the stage detaches from its inputs and closes its store.
  Existing output drains forward buffered items before closing their channels.
  With `teardown=true` (the default), `waitany` triggers cancellation of the
  region on **any** task completion, including success. A consumer can miss
  the tail. With `teardown=false`, independent stages can keep running.

## Representing a stream in Julia

Analyze the queued calls before `finalize_streaming!` installs the transport.
Give a logical task two distinct outputs, an ordered sequence of items and
its eventual task result. Label each streaming operand with its argument
position or keyword and the producer-consumer FIFO it reads. Preserve
ordinary value edges, memory effects and explicit synchronization separately.
Waiting for producer completion before starting a stream consumer can deadlock
as soon as the buffers fill.

Keep stage scope, evaluation limit, buffer type and capacities, subscriber
visibility and region teardown policy available to the planner. Choose
workers, transfer strategy and grouping in a physical plan. Julia could run
the whole plan. An optional MLIR or Reactant backend could compile a pure
item function while Julia retains flow control and cancellation.

## Candidate transformations

1. **Batch transfers.** In `src/stream-transfer.jl`, take one item, then
   pack up to a limit from items already available on that edge. Send a
   short batch immediately. Waiting to fill it can strand a sparse source
   or a join. Unpack in order. Account for space in items across both
   buffers and in-flight transfers. Flush the tail before normal close
   and check cancellation between items. Keep the single-item path when
   only one slot is available. Start with immutable, fixed-size values
   and the default buffer implementation.
2. **Fuse adjacent maps.** For `source → f → g → sink`, run `g(f(x))`
   on a common eligible processor to remove an intermediate handoff.
   Require a private, single-use edge and preserve any element conversion.
   Removing buffering can block other paths in a diamond. Start with
   isolated linear chains where reducing read-ahead preserves progress.
3. **Duplicate a cheap map.** If `expand(x)` feeds two remote consumers,
   send the smaller `x` to each and compute `expand` locally. Compare
   saved transfer time with extra compute. Keep a single source and preserve
   per-subscriber backpressure and detachment. Duplicating `rand()` would
   give the branches different samples.

Restrict all map rewrites to pure, deterministic functions
that always return one immutable item per immutable input tuple. Reject unknown
effects, task identity queries and independent stop conditions. Even a
stage with a single consumer in the queue can be visible to other code.
Callers can retain a `DTask`, cancel it or attach another region later.
Keep the original stages unless the planner can preserve those observations,
sync dependencies and logical completion events, including teardown.

### Future work on batching computation

Even with single-item transfers, a stage could evaluate `f(x, y)` on
several pairs in one vectorized kernel. After the first pair arrives, take
only complete tuples already available in FIFO order, counting repeated
operands. Cap the batch by the remaining evaluation budget and available
buffer space. Launch immediately to bound added latency. For a short batch
or final remainder, pass the actual length or use scalar calls. Require
each lane to match the scalar result and emit items in input order.

### Future work on parallel replicas

For a compute bottleneck, number complete input tuples and dispatch each
to **one** eligible replica. If item 8 finishes before item 7, hold it
until 7 has been emitted. Limit outstanding items from dispatch through
emission so a slow replica or sink applies backpressure. Keep one logical
task for cancellation, failure and completion. Fan-out duplication
computes the same item once per consumer to save communication.

## Validation

Extend `test/streaming.jl` with matched baseline and optimized runs on one
and two workers. With teardown disabled, send numbered items through a
diamond with one slow branch. Check exact sequences, repeated arguments,
unequal input lengths, a short final batch and each task's fetched result.
Delay one replica and check that every item runs once and appears in order.
Exercise capacities one and two, late subscription, failure and cancellation
while blocked. With teardown enabled, check ordered prefixes and bounded
shutdown. Assert that unsafe rewrites are rejected. Measure messages per
item, throughput, first-item latency and peak buffered items after warmup.
