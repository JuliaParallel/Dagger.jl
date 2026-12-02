# Dev benchmark integration

The branch is a final-tree integration snapshot with current master as its
single parent, rather than a replay of obsolete intermediate implementations:

- master: `c3352d72`
- original jps/dev: `7f9eb276`
- initial integration: `d34f1077`

A trial historical rebase recognized 41 patch-equivalent commits among 217
unique dev commits. Resolving the final tips once avoids repeatedly repairing
superseded metrics and scheduler implementations. Original branches are unchanged.

Preserved dev features include bounded incremental metrics, selectable Datadeps
schedulers, flat/hierarchical scheduling, deferred asynchronous regions, slot
arenas, packed stencil halos and direct collection. Preserved master fixes include
ordered uniform placement, typed vector candidate costs, dependency memoization,
dynamic-field aliasing and wrapper metadata, unkeyed-copy teardown, LU edge cases,
GPU scans, and benchmark/CI reporting corrections.

Existing public spawn, dependency-modifier, Chunk and DArray contracts remain.
Barnes-Hut should adapt its dynamic loop and priority hints to this branch's APIs;
Anna-specific APIs are deliberately absent.

## Initial validation

Julia 1.12.6, four default threads, no interactive pool:

- Package load and task fetch passed.
- Eight combinations of hierarchical, sync and RoundRobin/Ultra scheduling passed.
- Standalone Datadeps scheduling suite passed with two existing broken tests.
- Distributed scheduler suite passed: 393 checks, five existing broken tests.
- Remote deferred whole-object FullCopy writeback passed before/after-sync checks.
- Array collect, triangular copies, reductions, cumsum and ordinary GEMM passed.
- Shared 1D/2D stencil suite passed.
- Infrastructure report tests: 10 Node, 7 Python, 93 Julia assertions passed.
- Astra checked the dynamic-aliasing, unresolved-value dependency and unkeyed-copy
  teardown integrations.

A duplicate worker allocation in the merged scheduler fixture leaked unloaded
workers into a later Context. The integration fix retains master's worker helper
and dev's metrics assertions. The focused scheduler and FullCopy probes use two and one remote workers,
respectively. Broader distributed Datadeps, GPU and MPI coverage remains separate.

## Allocation observations

Each region measurement used ten warmups, GC, then the minimum of five runs.
The same flat single-write 64-element region took 776 allocations / 42640 bytes
on master and 1017 / 58144 on integrated dev. These are process-global GC counts,
including background work; the persistent context and metrics change remains
visible rather than being hidden by recalibrating bounds. This microprobe is not
a Barnes-Hut performance result.

Packed halo assembly with outputs retained in a Ref used ten warmups, GC, and the
minimum of five runs of 100 calls: old inline dev body 1600 allocations / 156800
bytes; integrated per-region function barrier 900 / 100800 bytes.

An existing rectangular self-product SYRK dimension guard fails identically on
master and original dev. Ordinary GEMM passed. GPU/MPI acceleration cross-products
are not established by these CPU checks.

## By-value slot correction

Follow-up validation exposed a dev-only gap in applying the existing NoAliasing
contract: generic/MPI moves, direct dense allocation, and slot reuse could leave
by-value inputs uninitialized or stale. These paths now preserve their initial
value and never schedule a copy into them. Reuse eligibility consumes the
completed aliasing map, avoiding collectives during unordered cache iteration.
The origin descriptor retains this contract across backend conversion.

A throwing `move!` sentinel plus changed input values across two regions passed
four checks over flat/hierarchical scheduling with one Distributed worker, and
four checks per rank with two MPI ranks. The same deeply warmed flat-region
allocation probe measured 1013 allocations / 58288 bytes (previous dev 1017 /
58144), minimum of five runs after ten warmups and GC.

## Final MPI key validation

Source-loaded core and extension descriptors now hash their logical fields with
stable layer salts. Generated element-type tags preserve distinctions without
allocating on the runtime path. The final focused probe passed 94 identity/key
checks per rank and dense deferred copyback under both flat and hierarchical
scheduling (six checks on the owner rank, four on the peer). The dev inventory
omits Anna's FieldAliasing type, which this branch does not introduce.

A controlled comparison of the same deeply warmed flat-region microprobe with
compiled modules disabled on both revisions measured 1026 allocations / 58704
bytes at `0760b485` and 1019 / 58512 after the structural hash changes (ten
warmups, GC, minimum five runs). An earlier existing-cache run reported
2989 / 171816 and did not reproduce under matched loading conditions; it is not
evidence of a hash regression. Barnes-Hut timing results remain tied to their
recorded commit and loading configuration.
