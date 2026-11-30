# Heterogeneity

Do the code paths support CPUs, GPUs, local execution and distributed execution?

## Establish

Fill in this grid for the changed behavior. Each cell is one of: **works** (traced or tested), **breaks**
(cite the line), **falls back** (works, but through a slow host or generic path; cite it), **not
applicable** (say why), **unknown**.

| | CPU | GPU (each vendor that matters) |
|---|---|---|
| one process, threads | | |
| Distributed workers | | |
| MPI ranks | | |

1. Trace the changed code along each axis. Where does data live (`MemorySpace`), which `Processor`
   executes, and how does data get from one to the other (`move`, `move!`)? A path "supports GPUs" only
   if device data stays on the device, not if it survives by copying to the host.
2. List every assumption that pins the code to one cell: a concrete processor or array type, host-only
   functions, scalar indexing, `myid()`/worker-id arithmetic, serialization of something that cannot be
   serialized (device handles, pointers, closures over them), a single device per process.
3. For "unknown" cells, say what test or run would settle them.

## Read the evidence

- `/checks/configs`: which CI configurations ran. `absent` is not a pass. GPU jobs run only
  `test/gpu.jl` and `test/array/stencil.jl`, so a green GPU job says nothing about other suites.
- `/backends/families`: vendors touched and siblings not touched.
- `/tests/entrypoints_changed`: whether MPI, GPU or shared test bodies were extended.
- Flags `nworkers-gate`, `myid-is-one`, `backend-type-in-core`, `allowscalar`,
  `concrete-processor-check`, `host-materialization`, `concrete-array-signature`, `raw-julia-task`,
  `finalizer`.

## Verdicts

- **pass**: every applicable cell is "works", each backed by a passing CI configuration that reaches the
  changed code or by a trace you cite.
- **concern**: some cell falls back to a host or generic path, or is unknown but plausibly fine; nothing
  breaks.
- **fail**: an applicable cell breaks, or new code is correct only on the cell it was developed on.
- **na**: the change is confined to one backend's extension and does what that backend needs (then
  *Genericity* asks whether it should have been confined).

## Dagger-specific

- Only the acceleration × backend cross product exercises the data-movement paths; MPI-CPU green and
  single-process-GPU green together do not imply MPI × GPU works (AGENTS.md lesson 16). Shared test
  bodies belong in `test/array/*_defs.jl`, called from all four entry points.
- `nworkers() == 1` means "this process"; `remotecall_fetch` to `myid()` deadlocks (lesson 28).
- CPU-only scope checks must account for MPI processor wrappers (lesson 55).
- A memory space must be keyed on the device, never on a handle that can be recreated (lesson 23). Two
  GPUs in one process are not one device (lesson 69). A VRAM-stamped host `Array` is not a device buffer
  (lesson 26).
- A Distributed GPU transfer must preserve the source's ownership (lesson 67); some vendor IPC handles
  cannot be serialized between processes at all (lesson 74).
- Generic `cat` and other fallbacks fill element by element, which is scalar indexing on a device
  (lesson 16).

## Not this category

Whether vendor-specific code is duplicated is *Genericity*. Whether a third party could add a new
processor type is *Extensible*.
