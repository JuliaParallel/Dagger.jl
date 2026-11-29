# Genericity

Is the code sufficiently generic, rather than copy-pasted with tweaks for each backend?

## Establish

1. **Duplicated logic.** Every place this change adds code that already exists elsewhere, exactly or with
   small edits: across vendor extensions, across array types, across element types, across the
   Distributed and MPI paths, across dense and sparse.
2. **What actually differs** between the copies. Usually a type name, one call, or one constant. That
   difference is the interface; everything else should be written once against it.
3. **Where the shared code should live.** Core Dagger declares the generic function and implements the
   common algorithm against `Processor` / `MemorySpace` / `AbstractArray`; extensions add only the
   vendor-specific methods.
4. **Concrete types where abstract ones would do**: `Array` for `AbstractArray`, `Float64` for
   `T<:Real`, `Int64` for `Integer`, `ThreadProc` for `Processor`, `Vector` for `AbstractVector`.
5. **The opposite failure**: abstraction with one implementation and no second in sight. Generic is not
   the same as indirect.

## Read the evidence

- `/duplication`: added blocks whose code already exists at head. `differs_only_by_vendor_name: true`
  means the copy matches another backend once vendor names are masked: the textbook case. Read both sides
  and say what a shared version would look like, or why it is not possible.
- `/backends/families`: a change applied to some sibling extensions and not others. Either the missing
  siblings need it too (then the change is incomplete), or the logic should not be per-vendor.
- `/backends/vendor_names_in_core` and the `backend-type-in-core` flag: vendor names in `src/`.
- Flags `hardcoded-eltype`, `concrete-array-signature`, `extension-reaches-into-extension`.

## Verdicts

- **pass**: no new duplication (cite `/duplication` and confirm by reading), new code is written against
  abstract types, and vendor-specific methods are thin.
- **concern**: some duplication that is small, or that mirrors an existing duplicated pattern the change
  did not introduce; or a concrete type that narrows applicability without breaking anything.
- **fail**: a substantial block copied per backend when a shared implementation plus a small hook would
  do; vendor names in core; a new algorithm hard-wired to one array or element type.
- **na**: no code under `src/`, `ext/` or `lib/` changed.

## Dagger-specific

- When two extensions need the same generic, declare it in core and let each add methods; never
  `Base.get_extension(Dagger, ...)` from another extension (AGENTS.md lesson 17).
- The GPU processor types and `with_context` live in `src/gpu.jl` precisely so GPU × other-package
  extensions can share them.
- Vendor GPU sparse tiles do not use SparseArrays' names (lesson 25): shared sparse logic needs a hook,
  not a copy per vendor.
- Element-type genericity matters for mixed precision: array kernels should carry `T` through rather
  than assume `Float64`.
- Pre-existing duplication between extensions is real and known. Judge what this change adds; note, do
  not fail, what it merely preserves.

## Not this category

Whether each backend *works* is *Heterogeneity*. Whether users can add their own backend is *Extensible*.
