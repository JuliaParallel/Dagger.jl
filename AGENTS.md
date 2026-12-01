# Guidance for AI agents working on Dagger.jl

## Lessons

1. **Signature inputs retain positional and keyword markers.** Cost estimation
   consumes materialized raw values, while `Sch.signature` consumes `(position,
   value)` pairs. Recover pairs from a real Thunk, or pass an explicit function
   signature from Datadeps after stripping dependency wrappers. Do not allocate
   dependency-description vectors just to recover a wrapped value's type.

2. **Reorder existing boxed processor objects.** Pushing an equivalent fresh
   `ThreadProc` into `Vector{Processor}` boxes it and can replace an extension's
   original candidate. Move the stored member instead. Allocation probes that
   reset such vectors must also copy stored boxed references: resetting from
   captured isbits processor values charges the harness for fresh boxes.
