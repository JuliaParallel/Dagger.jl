# Lessons for agents

1. Reactant `fn_kwargs` are compile-time constants. Array-valued task keywords
   must be packed into ordinary runtime inputs before compiling a reusable
   executable, or cache hits retain the first array's contents and cannot
   safely write later keyword buffers.

2. Reactant executable reuse depends on the input identity pattern as well as
   shape and type. A program compiled with one array supplied twice can dedupe
   or donate it differently from two distinct arrays. Label identities by
   first occurrence across all positional and keyword inputs, including nested
   containers, so fresh buffers with the same pattern still reuse the program.

3. A full-region program cannot independently convert distinct overlapping
   inputs and preserve their shared writes. Detect aliases in original source
   storage before conversion, including Chunk owners: separately pulled remote
   values can already be disjoint copies. Use Datadeps' alias precision so
   disjoint strided views remain compilable, and let unsupported regions fall
   back (or fail before mutation when must_opt is required).

4. Capturing task arguments does not capture synchronization-only dependencies.
   Full-region tracing follows submission order but does not wait for external
   syncdeps or inherit their failures. Reject nonempty explicit syncdeps before
   tracing and use ordinary Datadeps fallback; an empty set is still eligible.
   Regression controls need fresh sets because ordinary submission normalizes
   a syncdeps set in place.
