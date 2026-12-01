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
