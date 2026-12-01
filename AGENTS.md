# Lessons for agents

1. Reactant `fn_kwargs` are compile-time constants. Array-valued task keywords
   must be packed into ordinary runtime inputs before compiling a reusable
   executable, or cache hits retain the first array's contents and cannot
   safely write later keyword buffers.
