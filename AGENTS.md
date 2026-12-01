# Guidance for AI agents working on Dagger.jl

## Lessons

1. **A partial AOT map does not waive suffix task scopes.** A region can stop
   contributing tasks to its AOT graph at an in-region value dependency. When
   assigning the unmapped suffix to worker partitions, compute eligible workers
   from each task's `compute_scope`/`scope` before applying data affinity. Choosing
   an affinity worker first can make JIT reject a task even though another
   available worker satisfies its scope. Reuse eligibility and affinity scratch
   across tasks, and test both an eligible remote suffix and no eligible worker.

2. **Task option dictionaries can be shared with callers and sibling tasks.** AOT planning must preserve an explicit `time_util` entry for a processor type. Adding an estimated entry for another type requires copying the supplied dictionary first, even when it is empty; mutating it in place can change another task's options while another partition is reading them. Keep the default `nothing` path direct and profile it separately from supplied-map augmentation.
