# Lessons for agents

1. Planning cannot wait for producers buffered in its own bulk queue. Capture
   the region first, then bulk-submit only when its task arguments are ready;
   otherwise submit progressively. Preserve the region body's result separately
   from the submission helper's result. An explicitly enclosing user bulk queue
   still must not buffer producers the region needs to finish.

2. An unresolved argument's aliasing is unknown. Launching later writes first
   can make them the deferred task's owners and reverse submission semantics.
   Pause at the first unresolved task, retain the original task vector and a
   resume index, and resume there after its inputs finish. Copying its whole
   remaining suffix after every deferral would introduce quadratic work.

3. Deferral bookkeeping belongs to the path with unfinished task inputs.
   Allocate its upstream Set and region state only on first need, and inspect
   annotation values without building dependency descriptions. With ten warmups,
   GC and five samples, 100000 plain-input checks fell from 600000 allocations /
   48 MB to zero; region constructors also avoid unused maps and conditions.

4. A Datadeps region can be planned on a Distributed worker while its tasks
   belong to the driver scheduler. Wait on the DTask's existing future instead
   of looking up scheduler-local IDs or registering another future directly.
   Waiting preserves failed-producer notification without fetching its value;
   normal argument resolution remains responsible for propagating the failure.

5. Planning inside a Dagger task must release processor occupancy while it
   waits for an unfinished input. A bare condition wait deschedules the Julia
   task but keeps its Dagger occupancy, so children pinned to the same processor
   cannot start. Wrap the condition wait in `Sch.thunk_yield`, as task futures do.

6. Snapshot ready deferrals into region-owned scratch rather than copying the
   Set on every completion wave. Only the controller reads this vector; listeners
   keep publishing to the locked Set. Clear scratch after processing so it does
   not retain completed tasks. Over 10000 warmed waves, copying allocated
   40000 objects / 3840000 bytes; the reused vector allocated nothing.

7. Deferred argument resolution must keep its original error order. Waiting
   for every unfinished input can hide an earlier argument's failure behind an
   unrelated later input that never completes. Before pausing, check completed
   arguments before the first unfinished one, then watch only that unfinished
   argument and reinspect on wakeup. A later failed argument must likewise not
   bypass an unfinished earlier one. Keep this extra inspection off the ordinary
   all-ready path.

8. Preserve an argument cursor as well as the task cursor when planning pauses.
   Rescanning every completed argument after each input wakes is quadratic for
   wide calls whose inputs finish sequentially. Only one task blocks the planning
   prefix, so its lazy deferral state can hold one index. Check newly completed
   arguments in order, and reset that index before moving to the next task.
