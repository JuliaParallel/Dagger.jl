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
