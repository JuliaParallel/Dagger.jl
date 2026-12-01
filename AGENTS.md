# Lessons for agents

1. Planning cannot wait for producers buffered in its own bulk queue. Capture
   the region first, then bulk-submit only when its task arguments are ready;
   otherwise submit progressively. Preserve the region body's result separately
   from the submission helper's result. An explicitly enclosing user bulk queue
   still must not buffer producers the region needs to finish.
