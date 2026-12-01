# Lessons

- A reusable Datadeps plan belongs to the scheduler object that selected it.
  Matching graph structure and current processor membership alone can bypass an
  explicitly selected different scheduler. Keep scheduler identity in cache records;
  identity does not detect later mutation of the same scheduler object.

- Protect reusable-plan cache reads and publication together. Concurrent public
  regions can finish every task yet lose an entry from an unguarded Vector push.
  Publish only complete entries, then treat them as read-only. Capture the
  append-only cache's length and lock each indexed read; compare graph/aliasing
  structures and processors after unlocking because those comparisons can be
  extended. Never hold the cache lock while calling a scheduler hook, planning,
  or launching work. A callback that waits for another task to publish tests
  this boundary; reentrant acquisition on the same task cannot test it.
