# Lessons for macro changes

1. **Escape caller expressions once, including passthrough symbols.**
   `generate_spawn` already escapes the call function or the closure body.
   Escaping its assembled function again in the lazy branch emits a nested
   escape that Julia rejects. A symbol returned without constructing a task
   still needs its own escape to resolve in the caller instead of Dagger.
