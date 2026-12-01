# Lessons for task monitoring

1. **A queue wrapper must forward to a stable parent.** Looking up the ambient
   queue while enqueuing can find a child wrapper that points back to the
   monitor, creating an infinite cycle. Capture explicit monitor parents when
   constructing them. The long-lived task-local default must instead choose
   an eager parent explicitly, so its first use cannot retain a scoped queue.
