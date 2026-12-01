# Lessons for task monitoring

1. **A queue wrapper must forward to a stable parent.** Looking up the ambient
   queue while enqueuing can find a child wrapper that points back to the
   monitor, creating an infinite cycle. Capture explicit monitor parents when
   constructing them. The long-lived task-local default must instead choose
   an eager parent explicitly, so its first use cannot retain a scoped queue.

2. **Remove completed monitor entries with one compaction pass.** Deleting a
   finished prefix one entry at a time shifts the same pending tail repeatedly,
   making a progress poll quadratic. Compact the pending weak references in
   place and advance progress by the number removed; no snapshot is needed.
