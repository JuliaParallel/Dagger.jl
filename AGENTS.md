# Lessons for tiled QR

1. **Right-side updates traverse destination columns, not rows.** Tile rows and
   columns coincide in square fixtures, hiding a mistaken bound. Check both
   one-row/wide and tall/narrow destination grids when applying Q from the right;
   the former omits work and the latter can index past the column extent.

2. **Restore domain views without capturing other view APIs.** A DArray domain
   view needs the existing tile lookup and domain alignment path. Restrict its
   selector to the supported domain types so it does not conflict with the
   separate `view(AbstractArray, Blocks)` allocation method.

3. **A structural zero still needs a bounds check.** A triangular/trapezoidal
   mask can return zero or a unit diagonal without indexing its parent, bypassing
   the parent's bounds checks. Check the wrapper's axes before that branch.
