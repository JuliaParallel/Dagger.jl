# Lessons for tiled QR

1. **Right-side updates traverse destination columns, not rows.** Tile rows and
   columns coincide in square fixtures, hiding a mistaken bound. Check both
   one-row/wide and tall/narrow destination grids when applying Q from the right;
   the former omits work and the latter can index past the column extent.
