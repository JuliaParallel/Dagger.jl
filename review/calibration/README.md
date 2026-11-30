# Calibration

A review is only worth trusting to the extent that it catches things. Calibration measures that directly:
run reviewers over changes whose defects are known, and count.

```
python3 review/review.py calibrate list              # the cases
python3 review/review.py calibrate setup <case>      # worktree with the defect applied; prints what to tell the reviewer
#   ... run the review in the harness and model you want to measure ...
python3 review/review.py calibrate score <case>      # compare its verdicts with the expected ones
python3 review/review.py calibrate summary           # catch rate per category, per harness/model
```

`setup` creates a worktree under `review/out/calibration/` (named by a hash, so the path does not give the
defect away) and prints a two-line instruction for the reviewer. Give the reviewer exactly that and nothing
about what the case contains.

## Reading the summary

For each reviewer (harness / model) and category:

- **caught**: reached at least the expected verdict, citing the file where the defect is.
- **underrated**: found it, but called it a concern where a fail was expected.
- **wrong-place**: raised a concern or fail in the right category about something else. Not a catch.
- **unverified**: declined to judge. Honest, but the defect got through.
- **missed**: said `pass` or `na`. This is the number that matters.
- **false alarms**: `fail` in a category the case did not seed, or a concern where `expect_pass` says none
  is warranted. Seeded cases are otherwise clean, so these measure noise.

A category you can stop reading the code for is one where the reviewer you use has a high catch rate over
enough cases to mean something, and few false alarms. Until then, read its "Read these" lines.

## The cases

`cases.toml` starts with ten seeded mutations, one or two per category, pinned to a commit so they always
apply. They are deliberately small and each has one defect, which makes them a floor: a reviewer that
misses these will miss worse. They do not cover Performance (needs benchmark runs), Extensible or
Applicable (need judgment about design that a five-line patch cannot exercise).

The cases that will tell you the most are historical ones that only the maintainer can add: changes you
merged and regretted, or sent back, with the verdicts you wanted. Add them as `kind = "historical"`.

Add a case whenever a real review misses something. If a regular expression could have caught it, also
add a pattern to `../patterns.toml`; if it took judgment, add a line to the rubric.

## Keeping it honest

- Re-run the cases when you change a rubric, change `REVIEW.md`, or switch model or harness. A rubric
  edit that fixes one miss can cause another.
- Run each case more than once; reviewers are not deterministic.
- Do not show reviewers `cases.toml` or the patch file names. A reviewer working in a calibration worktree
  has no reason to look here: the pinned commit predates `review/`, so the worktree does not contain it.
- Results accumulate in `results/`. Commit them or not as you prefer; `summary` reads whatever is there.
